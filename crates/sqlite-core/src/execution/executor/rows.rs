use super::{
    CacheStats, Catalog, CompiledPreparedPlan, Duration, EngineError, ExecutionResult,
    ExecutionStats, ExecutorSubqueryContext, IndexSeekRequest, InsertPlanCache, InsertSource,
    JournalStore, LockableStore, PageId, Params, PhysicalInsertPlan, PhysicalInsertSource,
    PhysicalOperator, PhysicalPlan, PhysicalPlanner, PhysicalSubquery, PlanBuilder,
    PlannedInsertSource, PreparedStatement, QueryReader, QueryResult, ReadTransaction, Row,
    SchemaState, Statement, StreamIndexVisitor, StreamRowVisitor, TableLeafCell, Value,
    WritablePageStore, WriteTransaction, busy_timeout_query_result, execute_read_pragma,
    explain_physical_plan, is_mutating_pragma, journal_mode_query_result, operator_output_columns,
    parse_statement_for_prepare, validate_pragma_schema, validate_preparable_statement,
    with_session_counters,
};
use crate::sql::ConflictAction;

fn empty_cache_stats() -> CacheStats {
    CacheStats {
        hits: 0,
        misses: 0,
        evictions: 0,
        cached_pages: 0,
        pinned_pages: 0,
        dirty_pages: 0,
        capacity: 0,
    }
}

/// Interactive read-only snapshot session passed to [`super::Database::read_transaction`].
pub struct ReadSession<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    pub(super) db_id: u64,
    pub(super) tx: ReadTransaction<'tx, S, J>,
    pub(in crate::execution::executor) schema: &'tx SchemaState,
    pub(super) session_counters: (i64, usize),
    pub(super) last_execution_stats: &'tx mut ExecutionStats,
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> ReadSession<'_, S, J> {
    /// Compiles a single read-only SQL statement against this snapshot's schema.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parsing fails, the statement is not a query, or planning fails.
    pub fn prepare(&self, sql: &str) -> Result<PreparedStatement, EngineError> {
        let parsed = parse_statement_for_prepare(sql)?;
        validate_preparable_statement(&parsed.statement)?;
        validate_query_statement(&parsed.statement)?;
        let mut stmt = PreparedStatement::new(
            self.db_id,
            parsed.statement,
            parsed.parameter_count,
            parsed.named_slots,
            None,
        );
        ensure_compiled_plan(&mut stmt, self.schema, None)?;
        Ok(stmt)
    }

    /// Executes a single `SELECT`, `EXPLAIN QUERY PLAN`, or read `PRAGMA` inside this snapshot.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parsing, planning, or execution fails.
    pub fn query(&mut self, sql: &str) -> Result<QueryResult, EngineError> {
        let mut rows = self.query_rows(sql, ())?;
        let columns = rows.column_names().to_vec();
        let mut out = Vec::new();
        while let Some(row) = rows.next_row()? {
            out.push(row.as_slice().to_vec());
        }
        Ok(QueryResult { columns, rows: out })
    }

    /// Executes a query with typed parameters inside this snapshot, returning a streaming [`Rows`] cursor.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parsing, parameter binding, or planning fails.
    pub fn query_rows<P: Params>(
        &mut self,
        sql: &str,
        params: P,
    ) -> Result<Rows<'_, S, J>, EngineError> {
        let mut stmt = self.prepare(sql)?;
        self.query_rows_with_hint(&mut stmt, params, 64)
    }

    /// Binds `params` into `stmt` and returns a streaming [`Rows`] cursor inside this snapshot.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parameter binding or planning fails.
    pub fn query_rows_prepared<P: Params>(
        &mut self,
        stmt: &mut PreparedStatement,
        params: P,
    ) -> Result<Rows<'_, S, J>, EngineError> {
        self.query_rows_with_hint(stmt, params, 64)
    }

    fn query_rows_with_hint<P: Params>(
        &mut self,
        stmt: &mut PreparedStatement,
        params: P,
        batch_hint: usize,
    ) -> Result<Rows<'_, S, J>, EngineError> {
        if stmt.db_id != self.db_id {
            return Err(EngineError::Execution(
                "prepared statement belongs to a different Database instance".to_owned(),
            ));
        }
        validate_query_statement(&stmt.statement)?;
        params.bind_to(stmt)?;
        let plan = ensure_compiled_plan(stmt, self.schema, None)?.clone();
        let bound_params = stmt.bound_values().to_vec();
        open_rows_from_plan(
            RowsReader::BorrowedRead(&self.tx),
            &self.schema.catalog,
            &plan,
            bound_params,
            batch_hint,
            self.session_counters,
            Some(self.last_execution_stats),
        )
    }

    /// Executes a query expecting **exactly 1 row**, pulling at most 2 rows.
    ///
    /// # Errors
    /// Returns [`EngineError`] on query failure, cardinality mismatch, or row extraction failure.
    pub fn query_row<T, P: Params, F>(
        &mut self,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<T, EngineError>
    where
        F: FnOnce(&Row<'_>) -> Result<T, EngineError>,
    {
        let mut stmt = self.prepare(sql)?;
        self.query_row_prepared(&mut stmt, params, f)
    }

    /// Executes a prepared query expecting **exactly 1 row**, pulling at most 2 rows.
    ///
    /// # Errors
    /// Returns [`EngineError`] on query failure, cardinality mismatch, or row extraction failure.
    pub fn query_row_prepared<T, P: Params, F>(
        &mut self,
        stmt: &mut PreparedStatement,
        params: P,
        f: F,
    ) -> Result<T, EngineError>
    where
        F: FnOnce(&Row<'_>) -> Result<T, EngineError>,
    {
        let mut rows = self.query_rows_with_hint(stmt, params, 2)?;
        collect_exactly_one_row(&mut rows, f)
    }

    /// Executes a query expecting **0 or 1 row**, pulling at most 2 rows.
    ///
    /// # Errors
    /// Returns [`EngineError`] on query failure, cardinality mismatch, or row extraction failure.
    pub fn query_optional<T, P: Params, F>(
        &mut self,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<Option<T>, EngineError>
    where
        F: FnOnce(&Row<'_>) -> Result<T, EngineError>,
    {
        let mut stmt = self.prepare(sql)?;
        self.query_optional_prepared(&mut stmt, params, f)
    }

    /// Executes a prepared query expecting **0 or 1 row**, pulling at most 2 rows.
    ///
    /// # Errors
    /// Returns [`EngineError`] on query failure, cardinality mismatch, or row extraction failure.
    pub fn query_optional_prepared<T, P: Params, F>(
        &mut self,
        stmt: &mut PreparedStatement,
        params: P,
        f: F,
    ) -> Result<Option<T>, EngineError>
    where
        F: FnOnce(&Row<'_>) -> Result<T, EngineError>,
    {
        let mut rows = self.query_rows_with_hint(stmt, params, 2)?;
        collect_optional_row(&mut rows, f)
    }

    /// Executes a query and maps every returned row into `Vec<T>`.
    ///
    /// # Errors
    /// Returns [`EngineError`] if query execution or row mapping fails.
    pub fn query_map<T, P: Params, F>(
        &mut self,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<Vec<T>, EngineError>
    where
        F: FnMut(&Row<'_>) -> Result<T, EngineError>,
    {
        let mut stmt = self.prepare(sql)?;
        self.query_map_prepared(&mut stmt, params, f)
    }

    /// Executes a prepared query and maps every returned row into `Vec<T>`.
    ///
    /// # Errors
    /// Returns [`EngineError`] if query execution or row mapping fails.
    pub fn query_map_prepared<T, P: Params, F>(
        &mut self,
        stmt: &mut PreparedStatement,
        params: P,
        f: F,
    ) -> Result<Vec<T>, EngineError>
    where
        F: FnMut(&Row<'_>) -> Result<T, EngineError>,
    {
        self.query_rows_prepared(stmt, params)?.mapped(f).collect()
    }
}

pub(super) enum RowsReader<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    OwnedRead(ReadTransaction<'tx, S, J>),
    BorrowedRead(&'tx ReadTransaction<'tx, S, J>),
    BorrowedWrite(&'tx WriteTransaction<'tx, S, J>),
    None,
}

macro_rules! dispatch_rows_reader {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            Self::OwnedRead(r) => QueryReader::$method(&mut (&*r) $(, $arg)*),
            Self::BorrowedRead(r) => QueryReader::$method(&mut (*r) $(, $arg)*),
            Self::BorrowedWrite(w) => QueryReader::$method(&mut (*w) $(, $arg)*),
            Self::None => Err(EngineError::Execution(
                "no reader attached to materialized Rows".to_owned(),
            )),
        }
    };
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> QueryReader for RowsReader<'_, S, J> {
    fn cache_stats(&self) -> CacheStats {
        match self {
            Self::OwnedRead(r) => r.cache_stats(),
            Self::BorrowedRead(r) => (*r).cache_stats(),
            Self::BorrowedWrite(w) => (*w).cache_stats(),
            Self::None => empty_cache_stats(),
        }
    }

    fn read_table_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<TableLeafCell>, EngineError> {
        dispatch_rows_reader!(self, read_table_with_metrics, root_page, stats)
    }

    fn count_table_rows_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
    ) -> Result<u64, EngineError> {
        dispatch_rows_reader!(self, count_table_rows_with_metrics, root_page, stats)
    }

    fn visit_table_stream_with_metrics(
        &mut self,
        root_page: PageId,
        stats: &mut ExecutionStats,
        on_row: StreamRowVisitor<'_>,
    ) -> Result<(), EngineError> {
        dispatch_rows_reader!(
            self,
            visit_table_stream_with_metrics,
            root_page,
            stats,
            on_row
        )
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
        dispatch_rows_reader!(
            self,
            visit_table_range_stream_with_metrics,
            root_page,
            lower_inclusive,
            upper_inclusive,
            reverse,
            stats,
            on_row
        )
    }

    fn lookup_table_row_with_metrics(
        &mut self,
        root_page: PageId,
        rowid: i64,
        stats: &mut ExecutionStats,
    ) -> Result<Option<TableLeafCell>, EngineError> {
        dispatch_rows_reader!(self, lookup_table_row_with_metrics, root_page, rowid, stats)
    }

    fn seek_index_range_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<Vec<Value>>, EngineError> {
        dispatch_rows_reader!(self, seek_index_range_with_metrics, req, stats)
    }

    fn visit_index_range_stream_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        stats: &mut ExecutionStats,
        on_entry: StreamIndexVisitor<'_>,
    ) -> Result<(), EngineError> {
        dispatch_rows_reader!(
            self,
            visit_index_range_stream_with_metrics,
            req,
            stats,
            on_entry
        )
    }

    fn visit_index_range_stream_resumable_with_metrics(
        &mut self,
        req: IndexSeekRequest<'_>,
        resume_after: Option<&[Value]>,
        stats: &mut ExecutionStats,
        on_entry: StreamIndexVisitor<'_>,
    ) -> Result<(), EngineError> {
        dispatch_rows_reader!(
            self,
            visit_index_range_stream_resumable_with_metrics,
            req,
            resume_after,
            stats,
            on_entry
        )
    }
}

/// Streaming cursor over query result rows.
///
/// Holds a read snapshot / shared lock (when created from [`super::Database`]) and releases it
/// immediately when dropped, including on early `break` or `?`.
pub struct Rows<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    reader: RowsReader<'tx, S, J>,
    params: Vec<Value>,
    stats: ExecutionStats,
    subqueries: Vec<PhysicalSubquery>,
    cache: Vec<Option<QueryResult>>,
    ctes: Vec<(String, Vec<Vec<Value>>)>,
    stream: Box<dyn super::stream::RowStream<RowsReader<'tx, S, J>> + 'tx>,
    columns: Vec<String>,
    current_row: Vec<Value>,
    runtime: crate::runtime::CursorRuntime,
    finished: bool,
    session_counters: (i64, usize),
    last_execution_stats: Option<&'tx mut ExecutionStats>,
    before_cache_stats: CacheStats,
    spill_config: crate::execution::spill::SpillConfig,
}

impl<'tx, S: LockableStore + WritablePageStore, J: JournalStore> Rows<'tx, S, J> {
    pub(super) fn set_spill_config(&mut self, config: crate::execution::spill::SpillConfig) {
        self.spill_config = config;
    }

    /// Returns the result column headers.
    #[must_use]
    pub fn column_names(&self) -> &[String] {
        &self.columns
    }

    /// Advances the stream by one row, returning `Ok(None)` when exhausted.
    ///
    /// # Errors
    /// Returns [`EngineError`] if reading pages, decoding records, or evaluating expressions fails.
    pub fn next_row(&mut self) -> Result<Option<Row<'_>>, EngineError> {
        if self.finished {
            return Ok(None);
        }
        let mut ctx = ExecutorSubqueryContext {
            reader: &mut self.reader,
            params: &self.params,
            stats: &mut self.stats,
            subqueries: std::mem::take(&mut self.subqueries),
            cache: std::mem::take(&mut self.cache),
            ctes: std::mem::take(&mut self.ctes),
        };
        let res = crate::execution::with_spill_context(self.spill_config.clone(), || {
            with_session_counters(self.session_counters.0, self.session_counters.1, || {
                let out = self.runtime.run(|| {
                    let row = self.stream.next_row(&mut ctx)?;
                    if let Some(ref values) = row {
                        crate::runtime::row(values)?;
                    }
                    Ok::<_, EngineError>(row)
                });
                crate::execution::flush_spill_stats(ctx.stats);
                out
            })
        });
        self.subqueries = ctx.subqueries;
        self.cache = ctx.cache;
        self.ctes = ctx.ctes;
        match res {
            Ok(Some(row)) => {
                self.stats.rows_returned = self.stats.rows_returned.saturating_add(1);
                self.current_row = row;
                Ok(Some(Row::new(&self.columns, &self.current_row)))
            }
            Ok(None) => {
                self.finished = true;
                Ok(None)
            }
            Err(err) => {
                self.finished = true;
                Err(err)
            }
        }
    }

    /// Converts this [`Rows`] cursor into a [`std::iter::Iterator`] applying `f` to each [`Row`].
    pub fn mapped<T, F>(self, f: F) -> MappedRows<'tx, S, J, F>
    where
        F: FnMut(&Row<'_>) -> Result<T, EngineError>,
    {
        MappedRows {
            rows: self,
            mapper: f,
        }
    }

    pub(super) fn from_query_result(
        qr: QueryResult,
        session_counters: (i64, usize),
        last_execution_stats: Option<&'tx mut ExecutionStats>,
    ) -> Self
    where
        S: 'tx,
        J: 'tx,
    {
        Self {
            reader: RowsReader::None,
            params: Vec::new(),
            stats: ExecutionStats::default(),
            subqueries: Vec::new(),
            cache: Vec::new(),
            ctes: Vec::new(),
            stream: super::stream::build_slice_row_stream(qr.rows),
            columns: qr.columns,
            current_row: Vec::new(),
            runtime: crate::runtime::CursorRuntime::capture(),
            finished: false,
            session_counters,
            last_execution_stats,
            before_cache_stats: empty_cache_stats(),
            spill_config: crate::execution::spill::SpillConfig::default(),
        }
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Drop for Rows<'_, S, J> {
    fn drop(&mut self) {
        if matches!(self.reader, RowsReader::None) {
            return;
        }
        if let Some(last) = self.last_execution_stats.take() {
            let after = self.reader.cache_stats();
            self.stats.cache_hits = after.hits.saturating_sub(self.before_cache_stats.hits);
            self.stats.cache_misses = after.misses.saturating_sub(self.before_cache_stats.misses);
            *last = self.stats;
        }
    }
}

/// Streaming [`Iterator`] adapter over [`Rows`] produced by [`Rows::mapped`].
pub struct MappedRows<'tx, S: LockableStore + WritablePageStore, J: JournalStore, F> {
    rows: Rows<'tx, S, J>,
    mapper: F,
}

impl<T, S: LockableStore + WritablePageStore, J: JournalStore, F> Iterator
    for MappedRows<'_, S, J, F>
where
    F: FnMut(&Row<'_>) -> Result<T, EngineError>,
{
    type Item = Result<T, EngineError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.rows.next_row() {
            Ok(Some(row)) => Some((self.mapper)(&row)),
            Ok(None) => None,
            Err(err) => Some(Err(err)),
        }
    }
}

pub(super) fn is_returning_dml_stmt(stmt: &Statement) -> bool {
    match stmt {
        Statement::Insert { returning, .. }
        | Statement::Update { returning, .. }
        | Statement::Delete { returning, .. } => !returning.is_empty(),
        _ => false,
    }
}

pub(super) fn validate_query_statement(stmt: &Statement) -> Result<(), EngineError> {
    let is_query_stmt = matches!(stmt, Statement::Select(_) | Statement::ExplainQueryPlan(_))
        || matches!(
            stmt,
            Statement::Pragma { name, arg, .. } if !is_mutating_pragma(name, arg.as_ref())
        );
    if !is_query_stmt {
        return Err(EngineError::Execution(
            "query_rows() requires a SELECT, EXPLAIN QUERY PLAN, or read PRAGMA statement"
                .to_owned(),
        ));
    }
    Ok(())
}

pub(super) fn open_rows_from_plan<
    'tx,
    S: LockableStore + WritablePageStore + 'tx,
    J: JournalStore + 'tx,
>(
    mut reader: RowsReader<'tx, S, J>,
    catalog: &Catalog,
    plan: &PhysicalPlan,
    params: Vec<Value>,
    batch_hint: usize,
    session_counters: (i64, usize),
    last_execution_stats: Option<&'tx mut ExecutionStats>,
) -> Result<Rows<'tx, S, J>, EngineError> {
    let before_cache_stats = reader.cache_stats();
    let mut stats = ExecutionStats::default();
    let mut subqueries = Vec::new();
    let mut cache = Vec::new();
    let mut ctes = Vec::new();

    let (columns, stream) = match plan {
        PhysicalPlan::Query(op) => {
            let columns = operator_output_columns(op).unwrap_or_default();
            let inner_op = match op {
                PhysicalOperator::SubqueryScope {
                    input,
                    subqueries: sqs,
                } => {
                    subqueries.clone_from(sqs);
                    cache = vec![None; subqueries.len()];
                    input.as_ref()
                }
                _ => op,
            };
            let mut ctx = ExecutorSubqueryContext {
                reader: &mut reader,
                params: &params,
                stats: &mut stats,
                subqueries: std::mem::take(&mut subqueries),
                cache: std::mem::take(&mut cache),
                ctes: std::mem::take(&mut ctes),
            };
            let stream = with_session_counters(session_counters.0, session_counters.1, || {
                super::stream::build_owned_row_stream(inner_op, &mut ctx, batch_hint)
            })?;
            subqueries = ctx.subqueries;
            cache = ctx.cache;
            ctes = ctx.ctes;
            (columns, stream)
        }
        PhysicalPlan::ExplainQueryPlan(inner) => (
            vec!["detail".to_owned()],
            super::stream::build_slice_row_stream(explain_physical_plan(inner)),
        ),
        PhysicalPlan::Pragma { schema, name, arg } => {
            let qr = match &reader {
                RowsReader::OwnedRead(r) => {
                    execute_read_pragma_in_rtx(r, catalog, schema.as_deref(), name, arg.as_ref())?
                }
                RowsReader::BorrowedRead(r) => {
                    execute_read_pragma_in_rtx(r, catalog, schema.as_deref(), name, arg.as_ref())?
                }
                RowsReader::BorrowedWrite(_) | RowsReader::None => {
                    return Err(EngineError::Execution(
                        "PRAGMA via query_rows inside write transaction is not supported; use execute()"
                            .to_owned(),
                    ));
                }
            };
            (qr.columns, super::stream::build_slice_row_stream(qr.rows))
        }
        _ => {
            return Err(EngineError::Execution(
                "query_rows() requires a SELECT, EXPLAIN QUERY PLAN, or read PRAGMA statement"
                    .to_owned(),
            ));
        }
    };

    Ok(Rows {
        reader,
        params,
        stats,
        subqueries,
        cache,
        ctes,
        stream,
        columns,
        current_row: Vec::new(),
        runtime: crate::runtime::CursorRuntime::capture(),
        finished: false,
        session_counters,
        last_execution_stats,
        before_cache_stats,
        spill_config: crate::execution::spill::SpillConfig::default(),
    })
}

pub(super) fn execute_read_pragma_in_rtx<S: LockableStore + WritablePageStore, J: JournalStore>(
    rtx: &ReadTransaction<'_, S, J>,
    catalog: &Catalog,
    schema: Option<&str>,
    name: &str,
    arg: Option<&crate::sql::PragmaArg>,
) -> Result<QueryResult, EngineError> {
    validate_pragma_schema(schema)?;
    let res = if name.eq_ignore_ascii_case("journal_mode") {
        let mode = if rtx.is_wal_mode() { "wal" } else { "delete" };
        journal_mode_query_result(mode)
    } else if name.eq_ignore_ascii_case("busy_timeout") {
        busy_timeout_query_result(Duration::ZERO)
    } else {
        execute_read_pragma(rtx, catalog, schema, name, arg, rtx.sync_mode(), false)?
    };
    match res {
        ExecutionResult::Query(qr) => Ok(qr),
        _ => Ok(QueryResult::default()),
    }
}

pub(super) fn collect_exactly_one_row<T, S: LockableStore + WritablePageStore, J: JournalStore, F>(
    rows: &mut Rows<'_, S, J>,
    f: F,
) -> Result<T, EngineError>
where
    F: FnOnce(&Row<'_>) -> Result<T, EngineError>,
{
    let Some(first) = rows.next_row()? else {
        return Err(EngineError::QueryReturnedNoRows);
    };
    let val = f(&first)?;
    if rows.next_row()?.is_some() {
        return Err(EngineError::QueryReturnedMoreThanOneRow);
    }
    Ok(val)
}

pub(super) fn collect_optional_row<T, S: LockableStore + WritablePageStore, J: JournalStore, F>(
    rows: &mut Rows<'_, S, J>,
    f: F,
) -> Result<Option<T>, EngineError>
where
    F: FnOnce(&Row<'_>) -> Result<T, EngineError>,
{
    let Some(first) = rows.next_row()? else {
        return Ok(None);
    };
    let val = f(&first)?;
    if rows.next_row()?.is_some() {
        return Err(EngineError::QueryReturnedMoreThanOneRow);
    }
    Ok(Some(val))
}

pub(super) fn ensure_compiled_plan<'a>(
    stmt: &'a mut PreparedStatement,
    schema: &SchemaState,
    insert_cache: Option<&mut InsertPlanCache>,
) -> Result<&'a PhysicalPlan, EngineError> {
    let PreparedStatement {
        statement, cached, ..
    } = stmt;
    Ok(&ensure_compiled_parts(statement, cached, schema, insert_cache)?.physical)
}

pub(super) fn ensure_compiled_parts<'a>(
    statement: &Statement,
    cached: &'a mut Option<CompiledPreparedPlan>,
    schema: &SchemaState,
    insert_cache: Option<&mut InsertPlanCache>,
) -> Result<&'a mut CompiledPreparedPlan, EngineError> {
    let stamp = schema.stamp();
    let is_fresh = cached.as_ref().is_some_and(|entry| entry.stamp == stamp);
    if !is_fresh {
        #[cfg(feature = "write-profile")]
        let plan_started = std::time::Instant::now();
        let physical = if let (
            Statement::Insert {
                with: None,
                conflict_action: ConflictAction::Abort,
                table,
                alias: None,
                columns,
                source: InsertSource::Values(values),
                on_conflict,
                returning,
            },
            Some(cache),
        ) = (statement, insert_cache)
            && on_conflict.is_empty()
            && returning.is_empty()
        {
            let insert_plan = cache.build_insert_plan(
                table,
                columns.as_deref(),
                values.clone(),
                &schema.catalog,
            )?;
            let PlannedInsertSource::Values(rows) = insert_plan.source else {
                unreachable!()
            };
            PhysicalPlan::TableInsert(PhysicalInsertPlan {
                conflict_action: crate::sql::ConflictAction::Abort,
                target: insert_plan.target,
                alias: None,
                source: PhysicalInsertSource::Values(rows),
                on_conflict: Vec::new(),
                source_overlaps_target: false,
                returning: Vec::new(),
            })
        } else {
            let logical = PlanBuilder::build(statement.clone(), &schema.catalog)?;
            PhysicalPlanner::plan_with_stats(logical, &schema.stats)
        };
        #[cfg(feature = "write-profile")]
        {
            let plan_ns = plan_started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.plan_ns += plan_ns;
                p.plan_calls += 1;
            });
        }
        let observe_updates = crate::udf::has_update();
        let insert = if observe_updates {
            None
        } else {
            super::BoundInsert::compile(&physical, &schema.catalog)
        };
        *cached = Some(CompiledPreparedPlan {
            write: if observe_updates {
                None
            } else {
                super::BoundWrite::compile(&physical, &schema.catalog)
            },
            point: super::BoundPoint::compile(&physical),
            stamp,
            physical,
            insert,
        });
    }
    Ok(cached.as_mut().expect("compiled plan populated"))
}
