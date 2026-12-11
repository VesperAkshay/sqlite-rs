use super::{
    ActiveDeferredTx, BtreeMutation, Catalog, DatabaseStats, EngineError, ExecutionResult,
    ExecutionStats, InsertPlanCache, InsertSource, JournalStore, LockableStore, Params,
    PhysicalPlan, PhysicalPlanner, PlanBuilder, PreparedStatement, QueryResult, Row, Rows,
    RowsReader, SchemaState, Statement, TxControlOp, Value, WritablePageStore, WriteTransaction,
    collect_exactly_one_row, collect_optional_row, ensure_compiled_parts, ensure_compiled_plan,
    execute_in_tx_ref, execute_read_pragma, explain_physical_plan, is_mutating_pragma,
    open_rows_from_plan, parse_statement_for_prepare, parse_statements, run_query_with_metrics,
    try_execute_cached_insert, validate_preparable_statement, validate_query_statement,
    with_session_counters,
};

impl<S: LockableStore + WritablePageStore, J: JournalStore> ActiveDeferredTx<'_, S, J> {
    pub(super) fn commit(self) -> Result<(), EngineError> {
        match self {
            Self::Read(rtx) => {
                rtx.commit()?;
                Ok(())
            }
            Self::Write(wtx) => {
                wtx.commit()?;
                Ok(())
            }
        }
    }

    pub(super) fn rollback(self) -> Result<(), EngineError> {
        match self {
            Self::Read(rtx) => {
                rtx.rollback()?;
                Ok(())
            }
            Self::Write(wtx) => {
                wtx.rollback()?;
                Ok(())
            }
        }
    }
}

pub(super) fn upgrade_deferred_to_write<
    'a,
    'tx,
    S: LockableStore + WritablePageStore,
    J: JournalStore,
>(
    active: &'a mut Option<ActiveDeferredTx<'tx, S, J>>,
    schema: &mut SchemaState,
) -> Result<&'a mut WriteTransaction<'tx, S, J>, EngineError> {
    let current = active
        .take()
        .ok_or_else(|| EngineError::Execution("transaction already closed".to_owned()))?;
    match current {
        ActiveDeferredTx::Write(wtx) => {
            *active = Some(ActiveDeferredTx::Write(wtx));
        }
        ActiveDeferredTx::Read(rtx) => {
            let wtx = rtx.upgrade_to_write()?;
            schema.refresh_in_tx(&wtx)?;
            *active = Some(ActiveDeferredTx::Write(wtx));
        }
    }
    match active.as_mut() {
        Some(ActiveDeferredTx::Write(wtx)) => Ok(wtx),
        _ => unreachable!("write transaction just stored"),
    }
}

pub(super) fn execute_in_deferred_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
    active: &mut Option<ActiveDeferredTx<'_, S, J>>,
    schema: &mut SchemaState,
    exec_stats: &mut ExecutionStats,
    session_counters: &mut (i64, usize),
    plan: &PhysicalPlan,
    insert_ops: &mut Vec<BtreeMutation>,
    params: &[Value],
) -> Result<ExecutionResult, EngineError> {
    let is_read_only = matches!(
        plan,
        PhysicalPlan::Query(_) | PhysicalPlan::ExplainQueryPlan(_)
    ) || matches!(
        plan,
        PhysicalPlan::Pragma { name, arg, .. } if !is_mutating_pragma(name, arg.as_ref())
    );
    if matches!(
        plan,
        PhysicalPlan::Pragma {
            name,
            arg: Some(_),
            ..
        } if name.eq_ignore_ascii_case("journal_mode")
    ) {
        return Err(EngineError::Execution(
            "cannot change journal mode from within a transaction".to_owned(),
        ));
    }
    if matches!(plan, PhysicalPlan::Vacuum { .. }) {
        return Err(EngineError::Execution(
            "cannot VACUUM from within a transaction".to_owned(),
        ));
    }

    if is_read_only && let Some(ActiveDeferredTx::Read(rtx)) = active.as_ref() {
        return match plan {
            PhysicalPlan::Query(op) => {
                let mut reader = rtx;
                let (query, run_stats) =
                    with_session_counters(session_counters.0, session_counters.1, || {
                        run_query_with_metrics(op, &mut reader, params)
                    })?;
                *exec_stats = run_stats;
                Ok(ExecutionResult::Query(query))
            }
            PhysicalPlan::ExplainQueryPlan(inner) => Ok(ExecutionResult::Query(QueryResult {
                columns: vec!["detail".to_owned()],
                rows: explain_physical_plan(inner),
            })),
            PhysicalPlan::Pragma {
                schema: db_schema,
                name,
                arg,
            } => execute_read_pragma(
                rtx,
                &schema.catalog,
                db_schema.as_deref(),
                name,
                arg.as_ref(),
                rtx.sync_mode(),
            ),
            _ => unreachable!("guarded by is_read_only"),
        };
    }

    let tx = upgrade_deferred_to_write(active, schema)?;
    execute_in_tx_ref(
        tx,
        schema,
        exec_stats,
        session_counters,
        plan,
        insert_ops,
        params,
    )
}

/// Interactive deferred transaction session holding a pinned read snapshot that lazily
/// upgrades on the first write statement (`BusySnapshot` if stale in WAL mode).
pub struct DeferredSession<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    pub(super) tx: Option<ActiveDeferredTx<'tx, S, J>>,
    pub(in crate::execution::executor) schema: &'tx mut SchemaState,
    pub(super) last_execution_stats: &'tx mut ExecutionStats,
    pub(super) session_counters: &'tx mut (i64, usize),
    pub(super) insert_cache: InsertPlanCache,
    pub(super) insert_ops: Vec<BtreeMutation>,
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> DeferredSession<'_, S, J> {
    /// Returns `true` if this session is still open.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.tx.is_some()
    }

    /// Returns `(generation, read_mark, committed_db_pages)` while pinned as a WAL read snapshot.
    #[must_use]
    pub fn snapshot_info(&self) -> Option<(u64, u32, u32)> {
        match self.tx.as_ref() {
            Some(ActiveDeferredTx::Read(rtx)) => rtx.snapshot_info(),
            _ => None,
        }
    }

    /// Returns the session's active [`Catalog`].
    #[must_use]
    pub fn catalog(&self) -> &Catalog {
        &self.schema.catalog
    }

    /// Executes SQL statements inside this deferred transaction session.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parsing, planning, or execution fails, or
    /// [`EngineError::Transaction`] with [`TransactionError::BusySnapshot`] when
    /// upgrading a stale WAL snapshot on write.
    pub fn execute(&mut self, sql: &str) -> Result<Vec<ExecutionResult>, EngineError> {
        if !self.is_active() {
            return Err(EngineError::Execution(
                "transaction already closed".to_owned(),
            ));
        }
        let statements = parse_statements(sql)?;
        let mut results = Vec::with_capacity(statements.len());
        for stmt in statements {
            if !self.is_active() {
                return Err(EngineError::Execution(
                    "transaction already closed".to_owned(),
                ));
            }
            if let Statement::Insert {
                table,
                alias: None,
                columns,
                source: InsertSource::Values(values),
                on_conflict,
            } = &stmt
                && on_conflict.is_empty()
            {
                let tx = upgrade_deferred_to_write(&mut self.tx, self.schema)?;
                match try_execute_cached_insert(
                    tx,
                    &self.schema.catalog,
                    &mut self.insert_cache,
                    &mut self.insert_ops,
                    table,
                    columns.as_deref(),
                    values,
                ) {
                    Ok((inserted, last_rid)) => {
                        self.session_counters.1 = inserted;
                        if let Some(rid) = last_rid {
                            self.session_counters.0 = rid;
                        }
                        results.push(ExecutionResult::RowsAffected(inserted));
                    }
                    Err(err) => {
                        self.session_counters.1 = 0;
                        return Err(err);
                    }
                }
                continue;
            }

            let logical = PlanBuilder::build(stmt, &self.schema.catalog)?;
            let physical = PhysicalPlanner::plan_with_stats(logical, &self.schema.stats);
            let outcome = match physical {
                PhysicalPlan::TransactionControl(TxControlOp::Begin) => {
                    return Err(EngineError::Execution(
                        "cannot start a transaction within an active transaction".to_owned(),
                    ));
                }
                PhysicalPlan::TransactionControl(TxControlOp::Commit) => {
                    let active = self.tx.take().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    self.insert_cache.clear();
                    self.insert_ops.clear();
                    active.commit()?;
                    ExecutionResult::Ok
                }
                PhysicalPlan::TransactionControl(TxControlOp::Rollback) => {
                    let active = self.tx.take().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    self.schema.loaded_schema_cookie = None;
                    self.schema.bump_generation();
                    self.insert_cache.clear();
                    self.insert_ops.clear();
                    active.rollback()?;
                    ExecutionResult::Ok
                }
                other => execute_in_deferred_tx(
                    &mut self.tx,
                    self.schema,
                    self.last_execution_stats,
                    self.session_counters,
                    &other,
                    &mut self.insert_ops,
                    &[],
                )?,
            };
            results.push(outcome);
        }
        Ok(results)
    }

    /// Executes a single `SELECT` or read `PRAGMA` query inside this deferred session.
    ///
    /// # Errors
    /// Returns [`EngineError`] if execution fails or the SQL does not yield a query result.
    pub fn query(&mut self, sql: &str) -> Result<QueryResult, EngineError> {
        let mut outcomes = self.execute(sql)?;
        if outcomes.len() != 1 {
            return Err(EngineError::Execution(format!(
                "expected 1 statement in query(), got {}",
                outcomes.len()
            )));
        }
        match outcomes.remove(0) {
            ExecutionResult::Query(q) => Ok(q),
            _ => Err(EngineError::Execution(
                "query() requires a SELECT statement".to_owned(),
            )),
        }
    }

    /// Commits the deferred transaction session cleanly.
    ///
    /// # Errors
    /// Returns [`EngineError`] if already closed or committing fails.
    pub fn commit(mut self) -> Result<(), EngineError> {
        let active = self
            .tx
            .take()
            .ok_or_else(|| EngineError::Execution("transaction already closed".to_owned()))?;
        let was_write = matches!(active, ActiveDeferredTx::Write(_));
        active.commit()?;
        if was_write {
            self.schema.loaded_schema_cookie = None;
            self.schema.bump_generation();
        }
        Ok(())
    }

    /// Rolls back the deferred transaction session cleanly.
    ///
    /// # Errors
    /// Returns [`EngineError`] if already closed or rollback fails.
    pub fn rollback(mut self) -> Result<(), EngineError> {
        let active = self
            .tx
            .take()
            .ok_or_else(|| EngineError::Execution("transaction already closed".to_owned()))?;
        self.schema.loaded_schema_cookie = None;
        self.schema.bump_generation();
        active.rollback()
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Drop for DeferredSession<'_, S, J> {
    fn drop(&mut self) {
        if let Some(active) = self.tx.take() {
            if matches!(active, ActiveDeferredTx::Write(_)) {
                self.schema.loaded_schema_cookie = None;
                self.schema.bump_generation();
            }
            let _ = active.rollback();
        }
    }
}

/// Interactive session holding an explicit write transaction over a [`Database`].
pub struct TransactionSession<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    pub(super) db_id: u64,
    pub(super) tx: Option<WriteTransaction<'tx, S, J>>,
    pub(in crate::execution::executor) schema: &'tx mut SchemaState,
    pub(super) last_execution_stats: &'tx mut ExecutionStats,
    pub(super) session_counters: &'tx mut (i64, usize),
    pub(super) insert_cache: InsertPlanCache,
    pub(super) insert_ops: Vec<BtreeMutation>,
    pub(super) rolled_back: bool,
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> TransactionSession<'_, S, J> {
    /// Returns `true` if this write transaction is still open (not yet committed or rolled back).
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.tx.is_some()
    }

    /// Returns the currently loaded [`Catalog`] including uncommitted DDL in this transaction.
    #[must_use]
    pub fn catalog(&self) -> &Catalog {
        &self.schema.catalog
    }

    /// Returns collected optimizer statistics in this transaction.
    #[must_use]
    pub fn stats(&self) -> &DatabaseStats {
        &self.schema.stats
    }

    /// Returns runtime execution metrics collected during the most recent query in this session.
    #[must_use]
    pub fn last_execution_stats(&self) -> &ExecutionStats {
        self.last_execution_stats
    }

    /// Compiles and binds a single SQL statement against this transaction's current schema view.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the transaction is closed, parsing fails, or planning fails.
    pub fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, EngineError> {
        #[cfg(feature = "write-profile")]
        let prepare_started = std::time::Instant::now();
        if !self.is_active() {
            return Err(EngineError::Execution(
                "transaction already closed".to_owned(),
            ));
        }
        #[cfg(feature = "write-profile")]
        let parse_started = std::time::Instant::now();
        let parsed = parse_statement_for_prepare(sql)?;
        #[cfg(feature = "write-profile")]
        {
            let parse_ns = parse_started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.parse_ns += parse_ns;
                p.parse_calls += 1;
            });
        }
        validate_preparable_statement(&parsed.statement)?;
        let mut stmt = PreparedStatement::new(
            self.db_id,
            parsed.statement,
            parsed.parameter_count,
            parsed.named_slots,
            None,
        );
        ensure_compiled_plan(&mut stmt, self.schema, Some(&mut self.insert_cache))?;
        #[cfg(feature = "write-profile")]
        {
            let prepare_ns = prepare_started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.prepare_ns += prepare_ns;
                p.prepare_calls += 1;
            });
        }
        Ok(stmt)
    }

    /// Executes a [`PreparedStatement`] inside this open write transaction with zero plan cloning.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the statement belongs to another [`Database`], the transaction
    /// is closed, or planning/execution fails.
    pub fn execute_prepared(
        &mut self,
        stmt: &mut PreparedStatement,
    ) -> Result<ExecutionResult, EngineError> {
        if stmt.db_id != self.db_id {
            return Err(EngineError::Execution(
                "prepared statement belongs to a different Database instance".to_owned(),
            ));
        }
        let tx = self
            .tx
            .as_mut()
            .ok_or_else(|| EngineError::Execution("transaction already closed".to_owned()))?;
        let PreparedStatement {
            statement,
            params,
            cached,
            ..
        } = stmt;
        let plan =
            ensure_compiled_parts(statement, cached, self.schema, Some(&mut self.insert_cache))?;
        #[cfg(feature = "write-profile")]
        let exec_started = std::time::Instant::now();
        let res = execute_in_tx_ref(
            tx,
            self.schema,
            self.last_execution_stats,
            self.session_counters,
            plan,
            &mut self.insert_ops,
            params,
        );
        #[cfg(feature = "write-profile")]
        {
            let exec_ns = exec_started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.exec_stmt_ns += exec_ns;
                p.exec_stmt_calls += 1;
            });
        }
        res
    }

    /// Executes a prepared `SELECT` (or `EXPLAIN QUERY PLAN`) inside this write transaction.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the statement is not a query or execution fails.
    pub fn query_prepared(
        &mut self,
        stmt: &mut PreparedStatement,
    ) -> Result<QueryResult, EngineError> {
        let is_query_stmt = matches!(
            &stmt.statement,
            Statement::Select(_) | Statement::ExplainQueryPlan(_)
        ) || matches!(
            &stmt.statement,
            Statement::Pragma { name, arg, .. } if !is_mutating_pragma(name, arg.as_ref())
        );
        if !is_query_stmt {
            return Err(EngineError::Execution(
                "query_prepared() requires a SELECT, EXPLAIN QUERY PLAN, or read PRAGMA statement"
                    .to_owned(),
            ));
        }
        match self.execute_prepared(stmt)? {
            ExecutionResult::Query(result) => Ok(result),
            _ => Err(EngineError::Execution(
                "query_prepared() requires a SELECT statement".to_owned(),
            )),
        }
    }

    /// Executes one or more SQL statements within this write transaction.
    ///
    /// # Errors
    /// Returns [`EngineError`] on parse, plan, schema, or storage errors, or if the transaction
    /// was already committed or rolled back.
    #[allow(clippy::too_many_lines)]
    pub fn execute(&mut self, sql: &str) -> Result<Vec<ExecutionResult>, EngineError> {
        #[cfg(feature = "write-profile")]
        let parse_started = std::time::Instant::now();
        let statements = parse_statements(sql)?;
        #[cfg(feature = "write-profile")]
        {
            let parse_ns = parse_started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.parse_ns += parse_ns;
                p.parse_calls += 1;
            });
        }
        let mut results = Vec::with_capacity(statements.len());
        for stmt in statements {
            if let Statement::Insert {
                table,
                alias: None,
                columns,
                source: InsertSource::Values(values),
                on_conflict,
            } = &stmt
                && on_conflict.is_empty()
            {
                let tx = self.tx.as_mut().ok_or_else(|| {
                    EngineError::Execution("transaction already closed".to_owned())
                })?;
                match try_execute_cached_insert(
                    tx,
                    &self.schema.catalog,
                    &mut self.insert_cache,
                    &mut self.insert_ops,
                    table,
                    columns.as_deref(),
                    values,
                ) {
                    Ok((inserted, last_rid)) => {
                        self.session_counters.1 = inserted;
                        if let Some(rid) = last_rid {
                            self.session_counters.0 = rid;
                        }
                        results.push(ExecutionResult::RowsAffected(inserted));
                    }
                    Err(err) => {
                        self.session_counters.1 = 0;
                        return Err(err);
                    }
                }
                continue;
            }

            #[cfg(feature = "write-profile")]
            let plan_started = std::time::Instant::now();
            let physical = PhysicalPlanner::plan_with_stats(
                PlanBuilder::build(stmt, &self.schema.catalog)?,
                &self.schema.stats,
            );
            #[cfg(feature = "write-profile")]
            {
                let plan_ns = plan_started.elapsed().as_nanos();
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.plan_ns += plan_ns;
                    p.plan_calls += 1;
                });
            }
            let outcome = match physical {
                PhysicalPlan::TransactionControl(TxControlOp::Begin) => {
                    return Err(EngineError::Execution(
                        "cannot start a transaction within an active transaction".to_owned(),
                    ));
                }
                PhysicalPlan::TransactionControl(TxControlOp::Commit) => {
                    let tx = self.tx.take().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    self.insert_cache.clear();
                    self.insert_ops.clear();
                    tx.commit()?;
                    ExecutionResult::Ok
                }
                PhysicalPlan::TransactionControl(TxControlOp::Rollback) => {
                    let tx = self.tx.take().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    self.rolled_back = true;
                    self.insert_cache.clear();
                    self.insert_ops.clear();
                    tx.rollback()?;
                    ExecutionResult::Ok
                }
                other => {
                    let tx = self.tx.as_mut().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    execute_in_tx_ref(
                        tx,
                        self.schema,
                        self.last_execution_stats,
                        self.session_counters,
                        &other,
                        &mut self.insert_ops,
                        &[],
                    )?
                }
            };
            results.push(outcome);
        }
        Ok(results)
    }

    /// Executes a single SQL statement with typed parameters, returning the affected row count.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the transaction is closed, parsing/binding fails, or execution fails.
    pub fn execute_params<P: Params>(
        &mut self,
        sql: &str,
        params: P,
    ) -> Result<usize, EngineError> {
        let mut stmt = self.prepare(sql)?;
        self.execute_prepared_params(&mut stmt, params)
    }

    /// Binds `params` into `stmt` and executes it inside this transaction, returning affected rows.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parameter binding or execution fails.
    pub fn execute_prepared_params<P: Params>(
        &mut self,
        stmt: &mut PreparedStatement,
        params: P,
    ) -> Result<usize, EngineError> {
        params.bind_to(stmt)?;
        match self.execute_prepared(stmt)? {
            ExecutionResult::RowsAffected(n) => Ok(n),
            ExecutionResult::Query(q) => Ok(q.rows.len()),
            ExecutionResult::Ok => Ok(0),
        }
    }

    /// Executes a query with typed parameters inside this transaction, returning a streaming [`Rows`] cursor.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the transaction is closed, parsing/binding fails, or planning fails.
    pub fn query_rows<P: Params>(
        &mut self,
        sql: &str,
        params: P,
    ) -> Result<Rows<'_, S, J>, EngineError> {
        let mut stmt = self.prepare(sql)?;
        self.query_rows_with_hint(&mut stmt, params, 64)
    }

    /// Binds `params` into `stmt` and returns a streaming [`Rows`] cursor inside this transaction.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the transaction is closed, binding fails, or planning fails.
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
        let tx = self
            .tx
            .as_ref()
            .ok_or_else(|| EngineError::Execution("transaction already closed".to_owned()))?;
        let plan = ensure_compiled_plan(stmt, self.schema, Some(&mut self.insert_cache))?.clone();
        let bound_params = stmt.bound_values().to_vec();
        open_rows_from_plan(
            RowsReader::BorrowedWrite(tx),
            &self.schema.catalog,
            &plan,
            bound_params,
            batch_hint,
            *self.session_counters,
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
