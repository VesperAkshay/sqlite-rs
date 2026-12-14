use super::{
    ActiveDeferredTx, ActiveSavepoint, ConflictAction, Database, EngineError, ExecutionResult,
    ExecutionStats, InsertPlanCache, InsertSource, JournalStore, LockableStore, PhysicalPlan,
    PhysicalPlanner, PlanBuilder, PreparedStatement, QueryResult, Statement, TxControlOp,
    WritablePageStore, busy_timeout_query_result, ensure_compiled_parts, execute_in_deferred_tx,
    execute_in_tx_ref, execute_read_pragma, explain_physical_plan, is_mutating_pragma,
    journal_mode_query_result, parse_busy_timeout_arg, parse_journal_mode_name, parse_statements,
    parse_synchronous_mode_arg, parse_wal_autocheckpoint_arg, parse_wal_checkpoint_mode_arg,
    push_savepoint_on_tx, release_savepoint_on_tx, rollback_to_savepoint_on_tx,
    run_query_with_metrics, try_execute_cached_insert, upgrade_deferred_to_write,
    validate_pragma_schema, wal_autocheckpoint_query_result, wal_checkpoint_query_result,
    with_session_counters,
};

fn is_or_fail_constraint_err(plan: &PhysicalPlan, err: &EngineError) -> bool {
    let is_or_fail = matches!(
        plan,
        PhysicalPlan::TableInsert(ins) if ins.conflict_action == ConflictAction::Fail
    ) || matches!(
        plan,
        PhysicalPlan::TableUpdate { plan: upd, .. } if upd.conflict_action == ConflictAction::Fail
    );
    is_or_fail
        && matches!(
            err,
            EngineError::Constraint { .. }
                | EngineError::Schema(crate::schema::SchemaError::NotNullViolation { .. })
        )
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    /// Executes a prepared statement (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `EXPLAIN QUERY PLAN`, or DDL)
    /// using its currently bound parameters.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the statement belongs to a different [`Database`], cache/schema
    /// validation fails, auto-reprepare fails after schema changes, or execution fails.
    #[allow(clippy::too_many_lines)]
    pub fn execute_prepared(
        &mut self,
        stmt: &mut PreparedStatement,
    ) -> Result<ExecutionResult, EngineError> {
        if stmt.db_id != self.db_id {
            return Err(EngineError::Execution(
                "prepared statement belongs to a different Database instance".to_owned(),
            ));
        }

        let is_read_only = matches!(
            &stmt.statement,
            Statement::Select(_) | Statement::ExplainQueryPlan(_)
        ) || matches!(
            &stmt.statement,
            Statement::Pragma { name, arg, .. } if !is_mutating_pragma(name, arg.as_ref())
        );
        if is_read_only {
            return self.execute_prepared_read(stmt);
        }
        if let Statement::Vacuum { schema } = &stmt.statement {
            let db_schema = schema.clone();
            return self.execute_vacuum(db_schema.as_deref());
        }
        if let Statement::Pragma { schema, name, arg } = &stmt.statement {
            if name.eq_ignore_ascii_case("wal_checkpoint") {
                return self.execute_wal_checkpoint_pragma(schema.as_deref(), arg.as_ref());
            }
            if name.eq_ignore_ascii_case("wal_autocheckpoint") {
                return self.execute_wal_autocheckpoint_pragma(schema.as_deref(), arg.as_ref());
            }
            if name.eq_ignore_ascii_case("busy_timeout") {
                return self.execute_busy_timeout_pragma(schema.as_deref(), arg.as_ref());
            }
            if let Some(arg) = arg {
                if name.eq_ignore_ascii_case("journal_mode") {
                    return self.execute_journal_mode_pragma(schema.as_deref(), arg);
                }
                if name.eq_ignore_ascii_case("synchronous") {
                    return self.execute_synchronous_pragma(schema.as_deref(), arg);
                }
            }
        }

        let mut ops = Vec::new();
        let mut counters = self.session_counters;
        let outcome = {
            let mut tx = self.tx_manager.begin()?;
            tx.set_autocommit(true);
            let mut commit_on_fail_err = false;
            let init_res: Result<ExecutionResult, EngineError> = (|| {
                self.schema.refresh_in_tx(&tx)?;
                let PreparedStatement {
                    statement,
                    params,
                    cached,
                    ..
                } = stmt;
                let plan = ensure_compiled_parts(statement, cached, &self.schema, None)?;
                #[cfg(feature = "write-profile")]
                let exec_started = std::time::Instant::now();
                let res = super::trigger::with_recursive_triggers(self.recursive_triggers, || {
                    execute_in_tx_ref(
                        &mut tx,
                        &mut self.schema,
                        &mut self.last_execution_stats,
                        &mut counters,
                        plan,
                        &mut ops,
                        params,
                        self.foreign_keys_enabled,
                    )
                });
                if res.is_err() {
                    super::trigger::clear_pending_raise();
                }
                #[cfg(feature = "write-profile")]
                {
                    let exec_ns = exec_started.elapsed().as_nanos();
                    sqlite_types::write_profile::with_write_profile_mut(|p| {
                        p.exec_stmt_ns += exec_ns;
                        p.exec_stmt_calls += 1;
                    });
                }
                if res.is_err() && super::trigger::is_raise_rollback() {
                    super::trigger::clear_pending_raise();
                    commit_on_fail_err = false;
                } else if res.is_err() && super::trigger::is_raise_fail() {
                    super::trigger::clear_pending_raise();
                    commit_on_fail_err = true;
                } else if let Err(ref err) = res
                    && is_or_fail_constraint_err(plan, err)
                {
                    commit_on_fail_err = true;
                }
                res
            })();
            match init_res {
                Ok(res) => match tx.commit() {
                    Ok(_) => Ok(res),
                    Err(err) => Err(err.into()),
                },
                Err(err) => {
                    if commit_on_fail_err {
                        let _ = tx.commit();
                    } else {
                        let _ = tx.rollback();
                    }
                    Err(err)
                }
            }
        };
        if outcome.is_ok() {
            self.schema.loaded_schema_cookie = self.tx_manager.pager().current_schema_cookie();
        } else {
            let _ = self.schema.reload(&mut self.tx_manager);
        }
        self.session_counters = counters;
        outcome
    }

    fn execute_prepared_read(
        &mut self,
        stmt: &mut PreparedStatement,
    ) -> Result<ExecutionResult, EngineError> {
        let sync_mode = self.tx_manager.sync_mode();
        let schema = &mut self.schema;
        let tx_manager = &mut self.tx_manager;
        let counters = self.session_counters;
        let mem_limit = self.max_operator_memory;
        let (outcome, exec_stats) =
            tx_manager.with_shared_read_validated(|pager, validation| {
                schema.refresh_from_pager(pager, validation.schema_cookie)?;
                let PreparedStatement {
                    statement,
                    params,
                    cached,
                    ..
                } = stmt;
                let physical = ensure_compiled_parts(statement, cached, schema, None)?;
                match physical {
                    PhysicalPlan::Query(op) => {
                        let (query, exec_stats) =
                            crate::execution::with_operator_memory_budget(mem_limit, || {
                                with_session_counters(counters.0, counters.1, || {
                                    run_query_with_metrics(op, &mut &*pager, params)
                                })
                            })?;
                        Ok((ExecutionResult::Query(query), Some(exec_stats)))
                    }
                    PhysicalPlan::ExplainQueryPlan(inner) => Ok((
                        ExecutionResult::Query(QueryResult {
                            columns: vec!["detail".to_owned()],
                            rows: explain_physical_plan(inner),
                        }),
                        None,
                    )),
                    PhysicalPlan::Pragma {
                        schema: db_schema,
                        name,
                        arg,
                    } => {
                        let res = execute_read_pragma(
                            pager,
                            &schema.catalog,
                            db_schema.as_deref(),
                            name,
                            arg.as_ref(),
                            sync_mode,
                            self.foreign_keys_enabled,
                        )?;
                        Ok((res, None))
                    }
                    _ => Err(EngineError::Execution(
                        "unexpected non-query plan during shared read".to_owned(),
                    )),
                }
            })?;
        if let Some(exec_stats) = exec_stats {
            self.last_execution_stats = exec_stats;
        }
        Ok(outcome)
    }

    /// Executes a prepared `SELECT` (or `EXPLAIN QUERY PLAN`) statement and returns its [`QueryResult`].
    ///
    /// # Errors
    /// Returns [`EngineError`] if the statement belongs to another [`Database`], is not a
    /// read query, or execution fails.
    pub fn query_prepared(
        &mut self,
        stmt: &mut PreparedStatement,
    ) -> Result<QueryResult, EngineError> {
        if stmt.db_id != self.db_id {
            return Err(EngineError::Execution(
                "prepared statement belongs to a different Database instance".to_owned(),
            ));
        }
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
        match self.execute_prepared_read(stmt)? {
            ExecutionResult::Query(result) => Ok(result),
            _ => Err(EngineError::Execution(
                "query_prepared() requires a SELECT statement".to_owned(),
            )),
        }
    }

    /// Executes a prepared `SELECT` statement and returns both its [`QueryResult`] and [`ExecutionStats`].
    ///
    /// # Errors
    /// Returns [`EngineError`] if execution fails or the statement is not a `SELECT` query.
    pub fn query_prepared_with_stats(
        &mut self,
        stmt: &mut PreparedStatement,
    ) -> Result<(QueryResult, ExecutionStats), EngineError> {
        let result = self.query_prepared(stmt)?;
        Ok((result, self.last_execution_stats))
    }

    /// Parses and executes one or more semicolon-separated SQL statements.
    ///
    /// When no explicit `BEGIN` transaction is open, each DML/DDL statement executes in an
    /// autocommitted write transaction. When `BEGIN` is issued inside `sql`, subsequent statements
    /// share that write transaction until `COMMIT` or `ROLLBACK` in the same call.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parsing, planning, or execution fails, or if a `BEGIN` block
    /// is left open without `COMMIT` or `ROLLBACK`.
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
        let mut iter = statements.into_iter();

        while let Some(stmt) = iter.next() {
            match stmt {
                Statement::Begin => {
                    results.push(ExecutionResult::Ok);
                    self.execute_explicit_block(None, &mut iter, &mut results)?;
                }
                Statement::Savepoint { name } => {
                    results.push(ExecutionResult::Ok);
                    self.execute_explicit_block(Some(name), &mut iter, &mut results)?;
                }
                Statement::Release { name } | Statement::RollbackTo { name } => {
                    return Err(EngineError::Execution(format!("no such savepoint: {name}")));
                }
                Statement::Commit => {
                    return Err(EngineError::Execution(
                        "cannot COMMIT: no transaction is active".to_owned(),
                    ));
                }
                Statement::Rollback => {
                    return Err(EngineError::Execution(
                        "cannot ROLLBACK: no transaction is active".to_owned(),
                    ));
                }
                Statement::Select(_) | Statement::ExplainQueryPlan(_) => {
                    results.push(self.execute_shared_read_statement(stmt)?);
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("wal_checkpoint") => {
                    results
                        .push(self.execute_wal_checkpoint_pragma(schema.as_deref(), arg.as_ref())?);
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("wal_autocheckpoint") => {
                    results.push(
                        self.execute_wal_autocheckpoint_pragma(schema.as_deref(), arg.as_ref())?,
                    );
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("busy_timeout") => {
                    results
                        .push(self.execute_busy_timeout_pragma(schema.as_deref(), arg.as_ref())?);
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    arg: Some(ref arg),
                } if name.eq_ignore_ascii_case("foreign_keys") => {
                    crate::execution::pragma::validate_pragma_schema(schema.as_deref())?;
                    self.foreign_keys_enabled =
                        crate::execution::pragma::parse_foreign_keys_arg(arg)?;
                    results.push(ExecutionResult::Ok);
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("recursive_triggers") => {
                    crate::execution::pragma::validate_pragma_schema(schema.as_deref())?;
                    if let Some(arg) = arg {
                        self.recursive_triggers =
                            crate::execution::pragma::parse_foreign_keys_arg(arg)?;
                        results.push(ExecutionResult::Ok);
                    } else {
                        results.push(ExecutionResult::Query(QueryResult {
                            columns: vec!["recursive_triggers".to_owned()],
                            rows: vec![vec![sqlite_types::Value::Integer(i64::from(u8::from(
                                self.recursive_triggers,
                            )))]],
                        }));
                    }
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("max_operator_memory") => {
                    crate::execution::pragma::validate_pragma_schema(schema.as_deref())?;
                    if let Some(arg) = arg {
                        let bytes = match arg {
                            crate::sql::PragmaArg::Integer(n) if *n >= 0 => {
                                usize::try_from(*n).unwrap_or(usize::MAX)
                            }
                            _ => {
                                return Err(EngineError::Execution(
                                    "max_operator_memory must be a non-negative integer".to_owned(),
                                ));
                            }
                        };
                        self.max_operator_memory = bytes;
                        results.push(ExecutionResult::Ok);
                    } else {
                        results.push(ExecutionResult::Query(QueryResult {
                            columns: vec!["max_operator_memory".to_owned()],
                            rows: vec![vec![super::Value::Integer(
                                i64::try_from(self.max_operator_memory).unwrap_or(i64::MAX),
                            )]],
                        }));
                    }
                }
                Statement::Pragma {
                    ref name, ref arg, ..
                } if !is_mutating_pragma(name, arg.as_ref()) => {
                    results.push(self.execute_shared_read_statement(stmt)?);
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    arg: Some(ref arg),
                } if name.eq_ignore_ascii_case("journal_mode") => {
                    results.push(self.execute_journal_mode_pragma(schema.as_deref(), arg)?);
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    arg: Some(ref arg),
                } if name.eq_ignore_ascii_case("synchronous") => {
                    results.push(self.execute_synchronous_pragma(schema.as_deref(), arg)?);
                }
                Statement::Vacuum { schema } => {
                    results.push(self.execute_vacuum(schema.as_deref())?);
                }
                write_stmt => {
                    let outcome = self.execute_autocommit_write(write_stmt)?;
                    results.push(outcome);
                }
            }
        }

        Ok(results)
    }

    fn execute_journal_mode_pragma(
        &mut self,
        schema_name: Option<&str>,
        arg: &crate::sql::PragmaArg,
    ) -> Result<ExecutionResult, EngineError> {
        validate_pragma_schema(schema_name)?;
        let requested = parse_journal_mode_name(arg)?;
        if self.tx_manager.is_in_memory() {
            if requested.eq_ignore_ascii_case("memory") {
                return Ok(journal_mode_query_result("memory"));
            }
            return Err(EngineError::Execution(format!(
                "journal_mode '{requested}' is not supported; sqlite-rs uses memory mode"
            )));
        }

        if requested.eq_ignore_ascii_case("wal") {
            self.tx_manager.switch_to_wal_mode()?;
            self.schema.reload(&mut self.tx_manager)?;
            return Ok(journal_mode_query_result("wal"));
        }
        if requested.eq_ignore_ascii_case("delete") {
            self.tx_manager.switch_to_delete_mode()?;
            self.schema.reload(&mut self.tx_manager)?;
            return Ok(journal_mode_query_result("delete"));
        }
        Err(EngineError::Execution(format!(
            "journal_mode '{requested}' is not supported on file-backed databases"
        )))
    }

    fn execute_synchronous_pragma(
        &mut self,
        schema_name: Option<&str>,
        arg: &crate::sql::PragmaArg,
    ) -> Result<ExecutionResult, EngineError> {
        validate_pragma_schema(schema_name)?;
        let mode = parse_synchronous_mode_arg(arg)?;
        self.tx_manager.set_sync_mode(mode);
        Ok(ExecutionResult::Ok)
    }

    fn execute_wal_checkpoint_pragma(
        &mut self,
        schema_name: Option<&str>,
        arg: Option<&crate::sql::PragmaArg>,
    ) -> Result<ExecutionResult, EngineError> {
        validate_pragma_schema(schema_name)?;
        let mode = parse_wal_checkpoint_mode_arg(arg)?;
        let outcome = self.tx_manager.checkpoint(mode)?;
        Ok(wal_checkpoint_query_result(outcome))
    }

    fn execute_wal_autocheckpoint_pragma(
        &mut self,
        schema_name: Option<&str>,
        arg: Option<&crate::sql::PragmaArg>,
    ) -> Result<ExecutionResult, EngineError> {
        validate_pragma_schema(schema_name)?;
        if let Some(arg) = arg {
            let threshold = parse_wal_autocheckpoint_arg(arg)?;
            self.tx_manager.set_wal_autocheckpoint(threshold);
        }
        Ok(wal_autocheckpoint_query_result(
            self.tx_manager.wal_autocheckpoint(),
        ))
    }

    fn execute_busy_timeout_pragma(
        &mut self,
        schema_name: Option<&str>,
        arg: Option<&crate::sql::PragmaArg>,
    ) -> Result<ExecutionResult, EngineError> {
        validate_pragma_schema(schema_name)?;
        if let Some(arg) = arg {
            let ms = parse_busy_timeout_arg(arg)?;
            self.tx_manager
                .set_busy_timeout(std::time::Duration::from_millis(ms));
        }
        Ok(busy_timeout_query_result(self.tx_manager.busy_timeout()))
    }

    fn execute_shared_read_statement(
        &mut self,
        stmt: Statement,
    ) -> Result<ExecutionResult, EngineError> {
        let sync_mode = self.tx_manager.sync_mode();
        let schema = &mut self.schema;
        let tx_manager = &mut self.tx_manager;
        let counters = self.session_counters;
        let mem_limit = self.max_operator_memory;
        let (outcome, exec_stats) =
            tx_manager.with_shared_read_validated(|pager, validation| {
                schema.refresh_from_pager(pager, validation.schema_cookie)?;
                let physical = PhysicalPlanner::plan_with_stats(
                    PlanBuilder::build(stmt, &schema.catalog)?,
                    &schema.stats,
                );
                match physical {
                    PhysicalPlan::Query(op) => {
                        let (query, exec_stats) =
                            crate::execution::with_operator_memory_budget(mem_limit, || {
                                with_session_counters(counters.0, counters.1, || {
                                    run_query_with_metrics(&op, &mut &*pager, &[])
                                })
                            })?;
                        Ok((ExecutionResult::Query(query), Some(exec_stats)))
                    }
                    PhysicalPlan::ExplainQueryPlan(inner) => Ok((
                        ExecutionResult::Query(QueryResult {
                            columns: vec!["detail".to_owned()],
                            rows: explain_physical_plan(&inner),
                        }),
                        None,
                    )),
                    PhysicalPlan::Pragma {
                        schema: db_schema,
                        name,
                        arg,
                    } => {
                        let res = execute_read_pragma(
                            pager,
                            &schema.catalog,
                            db_schema.as_deref(),
                            &name,
                            arg.as_ref(),
                            sync_mode,
                            self.foreign_keys_enabled,
                        )?;
                        Ok((res, None))
                    }
                    _ => Err(EngineError::Execution(
                        "unexpected non-query plan during shared read".to_owned(),
                    )),
                }
            })?;
        if let Some(exec_stats) = exec_stats {
            self.last_execution_stats = exec_stats;
        }
        Ok(outcome)
    }

    fn execute_autocommit_write(
        &mut self,
        stmt: Statement,
    ) -> Result<ExecutionResult, EngineError> {
        let mut ops = Vec::new();
        let mut counters = self.session_counters;
        let outcome = {
            let mut tx = self.tx_manager.begin()?;
            tx.set_autocommit(true);
            let mut commit_on_fail_err = false;
            let init_res: Result<ExecutionResult, EngineError> = (|| {
                self.schema.refresh_in_tx(&tx)?;
                #[cfg(feature = "write-profile")]
                let plan_started = std::time::Instant::now();
                let plan = PhysicalPlanner::plan_with_stats(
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
                let res = super::trigger::with_recursive_triggers(self.recursive_triggers, || {
                    execute_in_tx_ref(
                        &mut tx,
                        &mut self.schema,
                        &mut self.last_execution_stats,
                        &mut counters,
                        &plan,
                        &mut ops,
                        &[],
                        self.foreign_keys_enabled,
                    )
                });
                if res.is_err() && super::trigger::is_raise_rollback() {
                    super::trigger::clear_pending_raise();
                    commit_on_fail_err = false;
                } else if res.is_err() && super::trigger::is_raise_fail() {
                    super::trigger::clear_pending_raise();
                    commit_on_fail_err = true;
                } else if let Err(ref err) = res
                    && is_or_fail_constraint_err(&plan, err)
                {
                    commit_on_fail_err = true;
                }
                res
            })();
            match init_res {
                Ok(res) => match tx.commit() {
                    Ok(_) => Ok(res),
                    Err(err) => Err(err.into()),
                },
                Err(err) => {
                    if commit_on_fail_err {
                        let _ = tx.commit();
                    } else {
                        let _ = tx.rollback();
                    }
                    Err(err)
                }
            }
        };
        if outcome.is_ok() {
            self.schema.loaded_schema_cookie = self.tx_manager.pager().current_schema_cookie();
        } else {
            let _ = self.schema.reload(&mut self.tx_manager);
        }
        self.session_counters = counters;
        outcome
    }

    #[allow(clippy::too_many_lines)]
    fn execute_explicit_block<I>(
        &mut self,
        initial_savepoint: Option<String>,
        iter: &mut I,
        results: &mut Vec<ExecutionResult>,
    ) -> Result<(), EngineError>
    where
        I: Iterator<Item = crate::sql::Statement>,
    {
        enum BlockEnd {
            Committed,
            RolledBack,
            Unterminated,
            Failed(EngineError),
        }

        let started_with_savepoint = initial_savepoint.is_some();
        let mut counters = self.session_counters;
        let outcome = {
            let rtx = self.tx_manager.begin_read()?;
            let cookie = rtx.current_schema_cookie();
            self.schema.refresh_from_pager(rtx.pager(), cookie)?;
            let mut active = Some(ActiveDeferredTx::Read(rtx));
            let mut end = BlockEnd::Unterminated;
            let mut insert_cache = InsertPlanCache::new();
            let mut insert_ops = Vec::new();
            let mut savepoints: Vec<ActiveSavepoint> = Vec::new();
            if let Some(sp_name) = initial_savepoint {
                match upgrade_deferred_to_write(&mut active, &mut self.schema) {
                    Ok(tx) => push_savepoint_on_tx(tx, &self.schema, &mut savepoints, &sp_name),
                    Err(err) => {
                        if let Some(tx) = active.take() {
                            let _ = tx.rollback();
                        }
                        return Err(err);
                    }
                }
            }

            for inner_stmt in iter {
                if let Statement::Insert {
                    conflict_action: ConflictAction::Abort,
                    table,
                    alias: None,
                    columns,
                    source: InsertSource::Values(values),
                    on_conflict,
                    returning,
                } = &inner_stmt
                    && !self.schema.catalog.has_triggers_on_table(table)
                    && on_conflict.is_empty()
                    && returning.is_empty()
                {
                    let mut last_rowid_out = None;
                    let res = (|| -> Result<usize, EngineError> {
                        let tx = upgrade_deferred_to_write(&mut active, &mut self.schema)?;
                        let (inserted, last_rid) = try_execute_cached_insert(
                            tx,
                            &self.schema.catalog,
                            &mut insert_cache,
                            &mut insert_ops,
                            table,
                            columns.as_deref(),
                            values,
                            &mut last_rowid_out,
                        )?;
                        counters.1 = inserted;
                        if let Some(rid) = last_rid {
                            counters.0 = rid;
                        }
                        Ok(inserted)
                    })();
                    match res {
                        Ok(inserted) => {
                            results.push(ExecutionResult::RowsAffected(inserted));
                            continue;
                        }
                        Err(err) => {
                            if !matches!(err, EngineError::Plan(_) | EngineError::Sql(_)) {
                                counters.1 = 0;
                            }
                            if let Some(rid) = last_rowid_out {
                                counters.0 = rid;
                            }
                            end = BlockEnd::Failed(err);
                            break;
                        }
                    }
                }

                #[cfg(feature = "write-profile")]
                let plan_started = std::time::Instant::now();
                let logical = match PlanBuilder::build(inner_stmt, &self.schema.catalog) {
                    Ok(plan) => plan,
                    Err(err) => {
                        end = BlockEnd::Failed(err.into());
                        break;
                    }
                };
                let physical = PhysicalPlanner::plan_with_stats(logical, &self.schema.stats);
                #[cfg(feature = "write-profile")]
                {
                    let plan_ns = plan_started.elapsed().as_nanos();
                    sqlite_types::write_profile::with_write_profile_mut(|p| {
                        p.plan_ns += plan_ns;
                        p.plan_calls += 1;
                    });
                }
                match physical {
                    PhysicalPlan::TransactionControl(TxControlOp::Begin) => {
                        end = BlockEnd::Failed(EngineError::Execution(
                            "cannot start a transaction within an active transaction".to_owned(),
                        ));
                        break;
                    }
                    PhysicalPlan::TransactionControl(TxControlOp::Commit) => {
                        let tx = active.take().expect("transaction active in loop");
                        end = match tx.commit() {
                            Ok(()) => {
                                results.push(ExecutionResult::Ok);
                                BlockEnd::Committed
                            }
                            Err(err) => BlockEnd::Failed(err),
                        };
                        break;
                    }
                    PhysicalPlan::TransactionControl(TxControlOp::Rollback) => {
                        let tx = active.take().expect("transaction active in loop");
                        end = match tx.rollback() {
                            Ok(()) => {
                                results.push(ExecutionResult::Ok);
                                BlockEnd::RolledBack
                            }
                            Err(err) => BlockEnd::Failed(err),
                        };
                        break;
                    }
                    PhysicalPlan::TransactionControl(TxControlOp::Savepoint(name)) => {
                        match upgrade_deferred_to_write(&mut active, &mut self.schema) {
                            Ok(tx) => {
                                push_savepoint_on_tx(tx, &self.schema, &mut savepoints, &name);
                                results.push(ExecutionResult::Ok);
                            }
                            Err(err) => {
                                end = BlockEnd::Failed(err);
                                break;
                            }
                        }
                    }
                    PhysicalPlan::TransactionControl(TxControlOp::Release(name)) => {
                        let res = (|| -> Result<bool, EngineError> {
                            let tx = upgrade_deferred_to_write(&mut active, &mut self.schema)?;
                            release_savepoint_on_tx(tx, &mut savepoints, &name)?;
                            Ok(started_with_savepoint && savepoints.is_empty())
                        })();
                        match res {
                            Ok(true) => {
                                let tx = active.take().expect("transaction active in loop");
                                end = match tx.commit() {
                                    Ok(()) => {
                                        results.push(ExecutionResult::Ok);
                                        BlockEnd::Committed
                                    }
                                    Err(err) => BlockEnd::Failed(err),
                                };
                                break;
                            }
                            Ok(false) => results.push(ExecutionResult::Ok),
                            Err(err) => {
                                end = BlockEnd::Failed(err);
                                break;
                            }
                        }
                    }
                    PhysicalPlan::TransactionControl(TxControlOp::RollbackTo(name)) => {
                        let res = (|| -> Result<(), EngineError> {
                            let tx = upgrade_deferred_to_write(&mut active, &mut self.schema)?;
                            rollback_to_savepoint_on_tx(
                                tx,
                                &mut self.schema,
                                &mut insert_cache,
                                &mut savepoints,
                                &name,
                            )
                        })();
                        match res {
                            Ok(()) => results.push(ExecutionResult::Ok),
                            Err(err) => {
                                end = BlockEnd::Failed(err);
                                break;
                            }
                        }
                    }
                    other => {
                        match execute_in_deferred_tx(
                            &mut active,
                            &mut self.schema,
                            &mut self.last_execution_stats,
                            &mut counters,
                            &other,
                            &mut insert_ops,
                            &[],
                            self.foreign_keys_enabled,
                        ) {
                            Ok(res) => results.push(res),
                            Err(err) => {
                                end = BlockEnd::Failed(err);
                                break;
                            }
                        }
                    }
                }
            }

            if let Some(tx) = active.take() {
                let _ = tx.rollback();
            }
            end
        };
        self.session_counters = counters;

        match outcome {
            BlockEnd::Committed => {
                self.schema.loaded_schema_cookie = self.tx_manager.pager().current_schema_cookie();
                Ok(())
            }
            BlockEnd::RolledBack => self.schema.reload(&mut self.tx_manager),
            BlockEnd::Unterminated => {
                let _ = self.schema.reload(&mut self.tx_manager);
                Err(EngineError::Execution(
                    "unterminated BEGIN transaction in execute(); add COMMIT or ROLLBACK"
                        .to_owned(),
                ))
            }
            BlockEnd::Failed(err) => {
                let _ = self.schema.reload(&mut self.tx_manager);
                Err(err)
            }
        }
    }
}
