use super::{
    ActiveDeferredTx, ActiveSavepoint, ConflictAction, Database, EngineError, ExecutionResult,
    ExecutionStats, Expr, InsertPlanCache, InsertSource, JoinType, JournalStore, Literal,
    LockableStore, PhysicalPlan, PhysicalPlanner, PlanBuilder, PreparedStatement, QueryExpr,
    QueryResult, SchemaState, Statement, TxControlOp, WritablePageStore, WriteTransaction,
    busy_timeout_query_result, ensure_compiled_parts, execute_in_deferred_tx, execute_in_tx_ref,
    execute_read_pragma, explain_physical_plan, is_mutating_pragma, journal_mode_query_result,
    parse_busy_timeout_arg, parse_journal_mode_name, parse_statements, parse_synchronous_mode_arg,
    parse_wal_autocheckpoint_arg, parse_wal_checkpoint_mode_arg, push_savepoint_on_tx,
    release_savepoint_on_tx, rollback_to_savepoint_on_tx, run_query_with_metrics,
    try_execute_cached_insert, upgrade_deferred_to_write, validate_pragma_schema,
    wal_autocheckpoint_query_result, wal_checkpoint_query_result, with_session_counters,
};
use crate::execution::pragma::{
    database_list_query_result, parse_query_only_arg, query_only_query_result,
};
use sqlite_types::Value;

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
        let _scope = self.runtime.start("")?;

        if stmt.db_id != self.db_id {
            return Err(EngineError::Execution(
                "prepared statement belongs to a different Database instance".to_owned(),
            ));
        }

        if let Some(sql) = stmt.original_sql.as_deref()
            && (self.attached.active() || stmt.routed)
        {
            return self
                .run_attached(sql, &stmt.params)?
                .pop()
                .ok_or_else(|| EngineError::Execution("empty statement".into()));
        }
        if let Statement::Pragma { name, .. } = &stmt.statement
            && (name.eq_ignore_ascii_case("cache_size") || name.eq_ignore_ascii_case("page_size"))
            && let Some(sql) = stmt.original_sql.as_deref()
        {
            return self
                .local_batch(sql)?
                .pop()
                .ok_or_else(|| EngineError::Execution("missing pragma".into()));
        }
        if let Statement::Pragma { schema, name, arg } = &stmt.statement
            && name.eq_ignore_ascii_case("locking_mode")
        {
            return self.locking_mode(schema.as_deref(), arg.as_ref());
        }
        let is_read_only = matches!(
            &stmt.statement,
            Statement::Select(_) | Statement::ExplainQueryPlan(_)
        ) || matches!(
            &stmt.statement,
            Statement::Pragma { name, arg, .. } if !is_mutating_pragma(name, arg.as_ref())
        );
        if is_read_only {
            return self.execute_prepared_read(stmt).and_then(check_output);
        }
        if let Statement::Vacuum { schema, into } = &stmt.statement {
            if let Some(expr) = into {
                return self.vacuum_into(schema.as_deref(), expr, &stmt.params);
            }
            if self.query_only {
                return Err(sqlite_storage::StorageError::ReadOnly.into());
            }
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
        let spill_config = self.spill_config();
        let prev_gen = self.schema.catalog_generation;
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
                let plan = &ensure_compiled_parts(statement, cached, &self.schema, None)?.physical;
                #[cfg(feature = "write-profile")]
                let exec_started = std::time::Instant::now();
                let res = crate::execution::with_spill_context(spill_config, || {
                    super::trigger::with_recursive_triggers(self.recursive_triggers, || {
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
                    })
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
                res.and_then(check_output)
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
            let current_cookie = self.tx_manager.pager().current_schema_cookie();
            if self.schema.catalog_generation == prev_gen
                && current_cookie != self.schema.loaded_schema_cookie
            {
                let _ = self.schema.reload(&mut self.tx_manager);
            } else {
                self.schema.loaded_schema_cookie = current_cookie;
            }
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
        let spill_config = self.spill_config();
        let schema = &mut self.schema;
        let tx_manager = &mut self.tx_manager;
        let counters = self.session_counters;
        let (outcome, exec_stats) =
            tx_manager.with_shared_read_validated(|pager, validation| {
                schema.refresh_from_pager(pager, validation.schema_cookie)?;
                let PreparedStatement {
                    statement,
                    params,
                    cached,
                    ..
                } = stmt;
                #[cfg(feature = "write-profile")]
                let plan_at = std::time::Instant::now();
                let physical = &ensure_compiled_parts(statement, cached, schema, None)?.physical;
                #[cfg(feature = "write-profile")]
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.read_path.plan_ns += plan_at.elapsed().as_nanos();
                });
                match physical {
                    PhysicalPlan::Query(op) => {
                        let (query, exec_stats) =
                            crate::execution::with_spill_context(spill_config.clone(), || {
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
        match self.execute_prepared(stmt)? {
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
        let _scope = self.runtime.start(sql)?;
        if self.attached.active() || super::attached::special(sql) {
            return self.run_attached(sql, &[]);
        }
        self.local_batch(sql)
    }
    #[allow(clippy::too_many_lines)]
    pub(super) fn local_batch(&mut self, sql: &str) -> Result<Vec<ExecutionResult>, EngineError> {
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
                Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("locking_mode") => {
                    results.push(self.locking_mode(schema.as_deref(), arg.as_ref())?);
                }
                Statement::Begin(mode) => {
                    results.push(ExecutionResult::Ok);
                    self.execute_explicit_block(mode, None, &mut iter, &mut results)?;
                }
                Statement::Savepoint { name } => {
                    results.push(ExecutionResult::Ok);
                    self.execute_explicit_block(
                        crate::TransactionMode::Deferred,
                        Some(name),
                        &mut iter,
                        &mut results,
                    )?;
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
                } if name.eq_ignore_ascii_case("cache_size") => {
                    crate::execution::pragma::validate_pragma_schema(schema.as_deref())?;
                    if let Some(arg) = arg {
                        if let crate::sql::PragmaArg::Integer(n) = arg {
                            self.cache_setting = i32::try_from(*n).unwrap_or(0);
                            self.apply_cache_setting();
                        }
                        results.push(ExecutionResult::Ok);
                    } else {
                        results.push(ExecutionResult::Query(QueryResult {
                            columns: vec!["cache_size".into()],
                            rows: vec![vec![super::Value::Integer(i64::from(self.cache_setting))]],
                        }));
                    }
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    arg: Some(ref arg),
                } if name.eq_ignore_ascii_case("page_size") => {
                    crate::execution::pragma::validate_pragma_schema(schema.as_deref())?;
                    if let crate::sql::PragmaArg::Integer(n) = arg
                        && let Ok(n) = u32::try_from(*n)
                        && let Ok(size) = sqlite_storage::PageSize::new(n)
                        && !self.tx_manager.is_wal_mode()
                    {
                        self.pending_size = Some(size);
                        if self.tx_manager.pager().page_count() == 1
                            && self.schema.catalog.tables().is_empty()
                            && !self.query_only
                            && self.tx_manager.pager().store().is_writable()
                        {
                            self.execute_vacuum(None)?;
                        }
                    }
                    results.push(ExecutionResult::Ok);
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("temp_store") => {
                    crate::execution::pragma::validate_pragma_schema(schema.as_deref())?;
                    if let Some(arg) = arg {
                        self.temp_store = crate::execution::pragma::parse_temp_store_arg(arg)?;
                        results.push(ExecutionResult::Ok);
                    } else {
                        results.push(ExecutionResult::Query(QueryResult {
                            columns: vec!["temp_store".to_owned()],
                            rows: vec![vec![super::Value::Integer(self.temp_store.as_i64())]],
                        }));
                    }
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("auto_vacuum") => {
                    crate::execution::pragma::validate_pragma_schema(schema.as_deref())?;
                    if let Some(arg) = arg {
                        let mode = crate::execution::pragma::parse_auto_vacuum_arg(arg)?;
                        self.pending_auto_vacuum = Some(mode);
                        let current_mode = self.tx_manager.pager().auto_vacuum_mode();
                        let is_empty_db = self.tx_manager.pager().page_count() <= 1
                            && self.schema.catalog.tables().is_empty();
                        let can_toggle_incr = current_mode != sqlite_types::AutoVacuumMode::None
                            && mode != sqlite_types::AutoVacuumMode::None;
                        if is_empty_db || can_toggle_incr {
                            let mut tx = self.tx_manager.begin()?;
                            tx.configure_auto_vacuum_header(mode)?;
                            tx.commit()?;
                            self.pending_auto_vacuum = None;
                        }
                        results.push(ExecutionResult::Ok);
                    } else {
                        let mode = self
                            .pending_auto_vacuum
                            .unwrap_or_else(|| self.tx_manager.pager().auto_vacuum_mode());
                        results.push(ExecutionResult::Query(QueryResult {
                            columns: vec!["auto_vacuum".to_owned()],
                            rows: vec![vec![super::Value::Integer(i64::from(mode.as_u8()))]],
                        }));
                    }
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("incremental_vacuum") => {
                    crate::execution::pragma::validate_pragma_schema(schema.as_deref())?;
                    let max_steps = match arg {
                        None => 0_u32,
                        Some(crate::sql::PragmaArg::Integer(n)) => {
                            if *n <= 0 {
                                0_u32
                            } else {
                                u32::try_from(*n).unwrap_or(u32::MAX)
                            }
                        }
                        Some(_) => {
                            return Err(EngineError::Execution(
                                "incremental_vacuum argument must be an integer".to_owned(),
                            ));
                        }
                    };
                    if self.tx_manager.pager().auto_vacuum_mode()
                        == sqlite_types::AutoVacuumMode::Incremental
                    {
                        let mut tx = self.tx_manager.begin()?;
                        let _ = tx.run_auto_vacuum_steps(Some(max_steps))?;
                        tx.commit()?;
                    }
                    results.push(ExecutionResult::Ok);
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
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("query_only") => {
                    validate_pragma_schema(schema.as_deref())?;
                    if let Some(arg) = arg {
                        self.query_only = parse_query_only_arg(arg)?;
                        results.push(ExecutionResult::Ok);
                    } else {
                        results.push(query_only_query_result(self.query_only));
                    }
                }
                Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } if name.eq_ignore_ascii_case("database_list") => {
                    validate_pragma_schema(schema.as_deref())?;
                    if arg.is_some() {
                        return Err(EngineError::Execution(
                            "PRAGMA database_list takes no arguments".to_owned(),
                        ));
                    }
                    results.push(database_list_query_result(self.db_path.as_deref()));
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
                Statement::Vacuum {
                    schema,
                    into: Some(expr),
                } => results.push(self.vacuum_into(schema.as_deref(), &expr, &[])?),
                Statement::Vacuum { schema, .. } => {
                    if self.query_only {
                        return Err(EngineError::Execution(
                            "attempt to write a readonly database".to_owned(),
                        ));
                    }
                    results.push(self.execute_vacuum(schema.as_deref())?);
                }
                write_stmt => {
                    let outcome = self.execute_autocommit_write(write_stmt)?;
                    results.push(outcome);
                }
            }
        }

        if self.runtime.limits.max_row_bytes < 1_000_000_000 {
            for result in &results {
                check_rows(result)?;
            }
        }
        Ok(results)
    }

    fn locking_mode(
        &mut self,
        schema: Option<&str>,
        arg: Option<&crate::sql::PragmaArg>,
    ) -> Result<ExecutionResult, EngineError> {
        validate_pragma_schema(schema)?;
        // The unqualified getter reports the connection default. An in-memory
        // pager or a WAL opened without shared memory may stay exclusive.
        let requested =
            arg.and_then(|a| parse_journal_mode_name(a).ok())
                .and_then(|mode| match mode.to_ascii_lowercase().as_str() {
                    "exclusive" => Some(true),
                    "normal" => Some(false),
                    _ => None,
                });
        if let Some(enabled) = requested {
            if schema.is_none() {
                self.default_mode = if enabled {
                    super::database::LockMode::Exclusive
                } else {
                    super::database::LockMode::Normal
                };
            }
            if !self.tx_manager.exclusive_wal {
                self.tx_manager.set_exclusive_mode(enabled);
            }
        }
        let exclusive = if requested.is_none() && schema.is_none() {
            self.default_mode == super::database::LockMode::Exclusive
        } else {
            self.tx_manager.is_in_memory() || self.tx_manager.exclusive_mode
        };
        let value = if exclusive { "exclusive" } else { "normal" };
        Ok(crate::execution::pragma::single_cell_query(
            "locking_mode",
            sqlite_types::Value::Text(value.into()),
        ))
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

        if self.query_only {
            return Err(EngineError::Execution(
                "attempt to write a readonly database".to_owned(),
            ));
        }
        if requested.eq_ignore_ascii_case("wal") {
            let sticky = self.tx_manager.exclusive_mode && !self.tx_manager.is_wal_mode();
            self.tx_manager.switch_to_wal_mode()?;
            self.tx_manager.exclusive_wal |= sticky;
            self.tx_manager.exclusive_validated = false;
            self.schema.reload(&mut self.tx_manager)?;
            return Ok(journal_mode_query_result("wal"));
        }
        if requested.eq_ignore_ascii_case("delete") {
            self.tx_manager.switch_to_delete_mode()?;
            self.tx_manager.exclusive_wal = false;
            self.tx_manager.exclusive_validated = false;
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
        self.tx_manager.exclusive_validated = false;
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
        let spill_config = self.spill_config();
        let schema = &mut self.schema;
        let tx_manager = &mut self.tx_manager;
        let counters = self.session_counters;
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
                            crate::execution::with_spill_context(spill_config.clone(), || {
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
        if self.query_only {
            return Err(EngineError::Execution(
                "attempt to write a readonly database".to_owned(),
            ));
        }
        let mut ops = Vec::new();
        let mut counters = self.session_counters;
        let spill_config = self.spill_config();
        let prev_gen = self.schema.catalog_generation;
        let outcome = {
            let mut tx = self.tx_manager.begin()?;
            tx.set_autocommit(true);
            let mut commit_on_fail_err = false;
            let init_res: Result<ExecutionResult, EngineError> = (|| {
                self.schema.refresh_in_tx(&tx)?;
                let stmt = rewrite_dml_with_ctes(stmt)?;
                let stmt = eval_insert_values_subqueries(&mut tx, &self.schema, stmt)?;
                if let Some(view_res) = try_execute_view_dml_on_tx(
                    &mut tx,
                    &self.schema,
                    self.foreign_keys_enabled,
                    &stmt,
                    &mut counters,
                ) {
                    return view_res;
                }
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
                let res = crate::execution::with_spill_context(spill_config, || {
                    super::trigger::with_recursive_triggers(self.recursive_triggers, || {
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
                    })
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
                res.and_then(check_output)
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
            let current_cookie = self.tx_manager.pager().current_schema_cookie();
            if self.schema.catalog_generation == prev_gen
                && current_cookie != self.schema.loaded_schema_cookie
            {
                let _ = self.schema.reload(&mut self.tx_manager);
            } else {
                self.schema.loaded_schema_cookie = current_cookie;
            }
        } else {
            let _ = self.schema.reload(&mut self.tx_manager);
        }
        self.session_counters = counters;
        outcome
    }

    #[allow(clippy::too_many_lines)]
    fn execute_explicit_block<I>(
        &mut self,
        mode: crate::TransactionMode,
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
        let spill_config = self.spill_config();
        let outcome = {
            let mut active = Some(ActiveDeferredTx::start(
                &mut self.tx_manager,
                &mut self.schema,
                mode,
            )?);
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
                if matches!(inner_stmt, Statement::Vacuum { .. }) {
                    end = BlockEnd::Failed(EngineError::Execution(
                        "cannot VACUUM from within a transaction".into(),
                    ));
                    break;
                }
                if let Err(err) =
                    ActiveDeferredTx::access(&mut active, &mut self.schema, &inner_stmt)
                {
                    end = BlockEnd::Failed(err);
                    break;
                }
                if let Statement::Pragma {
                    ref schema,
                    ref name,
                    ref arg,
                } = inner_stmt
                {
                    if name.eq_ignore_ascii_case("query_only") {
                        if let Err(err) = validate_pragma_schema(schema.as_deref()) {
                            end = BlockEnd::Failed(err);
                            break;
                        }
                        if let Some(arg) = arg {
                            match parse_query_only_arg(arg) {
                                Ok(v) => {
                                    self.query_only = v;
                                    results.push(ExecutionResult::Ok);
                                }
                                Err(err) => {
                                    end = BlockEnd::Failed(err);
                                    break;
                                }
                            }
                        } else {
                            results.push(query_only_query_result(self.query_only));
                        }
                        continue;
                    }
                    if name.eq_ignore_ascii_case("database_list") {
                        if let Err(err) = validate_pragma_schema(schema.as_deref()) {
                            end = BlockEnd::Failed(err);
                            break;
                        }
                        if arg.is_some() {
                            end = BlockEnd::Failed(EngineError::Execution(
                                "PRAGMA database_list takes no arguments".to_owned(),
                            ));
                            break;
                        }
                        results.push(database_list_query_result(self.db_path.as_deref()));
                        continue;
                    }
                }
                if let Statement::Insert {
                    with: None,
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
                    if self.query_only {
                        end = BlockEnd::Failed(EngineError::Execution(
                            "attempt to write a readonly database".to_owned(),
                        ));
                        break;
                    }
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

                let inner_stmt = match rewrite_dml_with_ctes(inner_stmt) {
                    Ok(s) => s,
                    Err(err) => {
                        end = BlockEnd::Failed(err);
                        break;
                    }
                };
                if self.query_only
                    && matches!(
                        inner_stmt,
                        Statement::Insert { .. }
                            | Statement::Update { .. }
                            | Statement::Delete { .. }
                    )
                {
                    end = BlockEnd::Failed(EngineError::Execution(
                        "attempt to write a readonly database".to_owned(),
                    ));
                    break;
                }
                if let Some(view_res) = try_execute_view_dml(
                    &mut active,
                    &mut self.schema,
                    self.foreign_keys_enabled,
                    &inner_stmt,
                    &mut counters,
                ) {
                    match view_res {
                        Ok(res) => {
                            results.push(res);
                            continue;
                        }
                        Err(err) => {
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
                        let is_read_op = matches!(
                            other,
                            PhysicalPlan::Query(_) | PhysicalPlan::ExplainQueryPlan(_)
                        ) || matches!(
                            other,
                            PhysicalPlan::Pragma { ref name, ref arg, .. } if !is_mutating_pragma(name, arg.as_ref())
                        );
                        if self.query_only && !is_read_op {
                            end = BlockEnd::Failed(EngineError::Execution(
                                "attempt to write a readonly database".to_owned(),
                            ));
                            break;
                        }
                        match crate::execution::with_spill_context(spill_config.clone(), || {
                            execute_in_deferred_tx(
                                &mut active,
                                &mut self.schema,
                                &mut self.last_execution_stats,
                                &mut counters,
                                &other,
                                &mut insert_ops,
                                &[],
                                self.foreign_keys_enabled,
                            )
                        })
                        .and_then(check_output)
                        {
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

#[allow(clippy::too_many_lines)]
pub(super) fn rewrite_dml_with_ctes(stmt: Statement) -> Result<Statement, EngineError> {
    use crate::planner::dml_cte::validate_dml_with_clause;
    match stmt {
        Statement::Insert {
            with: Some(w),
            conflict_action,
            table,
            alias,
            columns,
            mut source,
            mut on_conflict,
            returning,
        } => {
            validate_dml_with_clause(&w)?;
            match &mut source {
                InsertSource::Values(rows) => {
                    for row in rows {
                        for expr in row {
                            attach_with_to_expr(expr, &w);
                        }
                    }
                }
                InsertSource::Select(query) => {
                    attach_with_to_query(query, &w);
                }
                InsertSource::DefaultValues => {}
            }
            for clause in &mut on_conflict {
                if let crate::sql::UpsertAction::DoUpdate {
                    assignments,
                    where_clause,
                } = &mut clause.action
                {
                    for (_, expr) in assignments {
                        attach_with_to_expr(expr, &w);
                    }
                    if let Some(expr) = where_clause {
                        attach_with_to_expr(expr, &w);
                    }
                }
            }
            Ok(Statement::Insert {
                with: None,
                conflict_action,
                table,
                alias,
                columns,
                source,
                on_conflict,
                returning,
            })
        }
        Statement::Update {
            with: Some(w),
            conflict_action,
            table,
            alias,
            mut assignments,
            from,
            joins,
            mut filter,
            returning,
        } => {
            validate_dml_with_clause(&w)?;
            for (_, expr) in &mut assignments {
                attach_with_to_expr(expr, &w);
            }
            if let Some(ref mut expr) = filter {
                attach_with_to_expr(expr, &w);
            }
            let keep_with = from.is_some().then_some(w);
            Ok(Statement::Update {
                with: keep_with,
                conflict_action,
                table,
                alias,
                assignments,
                from,
                joins,
                filter,
                returning,
            })
        }
        Statement::Delete {
            with: Some(w),
            table,
            mut filter,
            returning,
        } => {
            validate_dml_with_clause(&w)?;
            if let Some(ref mut expr) = filter {
                attach_with_to_expr(expr, &w);
            }
            Ok(Statement::Delete {
                with: None,
                table,
                filter,
                returning,
            })
        }
        other => Ok(other),
    }
}

fn attach_with_to_query(query: &mut QueryExpr, outer_with: &crate::sql::WithClause) {
    match &mut query.with {
        None => query.with = Some(outer_with.clone()),
        Some(existing) => {
            let mut merged = Vec::with_capacity(outer_with.ctes.len() + existing.ctes.len());
            for cte in &outer_with.ctes {
                if !existing
                    .ctes
                    .iter()
                    .any(|e| e.name.eq_ignore_ascii_case(&cte.name))
                {
                    merged.push(cte.clone());
                }
            }
            merged.append(&mut existing.ctes);
            existing.ctes = merged;
            existing.recursive |= outer_with.recursive;
        }
    }
}

#[allow(clippy::too_many_lines)]
fn attach_with_to_expr(expr: &mut Expr, outer_with: &crate::sql::WithClause) {
    match expr {
        Expr::ScalarSubquery(query)
        | Expr::Exists { query, .. }
        | Expr::InSubquery { query, .. } => {
            attach_with_to_query(query, outer_with);
            if let Expr::InSubquery { expr: inner, .. } = expr {
                attach_with_to_expr(inner, outer_with);
            }
        }
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Column { .. } | Expr::Raise(_) => {}
        Expr::Function { args, filter, .. } => {
            for arg in args {
                attach_with_to_expr(arg, outer_with);
            }
            if let Some(f) = filter {
                attach_with_to_expr(f, outer_with);
            }
        }
        Expr::Window(call) => {
            for arg in &mut call.args {
                attach_with_to_expr(arg, outer_with);
            }
            if let Some(f) = &mut call.filter {
                attach_with_to_expr(f, outer_with);
            }
        }
        Expr::Unary { expr: inner, .. }
        | Expr::Collate { expr: inner, .. }
        | Expr::Cast { expr: inner, .. } => attach_with_to_expr(inner, outer_with),
        Expr::Binary { left, right, .. } => {
            attach_with_to_expr(left, outer_with);
            attach_with_to_expr(right, outer_with);
        }
        Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            attach_with_to_expr(inner, outer_with);
            attach_with_to_expr(low, outer_with);
            attach_with_to_expr(high, outer_with);
        }
        Expr::InList {
            expr: inner, list, ..
        } => {
            attach_with_to_expr(inner, outer_with);
            for item in list {
                attach_with_to_expr(item, outer_with);
            }
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op) = operand {
                attach_with_to_expr(op, outer_with);
            }
            for (w, t) in when_clauses {
                attach_with_to_expr(w, outer_with);
                attach_with_to_expr(t, outer_with);
            }
            if let Some(el) = else_clause {
                attach_with_to_expr(el, outer_with);
            }
        }
        Expr::Like {
            expr: inner,
            pattern,
            escape,
            ..
        } => {
            attach_with_to_expr(inner, outer_with);
            attach_with_to_expr(pattern, outer_with);
            if let Some(esc) = escape {
                attach_with_to_expr(esc, outer_with);
            }
        }
        Expr::RowValue(items) => {
            for item in items {
                attach_with_to_expr(item, outer_with);
            }
        }
    }
}

pub(super) fn eval_insert_values_subqueries<
    S: LockableStore + WritablePageStore,
    J: JournalStore,
>(
    tx: &mut WriteTransaction<'_, S, J>,
    schema: &SchemaState,
    stmt: Statement,
) -> Result<Statement, EngineError> {
    let Statement::Insert {
        with,
        conflict_action,
        table,
        alias,
        columns,
        source: InsertSource::Values(mut rows),
        on_conflict,
        returning,
    } = stmt
    else {
        return Ok(stmt);
    };
    let has_sq = rows.iter().any(|row| {
        row.iter().any(|e| {
            let mut found = false;
            crate::sql::visit_expr(e, &mut |node| {
                if matches!(
                    node,
                    Expr::ScalarSubquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }
                ) {
                    found = true;
                }
            });
            found
        })
    });
    if !has_sq {
        return Ok(Statement::Insert {
            with,
            conflict_action,
            table,
            alias,
            columns,
            source: InsertSource::Values(rows),
            on_conflict,
            returning,
        });
    }
    for row in &mut rows {
        for expr in row.iter_mut() {
            let q = QueryExpr {
                with: None,
                body: crate::sql::QueryBody::Select(Box::new(crate::sql::SelectStatement {
                    distinct: false,
                    columns: vec![crate::sql::SelectItem::Expr {
                        expr: expr.clone(),
                        alias: None,
                    }],
                    from: None,
                    joins: Vec::new(),
                    filter: None,
                    group_by: Vec::new(),
                    having: None,
                    windows: Vec::new(),
                    order_by: Vec::new(),
                    limit: None,
                    offset: None,
                })),
                order_by: Vec::new(),
                limit: None,
                offset: None,
            };
            let qr = eval_view_select(tx, schema, q)?;
            let val = qr
                .rows
                .into_iter()
                .next()
                .and_then(|mut r| r.drain(..).next())
                .unwrap_or(Value::Null);
            *expr = Expr::Literal(match val {
                Value::Null => Literal::Null,
                Value::Integer(i) => Literal::Integer(i),
                Value::Real(r) => Literal::Real(r),
                Value::Text(s) => Literal::Text(s),
                Value::Blob(b) => Literal::Blob(b),
            });
        }
    }
    Ok(Statement::Insert {
        with,
        conflict_action,
        table,
        alias,
        columns,
        source: InsertSource::Values(rows),
        on_conflict,
        returning,
    })
}

fn eval_view_select<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    schema: &SchemaState,
    query: QueryExpr,
) -> Result<QueryResult, EngineError> {
    let logical = PlanBuilder::build(Statement::Select(Box::new(query)), &schema.catalog)?;
    let physical = PhysicalPlanner::plan_with_stats(logical, &schema.stats);
    let PhysicalPlan::Query(op) = physical else {
        return Err(EngineError::Execution(
            "expected query plan when evaluating view".to_owned(),
        ));
    };
    let mut stats = ExecutionStats::default();
    let mut tx_ref: &WriteTransaction<'_, S, J> = tx;
    super::query::eval_physical_query(&op, &mut tx_ref, &[], &mut stats)
}

#[allow(clippy::too_many_lines)]
pub(super) fn try_execute_view_dml<S: LockableStore + WritablePageStore, J: JournalStore>(
    active: &mut Option<ActiveDeferredTx<'_, S, J>>,
    schema: &mut SchemaState,
    foreign_keys_enabled: bool,
    stmt: &Statement,
    counters: &mut (i64, usize),
) -> Option<Result<ExecutionResult, EngineError>> {
    use crate::execution::executor::view_trigger::{
        cannot_modify_view_error, select_instead_of_triggers,
    };
    use crate::sql::TriggerEvent;

    let (table_name, event, updated_cols) = match stmt {
        Statement::Insert { table, .. } => (table.as_str(), TriggerEvent::Insert, None),
        Statement::Delete { table, .. } => (table.as_str(), TriggerEvent::Delete, None),
        Statement::Update {
            table, assignments, ..
        } => {
            let cols: Vec<String> = assignments.iter().map(|(c, _)| c.clone()).collect();
            (
                table.as_str(),
                TriggerEvent::Update {
                    columns: Vec::new(),
                },
                Some(cols),
            )
        }
        _ => return None,
    };
    if schema.catalog.get_table(table_name).is_some() {
        return None;
    }
    let view = schema.catalog.get_view(table_name)?.clone();
    let matching = select_instead_of_triggers(
        schema.catalog.triggers(),
        &view.name,
        &event,
        updated_cols.as_deref(),
    );
    if matching.is_empty() {
        return Some(Err(cannot_modify_view_error(&view.name)));
    }
    let tx = match upgrade_deferred_to_write(active, schema) {
        Ok(t) => t,
        Err(e) => return Some(Err(e)),
    };
    try_execute_view_dml_on_tx(tx, schema, foreign_keys_enabled, stmt, counters)
}

#[allow(clippy::too_many_lines)]
pub(super) fn try_execute_view_dml_on_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    schema: &SchemaState,
    foreign_keys_enabled: bool,
    stmt: &Statement,
    counters: &mut (i64, usize),
) -> Option<Result<ExecutionResult, EngineError>> {
    use crate::execution::executor::view_trigger::{
        build_view_insert_new_row, build_view_update_new_row, cannot_modify_view_error,
        select_instead_of_triggers,
    };
    use crate::sql::{SelectItem, SelectStatement, TableRef, TriggerEvent};

    let (table_name, event, updated_cols) = match stmt {
        Statement::Insert { table, .. } => (table.as_str(), TriggerEvent::Insert, None),
        Statement::Delete { table, .. } => (table.as_str(), TriggerEvent::Delete, None),
        Statement::Update {
            table, assignments, ..
        } => {
            let cols: Vec<String> = assignments.iter().map(|(c, _)| c.clone()).collect();
            (
                table.as_str(),
                TriggerEvent::Update {
                    columns: Vec::new(),
                },
                Some(cols),
            )
        }
        _ => return None,
    };
    if schema.catalog.get_table(table_name).is_some() {
        return None;
    }
    let view = schema.catalog.get_view(table_name)?.clone();
    let matching = select_instead_of_triggers(
        schema.catalog.triggers(),
        &view.name,
        &event,
        updated_cols.as_deref(),
    );
    if matching.is_empty() {
        return Some(Err(cannot_modify_view_error(&view.name)));
    }

    let res = (|| -> Result<ExecutionResult, EngineError> {
        // Probe view output column names using `SELECT * FROM <view> LIMIT 0`.
        let probe_query = QueryExpr {
            with: None,
            body: crate::sql::QueryBody::Select(Box::new(SelectStatement {
                distinct: false,
                columns: vec![SelectItem::Wildcard { table: None }],
                from: Some(TableRef::Table {
                    name: view.name.clone(),
                    alias: None,
                }),
                joins: Vec::new(),
                filter: None,
                group_by: Vec::new(),
                having: None,
                windows: Vec::new(),
                order_by: Vec::new(),
                limit: Some(Expr::Literal(Literal::Integer(0))),
                offset: None,
            })),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        };
        let view_cols = eval_view_select(tx, schema, probe_query)?.columns;

        let (Statement::Insert {
            returning: items, ..
        }
        | Statement::Update {
            returning: items, ..
        }
        | Statement::Delete {
            returning: items, ..
        }) = stmt
        else {
            unreachable!()
        };
        let target = super::trigger::view_schema(&view.name, &view_cols);
        let projection = crate::planner::plan::resolve_returning_items(
            &target,
            None,
            items.clone(),
            &schema.catalog,
        )?;
        let mut returned = Vec::new();
        let mut affected = 0_usize;
        let owns_stmt_undo = !tx.is_statement_undo_active();
        if owns_stmt_undo {
            tx.begin_statement_undo()?;
        }
        let body_res = (|| -> Result<(), EngineError> {
            match stmt {
                Statement::Insert {
                    columns, source, ..
                } => {
                    let new_rows: Vec<Vec<Value>> = match source {
                        InsertSource::Values(rows) => {
                            let mut out = Vec::with_capacity(rows.len());
                            for exprs in rows {
                                let mut vals = Vec::with_capacity(exprs.len());
                                for expr in exprs {
                                    let q = QueryExpr {
                                        with: None,
                                        body: crate::sql::QueryBody::Select(Box::new(
                                            SelectStatement {
                                                distinct: false,
                                                columns: vec![SelectItem::Expr {
                                                    expr: expr.clone(),
                                                    alias: None,
                                                }],
                                                from: None,
                                                joins: Vec::new(),
                                                filter: None,
                                                group_by: Vec::new(),
                                                having: None,
                                                windows: Vec::new(),
                                                order_by: Vec::new(),
                                                limit: None,
                                                offset: None,
                                            },
                                        )),
                                        order_by: Vec::new(),
                                        limit: None,
                                        offset: None,
                                    };
                                    let qr = eval_view_select(tx, schema, q)?;
                                    let v = qr
                                        .rows
                                        .into_iter()
                                        .next()
                                        .and_then(|mut r| r.drain(..).next())
                                        .unwrap_or(Value::Null);
                                    vals.push(v);
                                }
                                out.push(build_view_insert_new_row(
                                    &view_cols,
                                    columns.as_deref(),
                                    &vals,
                                )?);
                            }
                            out
                        }
                        InsertSource::Select(query) => {
                            let qr = eval_view_select(tx, schema, (**query).clone())?;
                            let mut out = Vec::with_capacity(qr.rows.len());
                            for row in qr.rows {
                                out.push(build_view_insert_new_row(
                                    &view_cols,
                                    columns.as_deref(),
                                    &row,
                                )?);
                            }
                            out
                        }
                        InsertSource::DefaultValues => {
                            vec![vec![Value::Null; view_cols.len()]]
                        }
                    };
                    for new_row in new_rows {
                        let outcome = super::trigger::fire_instead_of_triggers(
                            tx,
                            &schema.catalog,
                            foreign_keys_enabled,
                            &view.name,
                            &view_cols,
                            &TriggerEvent::Insert,
                            None,
                            None,
                            Some(&new_row),
                        )?;
                        if outcome != super::trigger::TriggerOutcome::IgnoreRow {
                            if !projection.is_empty() {
                                returned.push(super::dml::eval_returning_row(
                                    &projection,
                                    &target,
                                    None,
                                    -1,
                                    &new_row,
                                    &[],
                                )?);
                            }
                            affected += 1;
                        }
                    }
                }
                Statement::Delete { filter, .. } => {
                    let q = QueryExpr {
                        with: None,
                        body: crate::sql::QueryBody::Select(Box::new(SelectStatement {
                            distinct: false,
                            columns: vec![SelectItem::Wildcard { table: None }],
                            from: Some(TableRef::Table {
                                name: view.name.clone(),
                                alias: None,
                            }),
                            joins: Vec::new(),
                            filter: filter.clone(),
                            group_by: Vec::new(),
                            having: None,
                            windows: Vec::new(),
                            order_by: Vec::new(),
                            limit: None,
                            offset: None,
                        })),
                        order_by: Vec::new(),
                        limit: None,
                        offset: None,
                    };
                    let old_rows = eval_view_select(tx, schema, q)?.rows;
                    for old_row in old_rows {
                        let outcome = super::trigger::fire_instead_of_triggers(
                            tx,
                            &schema.catalog,
                            foreign_keys_enabled,
                            &view.name,
                            &view_cols,
                            &TriggerEvent::Delete,
                            None,
                            Some(&old_row),
                            None,
                        )?;
                        if outcome != super::trigger::TriggerOutcome::IgnoreRow {
                            if !projection.is_empty() {
                                returned.push(super::dml::eval_returning_row(
                                    &projection,
                                    &target,
                                    None,
                                    -1,
                                    &old_row,
                                    &[],
                                )?);
                            }
                            affected += 1;
                        }
                    }
                }
                Statement::Update {
                    with,
                    alias,
                    assignments,
                    from,
                    joins,
                    filter,
                    ..
                } => {
                    let target_qual = alias.as_deref().unwrap_or(&view.name);
                    let mut proj_cols: Vec<SelectItem> = view_cols
                        .iter()
                        .map(|c| SelectItem::Expr {
                            expr: Expr::Column {
                                table: Some(target_qual.to_owned()),
                                name: c.clone(),
                            },
                            alias: None,
                        })
                        .collect();
                    for (_, expr) in assignments {
                        proj_cols.push(SelectItem::Expr {
                            expr: expr.clone(),
                            alias: None,
                        });
                    }
                    let mut all_joins = joins.clone();
                    if let Some(from_ref) = from.clone() {
                        let mut j = vec![crate::sql::ast::JoinClause {
                            columns: None,
                            cross: false,
                            join_type: JoinType::Inner,
                            table: from_ref,
                            on: None,
                        }];
                        j.append(&mut all_joins);
                        all_joins = j;
                    }
                    let q = QueryExpr {
                        with: with.clone(),
                        body: crate::sql::QueryBody::Select(Box::new(SelectStatement {
                            distinct: false,
                            columns: proj_cols,
                            from: Some(TableRef::Table {
                                name: view.name.clone(),
                                alias: alias.clone(),
                            }),
                            joins: all_joins,
                            filter: filter.clone(),
                            group_by: Vec::new(),
                            having: None,
                            windows: Vec::new(),
                            order_by: Vec::new(),
                            limit: None,
                            offset: None,
                        })),
                        order_by: Vec::new(),
                        limit: None,
                        offset: None,
                    };
                    let matched = eval_view_select(tx, schema, q)?.rows;
                    let col_count = view_cols.len();
                    for mut combined in matched {
                        let assigned_vals = combined.split_off(col_count);
                        let pairs: Vec<(String, Value)> = assignments
                            .iter()
                            .zip(assigned_vals)
                            .map(|((name, _), val)| (name.clone(), val))
                            .collect();
                        let new_row = build_view_update_new_row(&combined, &view_cols, &pairs);
                        let outcome = super::trigger::fire_instead_of_triggers(
                            tx,
                            &schema.catalog,
                            foreign_keys_enabled,
                            &view.name,
                            &view_cols,
                            &TriggerEvent::Update {
                                columns: Vec::new(),
                            },
                            updated_cols.as_deref(),
                            Some(&combined),
                            Some(&new_row),
                        )?;
                        if outcome != super::trigger::TriggerOutcome::IgnoreRow {
                            if !projection.is_empty() {
                                returned.push(super::dml::eval_returning_row(
                                    &projection,
                                    &target,
                                    None,
                                    -1,
                                    &new_row,
                                    &[],
                                )?);
                            }
                            affected += 1;
                        }
                    }
                }
                _ => {}
            }
            Ok(())
        })();

        match body_res {
            Ok(()) => {
                if owns_stmt_undo {
                    tx.commit_statement_undo();
                }
                counters.1 = affected;
                if projection.is_empty() {
                    Ok(ExecutionResult::RowsAffected(affected))
                } else {
                    Ok(ExecutionResult::Query(QueryResult {
                        columns: projection.into_iter().map(|p| p.name).collect(),
                        rows: returned,
                    }))
                }
            }
            Err(err) => {
                if owns_stmt_undo {
                    if let Some(crate::sql::RaiseAction::Fail(_)) =
                        super::trigger::take_pending_raise()
                    {
                        tx.commit_statement_undo();
                    } else {
                        tx.rollback_statement_undo();
                    }
                }
                Err(err)
            }
        }
    })();

    Some(res)
}

fn check_rows(result: &ExecutionResult) -> Result<(), EngineError> {
    if let ExecutionResult::Query(q) = result {
        for row in &q.rows {
            crate::runtime::row(row)?;
        }
    }
    Ok(())
}
fn check_output(result: ExecutionResult) -> Result<ExecutionResult, EngineError> {
    check_rows(&result)?;
    Ok(result)
}
