use super::{
    ActiveDeferredTx, BtreeMutation, Catalog, ConflictAction, DatabaseStats, EngineError,
    ExecutionResult, ExecutionStats, InsertPlanCache, InsertSource, JournalStore, LockableStore,
    Params, PhysicalPlan, PhysicalPlanner, PlanBuilder, PreparedStatement, QueryResult, Row, Rows,
    RowsReader, SchemaState, Statement, TxControlOp, Value, WritablePageStore, WriteTransaction,
    collect_exactly_one_row, collect_optional_row, ensure_compiled_parts, ensure_compiled_plan,
    execute_in_tx_ref, execute_read_pragma, explain_physical_plan, is_mutating_pragma,
    is_returning_dml_stmt, open_rows_from_plan, parse_statement_for_prepare, parse_statements,
    run_query_with_metrics, try_execute_cached_insert, validate_pragma_schema,
    validate_preparable_statement, validate_query_statement, with_session_counters,
};
use crate::execution::pragma::{
    database_list_query_result, parse_query_only_arg, query_only_query_result,
};

fn is_or_rollback_constraint_err(plan: &PhysicalPlan, err: &EngineError) -> bool {
    let is_or_rollback = matches!(
        plan,
        PhysicalPlan::TableInsert(ins) if ins.conflict_action == ConflictAction::Rollback
    ) || matches!(
        plan,
        PhysicalPlan::TableUpdate { plan: upd, .. }
            if upd.conflict_action == ConflictAction::Rollback
    );
    is_or_rollback
        && matches!(
            err,
            EngineError::Constraint { .. }
                | EngineError::Schema(crate::schema::SchemaError::NotNullViolation { .. })
        )
}

#[derive(Debug, Clone)]
pub(super) struct ActiveSavepoint {
    pub(super) name: String,
    pub(super) pager_idx: usize,
    pub(super) catalog: Catalog,
    pub(super) stats: DatabaseStats,
}

pub(super) fn push_savepoint_on_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    schema: &SchemaState,
    savepoints: &mut Vec<ActiveSavepoint>,
    name: &str,
) {
    let pager_idx = tx.begin_savepoint_undo();
    savepoints.push(ActiveSavepoint {
        name: name.to_owned(),
        pager_idx,
        catalog: schema.catalog.clone(),
        stats: schema.stats.clone(),
    });
}

pub(super) fn release_savepoint_on_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    savepoints: &mut Vec<ActiveSavepoint>,
    name: &str,
) -> Result<(), EngineError> {
    let Some(pos) = savepoints
        .iter()
        .rposition(|sp| sp.name.eq_ignore_ascii_case(name))
    else {
        return Err(EngineError::Execution(format!("no such savepoint: {name}")));
    };
    let pager_idx = savepoints[pos].pager_idx;
    savepoints.truncate(pos);
    tx.release_savepoint_undo(pager_idx);
    Ok(())
}

pub(super) fn rollback_to_savepoint_on_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    schema: &mut SchemaState,
    insert_cache: &mut InsertPlanCache,
    savepoints: &mut Vec<ActiveSavepoint>,
    name: &str,
) -> Result<(), EngineError> {
    let Some(pos) = savepoints
        .iter()
        .rposition(|sp| sp.name.eq_ignore_ascii_case(name))
    else {
        return Err(EngineError::Execution(format!("no such savepoint: {name}")));
    };
    let pager_idx = savepoints[pos].pager_idx;
    schema.catalog = savepoints[pos].catalog.clone();
    schema.stats = savepoints[pos].stats.clone();
    // Keep catalog_generation strictly monotonic so cached PreparedStatements can never
    // ABA-collide after ROLLBACK TO SAVEPOINT followed by subsequent DDL.
    schema.bump_generation();
    insert_cache.clear();
    savepoints.truncate(pos + 1);
    tx.rollback_to_savepoint_undo(pager_idx);
    Ok(())
}

impl<'tx, S: LockableStore + WritablePageStore, J: JournalStore> ActiveDeferredTx<'tx, S, J> {
    pub(super) fn start(
        manager: &'tx mut super::TransactionManager<S, J>,
        schema: &mut SchemaState,
        mode: crate::TransactionMode,
    ) -> Result<Self, EngineError> {
        if mode == crate::TransactionMode::Deferred {
            return Ok(Self::Pending(manager));
        }
        let tx = manager.begin_write(mode == crate::TransactionMode::Exclusive)?;
        schema.refresh_in_tx(&tx)?;
        Ok(Self::Write(tx))
    }

    pub(super) fn access(
        active: &mut Option<Self>,
        schema: &mut SchemaState,
        stmt: &Statement,
    ) -> Result<(), EngineError> {
        if !matches!(active, Some(Self::Pending(_)))
            || matches!(
                stmt,
                Statement::Begin(_) | Statement::Commit | Statement::Rollback
            )
        {
            return Ok(());
        }
        let Some(Self::Pending(manager)) = active.take() else {
            unreachable!()
        };
        *active = Some(
            if matches!(
                stmt,
                Statement::Select(_) | Statement::ExplainQueryPlan(_) | Statement::Pragma { .. }
            ) {
                let tx = manager.begin_read()?;
                schema.refresh_from_pager(tx.pager(), tx.current_schema_cookie())?;
                Self::Read(tx)
            } else {
                Self::start(manager, schema, crate::TransactionMode::Immediate)?
            },
        );
        Ok(())
    }

    pub(super) fn commit(self) -> Result<(), EngineError> {
        match self {
            Self::Pending(_) => Ok(()),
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
            Self::Pending(m) => {
                m.hooks.rolled_back();
                Ok(())
            }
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
        ActiveDeferredTx::Pending(manager) => {
            *active = Some(ActiveDeferredTx::start(
                manager,
                schema,
                crate::TransactionMode::Immediate,
            )?);
        }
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

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_in_deferred_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
    active: &mut Option<ActiveDeferredTx<'_, S, J>>,
    schema: &mut SchemaState,
    exec_stats: &mut ExecutionStats,
    session_counters: &mut (i64, usize),
    plan: &PhysicalPlan,
    insert_ops: &mut Vec<BtreeMutation>,
    params: &[Value],
    foreign_keys_enabled: bool,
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
                foreign_keys_enabled,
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
        foreign_keys_enabled,
    )
}

/// Interactive deferred transaction session holding a pinned read snapshot that lazily
/// upgrades on the first write statement (`BusySnapshot` if stale in WAL mode).
pub struct DeferredSession<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    pub(super) runtime: crate::runtime::Runtime,
    pub(super) tx: Option<ActiveDeferredTx<'tx, S, J>>,
    pub(in crate::execution::executor) schema: &'tx mut SchemaState,
    pub(super) last_execution_stats: &'tx mut ExecutionStats,
    pub(super) session_counters: &'tx mut (i64, usize),
    pub(super) insert_cache: InsertPlanCache,
    pub(super) insert_ops: Vec<BtreeMutation>,
    pub(super) savepoints: Vec<ActiveSavepoint>,
    pub(super) foreign_keys_enabled: bool,
    pub(super) query_only: bool,
    pub(super) db_path: Option<std::path::PathBuf>,
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> DeferredSession<'_, S, J> {
    /// Returns `true` if this session is still open.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.tx.is_some()
    }

    /// Number of open SQL savepoints.
    #[must_use]
    pub const fn savepoint_depth(&self) -> usize {
        self.savepoints.len()
    }
    /// Optimizer statistics visible to the session.
    #[must_use]
    pub fn stats(&self) -> &DatabaseStats {
        &self.schema.stats
    }
    /// Metrics for the last execution.
    #[must_use]
    pub fn last_execution_stats(&self) -> &ExecutionStats {
        self.last_execution_stats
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
    /// [`EngineError::Transaction`] with [`crate::TransactionError::BusySnapshot`] when
    /// upgrading a stale WAL snapshot on write.
    #[allow(clippy::too_many_lines)]
    pub fn execute(&mut self, sql: &str) -> Result<Vec<ExecutionResult>, EngineError> {
        self.local_sql(sql, &[], &[])
    }

    pub(super) fn local_sql(
        &mut self,
        sql: &str,
        params: &[Value],
        inputs: &[super::attached::InputRows],
    ) -> Result<Vec<ExecutionResult>, EngineError> {
        let _scope = self.runtime.start(sql)?;
        if !self.is_active() {
            return Err(EngineError::Execution(
                "transaction already closed".to_owned(),
            ));
        }
        let statements = if params.is_empty() {
            parse_statements(sql)?
        } else {
            vec![crate::sql::parse_statement_for_prepare(sql)?.statement]
        };
        self.local_statements(statements, params, inputs)
    }
    #[allow(clippy::too_many_lines)]
    pub(super) fn local_statements(
        &mut self,
        statements: Vec<Statement>,
        params: &[Value],
        inputs: &[super::attached::InputRows],
    ) -> Result<Vec<ExecutionResult>, EngineError> {
        let mut results = Vec::with_capacity(statements.len());
        for stmt in statements {
            if !self.is_active() {
                return Err(EngineError::Execution(
                    "transaction already closed".to_owned(),
                ));
            }
            if let Statement::Pragma {
                ref schema,
                ref name,
                ref arg,
            } = stmt
            {
                if name.eq_ignore_ascii_case("query_only") {
                    validate_pragma_schema(schema.as_deref())?;
                    if let Some(arg) = arg {
                        self.query_only = parse_query_only_arg(arg)?;
                        results.push(ExecutionResult::Ok);
                    } else {
                        results.push(query_only_query_result(self.query_only));
                    }
                    continue;
                }
                if name.eq_ignore_ascii_case("database_list") {
                    validate_pragma_schema(schema.as_deref())?;
                    if arg.is_some() {
                        return Err(EngineError::Execution(
                            "PRAGMA database_list takes no arguments".to_owned(),
                        ));
                    }
                    results.push(database_list_query_result(self.db_path.as_deref()));
                    continue;
                }
            }
            if self.query_only
                && matches!(
                    stmt,
                    Statement::Insert { .. }
                        | Statement::Update { .. }
                        | Statement::Delete { .. }
                        | Statement::CreateTableAs { .. }
                        | Statement::CreateTable { .. }
                        | Statement::CreateIndex { .. }
                        | Statement::CreateView { .. }
                        | Statement::CreateTrigger { .. }
                        | Statement::DropTable { .. }
                        | Statement::DropIndex { .. }
                        | Statement::DropView { .. }
                        | Statement::DropTrigger { .. }
                        | Statement::AlterTable { .. }
                        | Statement::Reindex { .. }
                        | Statement::Analyze { .. }
                        | Statement::Vacuum { .. }
                )
            {
                return Err(EngineError::Execution(
                    "attempt to write a readonly database".to_owned(),
                ));
            }
            ActiveDeferredTx::access(&mut self.tx, self.schema, &stmt)?;
            if params.is_empty()
                && let Statement::Insert {
                    with: None,
                    conflict_action: ConflictAction::Abort,
                    table,
                    alias: None,
                    columns,
                    source: InsertSource::Values(values),
                    on_conflict,
                    returning,
                } = &stmt
                && !self.foreign_keys_enabled
                && !self.schema.catalog.has_triggers_on_table(table)
                && on_conflict.is_empty()
                && returning.is_empty()
            {
                let tx = upgrade_deferred_to_write(&mut self.tx, self.schema)?;
                let mut last_rowid_out = None;
                match try_execute_cached_insert(
                    tx,
                    &self.schema.catalog,
                    &mut self.insert_cache,
                    &mut self.insert_ops,
                    table,
                    columns.as_deref(),
                    values,
                    &mut last_rowid_out,
                ) {
                    Ok((inserted, last_rid)) => {
                        self.session_counters.1 = inserted;
                        if let Some(rid) = last_rid {
                            self.session_counters.0 = rid;
                        }
                        results.push(ExecutionResult::RowsAffected(inserted));
                    }
                    Err(err) => {
                        if !matches!(err, EngineError::Plan(_) | EngineError::Sql(_)) {
                            self.session_counters.1 = 0;
                        }
                        if let Some(rid) = last_rowid_out {
                            self.session_counters.0 = rid;
                        }
                        return Err(err);
                    }
                }
                continue;
            }

            let stmt = super::execute::rewrite_dml_with_ctes(stmt)?;
            let stmt = if matches!(
                stmt,
                Statement::Insert {
                    source: InsertSource::Values(_),
                    ..
                }
            ) {
                let tx = upgrade_deferred_to_write(&mut self.tx, self.schema)?;
                super::execute::eval_insert_values_subqueries(tx, self.schema, stmt)?
            } else {
                stmt
            };
            if let Some(view_res) = super::execute::try_execute_view_dml(
                &mut self.tx,
                self.schema,
                self.foreign_keys_enabled,
                &stmt,
                self.session_counters,
            ) {
                results.push(view_res?);
                continue;
            }

            let logical = if inputs.is_empty() {
                PlanBuilder::build(stmt, &self.schema.catalog)?
            } else {
                let mut catalog = self.schema.catalog.clone();
                catalog.inputs = inputs.to_vec();
                PlanBuilder::build(stmt, &catalog)?
            };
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
                    self.savepoints.clear();
                    self.insert_cache.clear();
                    self.insert_ops.clear();
                    active.commit()?;
                    ExecutionResult::Ok
                }
                PhysicalPlan::TransactionControl(TxControlOp::Rollback) => {
                    let active = self.tx.take().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    self.savepoints.clear();
                    self.schema.loaded_schema_cookie = None;
                    self.schema.bump_generation();
                    self.insert_cache.clear();
                    self.insert_ops.clear();
                    active.rollback()?;
                    ExecutionResult::Ok
                }
                PhysicalPlan::TransactionControl(TxControlOp::Savepoint(name)) => {
                    let tx = upgrade_deferred_to_write(&mut self.tx, self.schema)?;
                    push_savepoint_on_tx(tx, self.schema, &mut self.savepoints, &name);
                    ExecutionResult::Ok
                }
                PhysicalPlan::TransactionControl(TxControlOp::Release(name)) => {
                    let tx = upgrade_deferred_to_write(&mut self.tx, self.schema)?;
                    release_savepoint_on_tx(tx, &mut self.savepoints, &name)?;
                    ExecutionResult::Ok
                }
                PhysicalPlan::TransactionControl(TxControlOp::RollbackTo(name)) => {
                    let tx = upgrade_deferred_to_write(&mut self.tx, self.schema)?;
                    rollback_to_savepoint_on_tx(
                        tx,
                        self.schema,
                        &mut self.insert_cache,
                        &mut self.savepoints,
                        &name,
                    )?;
                    ExecutionResult::Ok
                }
                other => match execute_in_deferred_tx(
                    &mut self.tx,
                    self.schema,
                    self.last_execution_stats,
                    self.session_counters,
                    &other,
                    &mut self.insert_ops,
                    params,
                    self.foreign_keys_enabled,
                ) {
                    Ok(res) => res,
                    Err(err) => {
                        if is_or_rollback_constraint_err(&other, &err) {
                            if let Some(active) = self.tx.take() {
                                let _ = active.rollback();
                            }
                            self.savepoints.clear();
                            self.schema.loaded_schema_cookie = None;
                            self.schema.bump_generation();
                            self.insert_cache.clear();
                            self.insert_ops.clear();
                        }
                        return Err(err);
                    }
                },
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

/// Interactive session holding an explicit write transaction over a [`super::Database`].
pub struct TransactionSession<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    pub(super) db_id: u64,
    pub(super) tx: Option<WriteTransaction<'tx, S, J>>,
    pub(in crate::execution::executor) schema: &'tx mut SchemaState,
    pub(super) last_execution_stats: &'tx mut ExecutionStats,
    pub(super) session_counters: &'tx mut (i64, usize),
    pub(super) insert_cache: InsertPlanCache,
    pub(super) insert_ops: Vec<BtreeMutation>,
    pub(super) rolled_back: bool,
    pub(super) savepoints: Vec<ActiveSavepoint>,
    pub(super) foreign_keys_enabled: bool,
}

/// RAII nested savepoint handle returned by [`TransactionSession::savepoint`].
///
/// Dropping a [`Savepoint`] without calling [`Savepoint::commit`] automatically rolls back
/// all changes made inside the savepoint and releases it.
pub struct Savepoint<'tx, 'db, S: LockableStore + WritablePageStore, J: JournalStore> {
    session: &'tx mut TransactionSession<'db, S, J>,
    name: String,
    active: bool,
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Savepoint<'_, '_, S, J> {
    /// Releases this savepoint and all inner savepoints, merging their undo logs into the
    /// enclosing transaction or savepoint.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the underlying transaction is closed or the savepoint was
    /// already released.
    pub fn commit(mut self) -> Result<(), EngineError> {
        self.active = false;
        self.session.release_savepoint(&self.name)
    }

    /// Rolls back all mutations made inside this savepoint and releases it from the stack.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the underlying transaction is closed.
    pub fn rollback(mut self) -> Result<(), EngineError> {
        self.active = false;
        self.session.rollback_and_release_savepoint(&self.name)
    }
}

impl<'db, S: LockableStore + WritablePageStore, J: JournalStore> std::ops::Deref
    for Savepoint<'_, 'db, S, J>
{
    type Target = TransactionSession<'db, S, J>;

    fn deref(&self) -> &Self::Target {
        self.session
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> std::ops::DerefMut
    for Savepoint<'_, '_, S, J>
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.session
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Drop for Savepoint<'_, '_, S, J> {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            let _ = self.session.rollback_and_release_savepoint(&self.name);
        }
    }
}

impl<'db, S: LockableStore + WritablePageStore, J: JournalStore> TransactionSession<'db, S, J> {
    /// Opens a named nested [`Savepoint`] inside this write transaction.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the transaction has already been closed.
    pub fn savepoint(&mut self, name: &str) -> Result<Savepoint<'_, 'db, S, J>, EngineError> {
        let tx = self
            .tx
            .as_mut()
            .ok_or_else(|| EngineError::Execution("transaction already closed".to_owned()))?;
        push_savepoint_on_tx(tx, self.schema, &mut self.savepoints, name);
        Ok(Savepoint {
            session: self,
            name: name.to_owned(),
            active: true,
        })
    }

    fn release_savepoint(&mut self, name: &str) -> Result<(), EngineError> {
        let tx = self
            .tx
            .as_mut()
            .ok_or_else(|| EngineError::Execution("transaction already closed".to_owned()))?;
        release_savepoint_on_tx(tx, &mut self.savepoints, name)
    }

    fn rollback_and_release_savepoint(&mut self, name: &str) -> Result<(), EngineError> {
        let tx = self
            .tx
            .as_mut()
            .ok_or_else(|| EngineError::Execution("transaction already closed".to_owned()))?;
        rollback_to_savepoint_on_tx(
            tx,
            self.schema,
            &mut self.insert_cache,
            &mut self.savepoints,
            name,
        )?;
        release_savepoint_on_tx(tx, &mut self.savepoints, name)
    }

    /// Returns `true` if this write transaction is still open (not yet committed or rolled back).
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.tx.is_some()
    }

    /// Returns the number of active savepoints on this session's stack.
    #[must_use]
    pub const fn savepoint_depth(&self) -> usize {
        self.savepoints.len()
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
    /// Returns [`EngineError`] if the statement belongs to another [`super::Database`], the transaction
    /// is closed, or planning/execution fails.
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
        #[cfg(feature = "write-profile")]
        let stage_start = std::time::Instant::now();
        let compiled =
            ensure_compiled_parts(statement, cached, self.schema, Some(&mut self.insert_cache))?;
        let plan = &compiled.physical;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.dispatch_ns += stage_start.elapsed().as_nanos();
        });
        match plan {
            PhysicalPlan::TransactionControl(TxControlOp::Begin) => {
                return Err(EngineError::Execution(
                    "cannot start a transaction within an active transaction".to_owned(),
                ));
            }
            PhysicalPlan::TransactionControl(TxControlOp::Commit) => {
                let tx = self.tx.take().ok_or_else(|| {
                    EngineError::Execution("transaction already closed".to_owned())
                })?;
                self.savepoints.clear();
                self.insert_cache.clear();
                self.insert_ops.clear();
                tx.commit()?;
                return Ok(ExecutionResult::Ok);
            }
            PhysicalPlan::TransactionControl(TxControlOp::Rollback) => {
                let tx = self.tx.take().ok_or_else(|| {
                    EngineError::Execution("transaction already closed".to_owned())
                })?;
                self.savepoints.clear();
                self.rolled_back = true;
                self.schema.loaded_schema_cookie = None;
                self.schema.bump_generation();
                self.insert_cache.clear();
                self.insert_ops.clear();
                tx.rollback()?;
                return Ok(ExecutionResult::Ok);
            }
            PhysicalPlan::TransactionControl(TxControlOp::Savepoint(name)) => {
                let name = name.clone();
                let tx = self.tx.as_mut().ok_or_else(|| {
                    EngineError::Execution("transaction already closed".to_owned())
                })?;
                push_savepoint_on_tx(tx, self.schema, &mut self.savepoints, &name);
                return Ok(ExecutionResult::Ok);
            }
            PhysicalPlan::TransactionControl(TxControlOp::Release(name)) => {
                let name = name.clone();
                let tx = self.tx.as_mut().ok_or_else(|| {
                    EngineError::Execution("transaction already closed".to_owned())
                })?;
                release_savepoint_on_tx(tx, &mut self.savepoints, &name)?;
                return Ok(ExecutionResult::Ok);
            }
            PhysicalPlan::TransactionControl(TxControlOp::RollbackTo(name)) => {
                let name = name.clone();
                let tx = self.tx.as_mut().ok_or_else(|| {
                    EngineError::Execution("transaction already closed".to_owned())
                })?;
                rollback_to_savepoint_on_tx(
                    tx,
                    self.schema,
                    &mut self.insert_cache,
                    &mut self.savepoints,
                    &name,
                )?;
                return Ok(ExecutionResult::Ok);
            }
            _ => {}
        }
        #[cfg(feature = "write-profile")]
        let exec_started = std::time::Instant::now();
        let res = if let Some(point) = compiled.point.as_mut() {
            point
                .execute(&mut &*tx, params, self.last_execution_stats)
                .map(ExecutionResult::Query)
        } else if let Some(result) = compiled
            .write
            .as_mut()
            .and_then(|w| w.execute(tx, plan, params, self.session_counters))
        {
            result
        } else if let Some(result) = compiled
            .insert
            .as_mut()
            .and_then(|i| i.execute(tx, params, self.session_counters))
        {
            result
        } else {
            execute_in_tx_ref(
                tx,
                self.schema,
                self.last_execution_stats,
                self.session_counters,
                plan,
                &mut self.insert_ops,
                params,
                self.foreign_keys_enabled,
            )
        };
        #[cfg(feature = "write-profile")]
        {
            let exec_ns = exec_started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.exec_stmt_ns += exec_ns;
                p.exec_stmt_calls += 1;
            });
        }
        if let Err(ref err) = res
            && is_or_rollback_constraint_err(plan, err)
        {
            if let Some(tx) = self.tx.take() {
                let _ = tx.rollback();
            }
            self.savepoints.clear();
            self.rolled_back = true;
            self.insert_cache.clear();
            self.insert_ops.clear();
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
        ) || is_returning_dml_stmt(&stmt.statement);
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
                with: None,
                conflict_action: ConflictAction::Abort,
                table,
                alias: None,
                columns,
                source: InsertSource::Values(values),
                on_conflict,
                returning,
            } = &stmt
                && !self.foreign_keys_enabled
                && !self.schema.catalog.has_triggers_on_table(table)
                && on_conflict.is_empty()
                && returning.is_empty()
            {
                let tx = self.tx.as_mut().ok_or_else(|| {
                    EngineError::Execution("transaction already closed".to_owned())
                })?;
                let mut last_rowid_out = None;
                match try_execute_cached_insert(
                    tx,
                    &self.schema.catalog,
                    &mut self.insert_cache,
                    &mut self.insert_ops,
                    table,
                    columns.as_deref(),
                    values,
                    &mut last_rowid_out,
                ) {
                    Ok((inserted, last_rid)) => {
                        self.session_counters.1 = inserted;
                        if let Some(rid) = last_rid {
                            self.session_counters.0 = rid;
                        }
                        results.push(ExecutionResult::RowsAffected(inserted));
                    }
                    Err(err) => {
                        if !matches!(err, EngineError::Plan(_) | EngineError::Sql(_)) {
                            self.session_counters.1 = 0;
                        }
                        if let Some(rid) = last_rowid_out {
                            self.session_counters.0 = rid;
                        }
                        return Err(err);
                    }
                }
                continue;
            }

            let stmt = super::execute::rewrite_dml_with_ctes(stmt)?;
            let stmt = {
                let tx = self.tx.as_mut().ok_or_else(|| {
                    EngineError::Execution("transaction already closed".to_owned())
                })?;
                super::execute::eval_insert_values_subqueries(tx, self.schema, stmt)?
            };
            if let Some(tx) = self.tx.as_mut()
                && let Some(view_res) = super::execute::try_execute_view_dml_on_tx(
                    tx,
                    self.schema,
                    self.foreign_keys_enabled,
                    &stmt,
                    self.session_counters,
                )
            {
                results.push(view_res?);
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
                    self.savepoints.clear();
                    self.insert_cache.clear();
                    self.insert_ops.clear();
                    tx.commit()?;
                    ExecutionResult::Ok
                }
                PhysicalPlan::TransactionControl(TxControlOp::Rollback) => {
                    let tx = self.tx.take().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    self.savepoints.clear();
                    self.rolled_back = true;
                    self.schema.loaded_schema_cookie = None;
                    self.schema.bump_generation();
                    self.insert_cache.clear();
                    self.insert_ops.clear();
                    tx.rollback()?;
                    ExecutionResult::Ok
                }
                PhysicalPlan::TransactionControl(TxControlOp::Savepoint(name)) => {
                    let tx = self.tx.as_mut().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    push_savepoint_on_tx(tx, self.schema, &mut self.savepoints, &name);
                    ExecutionResult::Ok
                }
                PhysicalPlan::TransactionControl(TxControlOp::Release(name)) => {
                    let tx = self.tx.as_mut().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    release_savepoint_on_tx(tx, &mut self.savepoints, &name)?;
                    ExecutionResult::Ok
                }
                PhysicalPlan::TransactionControl(TxControlOp::RollbackTo(name)) => {
                    let tx = self.tx.as_mut().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    rollback_to_savepoint_on_tx(
                        tx,
                        self.schema,
                        &mut self.insert_cache,
                        &mut self.savepoints,
                        &name,
                    )?;
                    ExecutionResult::Ok
                }
                other => {
                    let tx = self.tx.as_mut().ok_or_else(|| {
                        EngineError::Execution("transaction already closed".to_owned())
                    })?;
                    match execute_in_tx_ref(
                        tx,
                        self.schema,
                        self.last_execution_stats,
                        self.session_counters,
                        &other,
                        &mut self.insert_ops,
                        &[],
                        self.foreign_keys_enabled,
                    ) {
                        Ok(res) => res,
                        Err(err) => {
                            if is_or_rollback_constraint_err(&other, &err) {
                                if let Some(tx) = self.tx.take() {
                                    let _ = tx.rollback();
                                }
                                self.savepoints.clear();
                                self.rolled_back = true;
                                self.insert_cache.clear();
                                self.insert_ops.clear();
                            }
                            return Err(err);
                        }
                    }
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
        if is_returning_dml_stmt(&stmt.statement) {
            params.bind_to(stmt)?;
            return match self.execute_prepared(stmt)? {
                ExecutionResult::Query(qr) => Ok(Rows::from_query_result(
                    qr,
                    *self.session_counters,
                    Some(self.last_execution_stats),
                )),
                _ => Err(EngineError::Execution(
                    "RETURNING statement did not produce query rows".to_owned(),
                )),
            };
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

impl PreparedStatement {
    /// Visits SELECT rows using the current bindings in an open transaction.
    /// Return [`std::ops::ControlFlow::Break`] to stop. Simple covering equality
    /// seeks lend index records directly, reusing projection and decode storage.
    /// Other SELECTs materialize a query result before visiting its rows.
    ///
    /// # Errors
    /// Returns planning, session, execution and callback errors unchanged.
    pub fn query_each_ref<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        session: &mut TransactionSession<'_, S, J>,
        mut callback: impl FnMut(super::RowRef<'_>) -> Result<std::ops::ControlFlow<()>, EngineError>,
    ) -> Result<(), EngineError> {
        if self.db_id != session.db_id || !matches!(self.statement, Statement::Select(_)) {
            return Err(EngineError::Execution(
                "query_each_ref requires a SELECT from this database".to_owned(),
            ));
        }
        let tx = session
            .tx
            .as_ref()
            .ok_or_else(|| EngineError::Execution("transaction already closed".to_owned()))?;
        let compiled = ensure_compiled_parts(
            &self.statement,
            &mut self.cached,
            session.schema,
            Some(&mut session.insert_cache),
        )?;
        if let Some(point) = compiled.point.as_mut() {
            return point.each(
                &mut &*tx,
                &self.params,
                session.last_execution_stats,
                callback,
            );
        }
        let result = session.query_prepared(self)?;
        for row in &result.rows {
            if callback(super::RowRef::owned(&result.columns, row))?.is_break() {
                break;
            }
        }
        Ok(())
    }
}
