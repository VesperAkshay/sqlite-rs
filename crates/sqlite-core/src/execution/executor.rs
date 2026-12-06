//! Top-level SQL execution engine integrating parser, catalog, planners, and transactions.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use sqlite_journal::{FileJournalStore, JournalStore, MemoryJournalStore};
use sqlite_pager::{BtreeMutation, BtreeScanMetrics, CacheStats, Pager, PagerStreamError};
use sqlite_storage::{
    DatabaseFile, LockableStore, MemoryPageStore, PageId, PageSize, PageStore, WritablePageStore,
};
use sqlite_types::{
    Affinity, IndexColumnSpec, IndexRangeBound, RecordScratch, ScanControl, TableLeafCell, Value,
    decode_record,
};

use crate::execution::aggregate::{
    StreamingAggregator, TopNCollector, compute_aggregate_needed_cols, deduplicate_rows,
    eval_aggregate, resolve_order_by_collations, sort_entries,
};
use crate::execution::expression::{
    AggregateBinding, CompiledFilter, LazyIndexRow, LazyTableRow, apply_optional_value_affinity,
    collect_expr_required_cols, comparison_side_affinities, eval_bound_expr_ref,
    eval_bound_expr_with_params, eval_expr_with_params, is_truthy, is_truthy_ref,
    max_record_cols_needed, resolve_bound_column_index,
};
use crate::execution::pragma::{
    busy_timeout_query_result, execute_read_pragma, execute_write_pragma, is_mutating_pragma,
    journal_mode_query_result, parse_busy_timeout_arg, parse_journal_mode_name,
    parse_synchronous_mode_arg, parse_wal_autocheckpoint_arg, parse_wal_checkpoint_mode_arg,
    validate_pragma_schema, wal_autocheckpoint_query_result, wal_checkpoint_query_result,
};
use crate::execution::prepared::{
    CompiledPreparedPlan, PlanSchemaStamp, PreparedStatement, validate_preparable_statement,
};
use crate::execution::scan::{materialize_row, materialize_row_owned};
use crate::execution::vacuum::build_vacuum_shadow_pages;
use crate::execution::{EngineError, ExecutionResult, ExecutionStats, QueryResult};
use crate::planner::{
    DeletePlan, DmlAccessPlan, HashJoinKey, InsertPlan, InsertPlanCache, PhysicalOperator,
    PhysicalPlan, PhysicalPlanner, PlanBuilder, ProjectedColumn, RangeBoundExpr,
    ResolvedInsertTarget, TxControlOp, UpdatePlan, explain_physical_plan, validate_insert_values,
};
use crate::schema::table::apply_value_affinity;
use crate::schema::{BoundColumn, Catalog, DatabaseStats, IndexSchema, SchemaError, TableSchema};
use crate::sql::{
    Expr, JoinType, OrderByItem, Statement, parse_statement_for_prepare, parse_statements,
};
use crate::transaction::{ReadTransaction, TransactionManager, WriteTransaction};

const DEFAULT_CACHE_CAPACITY: usize = 64;
static NEXT_DATABASE_ID: AtomicU64 = AtomicU64::new(1);

struct SchemaState {
    catalog: Catalog,
    stats: DatabaseStats,
    loaded_schema_cookie: Option<[u8; 4]>,
    catalog_generation: u64,
}

impl SchemaState {
    fn new(catalog: Catalog, stats: DatabaseStats, loaded_schema_cookie: Option<[u8; 4]>) -> Self {
        Self {
            catalog,
            stats,
            loaded_schema_cookie,
            catalog_generation: 1,
        }
    }

    const fn stamp(&self) -> PlanSchemaStamp {
        PlanSchemaStamp {
            schema_cookie: self.loaded_schema_cookie,
            catalog_version: self.catalog.version(),
            catalog_generation: self.catalog_generation,
        }
    }

    fn bump_generation(&mut self) {
        self.catalog_generation = self.catalog_generation.wrapping_add(1);
    }

    fn refresh_from_pager<S: PageStore>(
        &mut self,
        pager: &Pager<S>,
        validation_cookie: Option<[u8; 4]>,
    ) -> Result<(), EngineError> {
        if validation_cookie != self.loaded_schema_cookie || self.loaded_schema_cookie.is_none() {
            self.catalog = Catalog::load_from_pager(pager)?;
            self.stats = self.catalog.load_stats_from_pager(pager)?;
            self.loaded_schema_cookie = validation_cookie;
            self.bump_generation();
        }
        Ok(())
    }

    fn refresh_in_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &WriteTransaction<'_, S, J>,
    ) -> Result<(), EngineError> {
        let tx_cookie = tx.current_schema_cookie();
        if tx_cookie != self.loaded_schema_cookie || self.loaded_schema_cookie.is_none() {
            self.catalog = Catalog::load_in_tx(tx)?;
            self.stats = self.catalog.load_stats_in_tx(tx)?;
            self.loaded_schema_cookie = tx_cookie;
            self.bump_generation();
        }
        Ok(())
    }

    fn reload<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx_manager: &mut TransactionManager<S, J>,
    ) -> Result<(), EngineError> {
        self.catalog = Catalog::load(tx_manager)?;
        self.stats = self.catalog.load_stats(tx_manager)?;
        self.loaded_schema_cookie = tx_manager.pager().current_schema_cookie();
        self.bump_generation();
        Ok(())
    }
}

/// Embedded SQL database engine owning storage, journaling, transaction, and schema state.
pub struct Database<S: LockableStore, J> {
    db_id: u64,
    tx_manager: TransactionManager<S, J>,
    schema: SchemaState,
    last_execution_stats: ExecutionStats,
}

impl Database<DatabaseFile, FileJournalStore> {
    /// Creates a new empty SQLite database file on disk and opens it.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the file already exists or initialization fails.
    pub fn create<P: AsRef<Path>>(path: P, page_size: PageSize) -> Result<Self, EngineError> {
        let path_ref = path.as_ref();
        let store = DatabaseFile::create(path_ref, page_size)?;
        let journal = FileJournalStore::for_database(path_ref);
        Self::from_parts(store, journal, DEFAULT_CACHE_CAPACITY)
    }

    /// Opens an existing SQLite database file on disk, recovering any hot journal first.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the database cannot be opened or its schema cannot be loaded.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, EngineError> {
        let path_ref = path.as_ref();
        let store = DatabaseFile::open_read_write(path_ref)?;
        let journal = FileJournalStore::for_database(path_ref);
        Self::from_parts(store, journal, DEFAULT_CACHE_CAPACITY)
    }

    /// Opens an existing SQLite database file on disk in read-only mode without modifying it.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the database cannot be opened or a hot journal requires write recovery.
    pub fn open_read_only<P: AsRef<Path>>(path: P) -> Result<Self, EngineError> {
        let path_ref = path.as_ref();
        let store = DatabaseFile::open(path_ref)?;
        let journal = FileJournalStore::for_database(path_ref);
        Self::from_parts(store, journal, DEFAULT_CACHE_CAPACITY)
    }

    /// Opens an existing database file in read-write mode, or creates a new one if absent.
    ///
    /// # Errors
    /// Returns [`EngineError`] if opening or creating the database fails.
    pub fn open_or_create<P: AsRef<Path>>(
        path: P,
        page_size: PageSize,
    ) -> Result<Self, EngineError> {
        let path_ref = path.as_ref();
        if path_ref.exists() {
            Self::open(path_ref)
        } else {
            Self::create(path_ref, page_size)
        }
    }
}

impl Database<MemoryPageStore, MemoryJournalStore> {
    /// Creates an empty in-memory SQLite database.
    ///
    /// # Errors
    /// Returns [`EngineError`] if initialization fails.
    pub fn open_memory(page_size: PageSize) -> Result<Self, EngineError> {
        let store = MemoryPageStore::new_empty(page_size)?;
        let journal = MemoryJournalStore::new();
        Self::from_parts(store, journal, DEFAULT_CACHE_CAPACITY)
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    /// Constructs a [`Database`] from explicit storage, journal, and pager capacity.
    ///
    /// # Errors
    /// Returns [`EngineError`] if opening the transaction manager or loading `sqlite_schema` fails.
    pub fn from_parts(store: S, journal: J, cache_capacity: usize) -> Result<Self, EngineError> {
        let tx_manager = TransactionManager::open(store, journal, cache_capacity)?;
        Self::from_tx_manager(tx_manager)
    }

    /// Constructs a [`Database`] using an explicit [`WalStore`] implementation
    /// (e.g. a fault-injecting WAL wrapper in `sqlite-sim`).
    ///
    /// # Errors
    /// Returns [`EngineError`] if opening the transaction manager or loading `sqlite_schema` fails.
    pub fn open_with_wal(
        store: S,
        journal: J,
        wal: Box<dyn sqlite_journal::WalStore + Send>,
        cache_capacity: usize,
    ) -> Result<Self, EngineError> {
        let tx_manager = TransactionManager::open_with_wal(store, journal, wal, cache_capacity)?;
        Self::from_tx_manager(tx_manager)
    }

    fn from_tx_manager(mut tx_manager: TransactionManager<S, J>) -> Result<Self, EngineError> {
        let catalog = Catalog::load(&mut tx_manager)?;
        let stats = catalog.load_stats(&mut tx_manager)?;
        let loaded_schema_cookie = tx_manager.pager().current_schema_cookie();
        Ok(Self {
            db_id: NEXT_DATABASE_ID.fetch_add(1, Ordering::Relaxed),
            tx_manager,
            schema: SchemaState::new(catalog, stats, loaded_schema_cookie),
            last_execution_stats: ExecutionStats::default(),
        })
    }

    /// Returns `true` if the database was opened in writable mode (`false` for read-only).
    #[must_use]
    pub fn is_writable(&self) -> bool {
        self.tx_manager.is_writable()
    }

    /// Configures how long lock acquisition waits when another handle holds a conflicting lock.
    pub fn set_busy_timeout(&mut self, timeout: std::time::Duration) {
        self.tx_manager.set_busy_timeout(timeout);
    }

    /// Returns the currently loaded [`Catalog`].
    #[must_use]
    pub fn catalog(&self) -> &Catalog {
        &self.schema.catalog
    }

    /// Returns collected optimizer statistics loaded from `sqlite_stat1`.
    #[must_use]
    pub const fn stats(&self) -> &DatabaseStats {
        &self.schema.stats
    }

    /// Returns runtime execution metrics collected during the most recent `SELECT` query.
    #[must_use]
    pub const fn last_execution_stats(&self) -> &ExecutionStats {
        &self.last_execution_stats
    }

    /// Returns cumulative rollback-journal and storage page-write telemetry for this database handle.
    #[must_use]
    pub const fn io_stats(&self) -> crate::transaction::TransactionIoStats {
        self.tx_manager.io_stats()
    }

    /// Returns cumulative page-cache statistics for this database handle.
    #[must_use]
    pub fn cache_stats(&self) -> CacheStats {
        self.tx_manager.pager().stats()
    }

    /// Borrows the underlying [`Pager`] for read-only cache/snapshot inspection.
    #[must_use]
    pub const fn pager(&self) -> &Pager<S> {
        self.tx_manager.pager()
    }

    /// Compiles and binds a single SQL statement into a reusable [`PreparedStatement`].
    ///
    /// Transaction-control statements (`BEGIN`, `COMMIT`, `ROLLBACK`) and parameterized DDL
    /// are rejected.
    ///
    /// # Errors
    /// Returns [`EngineError`] if lexing/parsing fails, the input does not contain a single
    /// preparable statement, or schema/plan validation fails.
    pub fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, EngineError> {
        #[cfg(feature = "write-profile")]
        let prepare_started = std::time::Instant::now();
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
        let schema = &mut self.schema;
        let tx_manager = &mut self.tx_manager;
        tx_manager.with_shared_read_validated(|pager, validation| {
            schema.refresh_from_pager(pager, validation.schema_cookie)?;
            ensure_compiled_plan(&mut stmt, schema, None)?;
            Ok::<(), EngineError>(())
        })?;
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

    /// Executes a prepared statement (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `EXPLAIN QUERY PLAN`, or DDL)
    /// using its currently bound parameters.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the statement belongs to a different [`Database`], cache/schema
    /// validation fails, auto-reprepare fails after schema changes, or execution fails.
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
        let outcome = {
            let mut tx = self.tx_manager.begin()?;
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
                let res = execute_in_tx_ref(
                    &mut tx,
                    &mut self.schema,
                    &mut self.last_execution_stats,
                    plan,
                    &mut ops,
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
            })();
            match init_res {
                Ok(res) => match tx.commit() {
                    Ok(_) => Ok(res),
                    Err(err) => Err(err.into()),
                },
                Err(err) => {
                    let _ = tx.rollback();
                    Err(err)
                }
            }
        };
        if outcome.is_ok() {
            self.schema.loaded_schema_cookie = self.tx_manager.pager().current_schema_cookie();
        } else {
            let _ = self.schema.reload(&mut self.tx_manager);
        }
        outcome
    }

    fn execute_prepared_read(
        &mut self,
        stmt: &mut PreparedStatement,
    ) -> Result<ExecutionResult, EngineError> {
        let sync_mode = self.tx_manager.sync_mode();
        let schema = &mut self.schema;
        let tx_manager = &mut self.tx_manager;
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
                        let (query, exec_stats) = run_query_with_metrics(op, &mut &*pager, params)?;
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
                    self.execute_explicit_block(&mut iter, &mut results)?;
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
        let (outcome, exec_stats) =
            tx_manager.with_shared_read_validated(|pager, validation| {
                schema.refresh_from_pager(pager, validation.schema_cookie)?;
                let physical = PhysicalPlanner::plan_with_stats(
                    PlanBuilder::build(stmt, &schema.catalog)?,
                    &schema.stats,
                );
                match physical {
                    PhysicalPlan::Query(op) => {
                        let (query, exec_stats) = run_query_with_metrics(&op, &mut &*pager, &[])?;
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
        let outcome = {
            let mut tx = self.tx_manager.begin()?;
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
                execute_in_tx_ref(
                    &mut tx,
                    &mut self.schema,
                    &mut self.last_execution_stats,
                    &plan,
                    &mut ops,
                    &[],
                )
            })();
            match init_res {
                Ok(res) => match tx.commit() {
                    Ok(_) => Ok(res),
                    Err(err) => Err(err.into()),
                },
                Err(err) => {
                    let _ = tx.rollback();
                    Err(err)
                }
            }
        };
        if outcome.is_ok() {
            self.schema.loaded_schema_cookie = self.tx_manager.pager().current_schema_cookie();
        } else {
            let _ = self.schema.reload(&mut self.tx_manager);
        }
        outcome
    }

    #[allow(clippy::too_many_lines)]
    fn execute_explicit_block<I>(
        &mut self,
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

        let outcome = {
            let rtx = self.tx_manager.begin_read()?;
            let cookie = rtx.current_schema_cookie();
            self.schema.refresh_from_pager(rtx.pager(), cookie)?;
            let mut active = Some(ActiveDeferredTx::Read(rtx));
            let mut end = BlockEnd::Unterminated;
            let mut insert_cache = InsertPlanCache::new();
            let mut insert_ops = Vec::new();

            for inner_stmt in iter {
                if let Statement::Insert {
                    table,
                    columns,
                    values,
                } = inner_stmt
                {
                    let res = (|| -> Result<usize, EngineError> {
                        let tx = upgrade_deferred_to_write(&mut active, &mut self.schema)?;
                        try_execute_cached_insert(
                            tx,
                            &self.schema.catalog,
                            &mut insert_cache,
                            &mut insert_ops,
                            &table,
                            columns.as_deref(),
                            &values,
                        )
                    })();
                    match res {
                        Ok(inserted) => {
                            results.push(ExecutionResult::RowsAffected(inserted));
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
                    other => {
                        match execute_in_deferred_tx(
                            &mut active,
                            &mut self.schema,
                            &mut self.last_execution_stats,
                            &other,
                            &mut insert_ops,
                            &[],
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

    /// Starts an interactive deferred transaction pinning the current snapshot on first
    /// read (MVCC snapshot in WAL mode) and upgrading lazily on the first mutating SQL
    /// statement (`BusySnapshot` if a concurrent writer committed meanwhile).
    ///
    /// # Errors
    /// Returns [`EngineError`] if acquiring a `Shared` lock or refreshing schema fails.
    pub fn begin_deferred(&mut self) -> Result<DeferredSession<'_, S, J>, EngineError> {
        let rtx = self.tx_manager.begin_read()?;
        let cookie = rtx.current_schema_cookie();
        if let Err(err) = self.schema.refresh_from_pager(rtx.pager(), cookie) {
            let _ = rtx.rollback();
            return Err(err);
        }
        Ok(DeferredSession {
            tx: Some(ActiveDeferredTx::Read(rtx)),
            schema: &mut self.schema,
            last_execution_stats: &mut self.last_execution_stats,
            insert_cache: InsertPlanCache::new(),
            insert_ops: Vec::new(),
        })
    }

    /// Executes a single `SELECT` query and returns its [`QueryResult`].
    ///
    /// # Errors
    /// Returns [`EngineError`] if parsing, planning, or execution fails, or if `sql` does not
    /// execute exactly one `SELECT` statement.
    pub fn query(&mut self, sql: &str) -> Result<QueryResult, EngineError> {
        let mut outcomes = self.execute(sql)?;
        if outcomes.len() != 1 {
            return Err(EngineError::Execution(format!(
                "expected 1 statement in query(), got {}",
                outcomes.len()
            )));
        }
        match outcomes.remove(0) {
            ExecutionResult::Query(result) => Ok(result),
            _ => Err(EngineError::Execution(
                "query() requires a SELECT statement".to_owned(),
            )),
        }
    }

    /// Executes a single `SELECT` query and returns both its [`QueryResult`] and [`ExecutionStats`].
    ///
    /// # Errors
    /// Returns [`EngineError`] if parsing, planning, or execution fails, or if `sql` does not
    /// execute exactly one `SELECT` statement.
    pub fn query_with_stats(
        &mut self,
        sql: &str,
    ) -> Result<(QueryResult, ExecutionStats), EngineError> {
        let result = self.query(sql)?;
        Ok((result, self.last_execution_stats))
    }

    /// Runs a Rust closure inside an explicit write transaction across multiple `.execute()` calls.
    ///
    /// Commits automatically when `f` returns `Ok` unless the closure already ended the
    /// transaction via `COMMIT` or `ROLLBACK`. Rolls back automatically on `Err`.
    ///
    /// A failing SQL statement executed through [`TransactionSession::execute`] leaves prior
    /// statements within the session intact (matching SQLite's statement-level abort semantics)
    /// unless the closure itself returns `Err` or calls `ROLLBACK`.
    ///
    /// # Errors
    /// Propagates any error from starting, executing, committing, or rolling back the transaction.
    pub fn with_transaction<F, T>(&mut self, f: F) -> Result<T, EngineError>
    where
        F: FnOnce(&mut TransactionSession<'_, S, J>) -> Result<T, EngineError>,
    {
        let db_id = self.db_id;
        let (result, needs_reload) = {
            let tx = self.tx_manager.begin()?;
            self.schema.refresh_in_tx(&tx)?;
            let mut session = TransactionSession {
                db_id,
                tx: Some(tx),
                schema: &mut self.schema,
                last_execution_stats: &mut self.last_execution_stats,
                insert_cache: InsertPlanCache::new(),
                insert_ops: Vec::new(),
                rolled_back: false,
            };
            match f(&mut session) {
                Ok(val) => {
                    let mut reload = session.rolled_back;
                    let res = if let Some(active) = session.tx.take() {
                        match active.commit() {
                            Ok(_) => Ok(val),
                            Err(err) => {
                                reload = true;
                                Err(err.into())
                            }
                        }
                    } else {
                        Ok(val)
                    };
                    (res, reload)
                }
                Err(err) => {
                    if let Some(active) = session.tx.take() {
                        let _ = active.rollback();
                    }
                    (Err(err), true)
                }
            }
        };

        if needs_reload {
            let _ = self.schema.reload(&mut self.tx_manager);
        } else if result.is_ok() {
            self.schema.loaded_schema_cookie = self.tx_manager.pager().current_schema_cookie();
        }
        result
    }
}

enum ActiveDeferredTx<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    Read(ReadTransaction<'tx, S, J>),
    Write(WriteTransaction<'tx, S, J>),
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> ActiveDeferredTx<'_, S, J> {
    fn commit(self) -> Result<(), EngineError> {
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

    fn rollback(self) -> Result<(), EngineError> {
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

fn upgrade_deferred_to_write<'a, 'tx, S: LockableStore + WritablePageStore, J: JournalStore>(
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

fn execute_in_deferred_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
    active: &mut Option<ActiveDeferredTx<'_, S, J>>,
    schema: &mut SchemaState,
    exec_stats: &mut ExecutionStats,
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
                let (query, run_stats) = run_query_with_metrics(op, &mut reader, params)?;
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
    execute_in_tx_ref(tx, schema, exec_stats, plan, insert_ops, params)
}

/// Interactive deferred transaction session holding a pinned read snapshot that lazily
/// upgrades on the first write statement (`BusySnapshot` if stale in WAL mode).
pub struct DeferredSession<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    tx: Option<ActiveDeferredTx<'tx, S, J>>,
    schema: &'tx mut SchemaState,
    last_execution_stats: &'tx mut ExecutionStats,
    insert_cache: InsertPlanCache,
    insert_ops: Vec<BtreeMutation>,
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
                columns,
                values,
            } = stmt
            {
                let tx = upgrade_deferred_to_write(&mut self.tx, self.schema)?;
                let inserted = try_execute_cached_insert(
                    tx,
                    &self.schema.catalog,
                    &mut self.insert_cache,
                    &mut self.insert_ops,
                    &table,
                    columns.as_deref(),
                    &values,
                )?;
                results.push(ExecutionResult::RowsAffected(inserted));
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
    db_id: u64,
    tx: Option<WriteTransaction<'tx, S, J>>,
    schema: &'tx mut SchemaState,
    last_execution_stats: &'tx mut ExecutionStats,
    insert_cache: InsertPlanCache,
    insert_ops: Vec<BtreeMutation>,
    rolled_back: bool,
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
                columns,
                values,
            } = stmt
            {
                let tx = self.tx.as_mut().ok_or_else(|| {
                    EngineError::Execution("transaction already closed".to_owned())
                })?;
                let inserted = try_execute_cached_insert(
                    tx,
                    &self.schema.catalog,
                    &mut self.insert_cache,
                    &mut self.insert_ops,
                    &table,
                    columns.as_deref(),
                    &values,
                )?;
                results.push(ExecutionResult::RowsAffected(inserted));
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
}

fn ensure_compiled_plan<'a>(
    stmt: &'a mut PreparedStatement,
    schema: &SchemaState,
    insert_cache: Option<&mut InsertPlanCache>,
) -> Result<&'a PhysicalPlan, EngineError> {
    let PreparedStatement {
        statement, cached, ..
    } = stmt;
    ensure_compiled_parts(statement, cached, schema, insert_cache)
}

fn ensure_compiled_parts<'a>(
    statement: &Statement,
    cached: &'a mut Option<CompiledPreparedPlan>,
    schema: &SchemaState,
    insert_cache: Option<&mut InsertPlanCache>,
) -> Result<&'a PhysicalPlan, EngineError> {
    let stamp = schema.stamp();
    let is_fresh = cached.as_ref().is_some_and(|entry| entry.stamp == stamp);
    if !is_fresh {
        #[cfg(feature = "write-profile")]
        let plan_started = std::time::Instant::now();
        let physical = if let (
            Statement::Insert {
                table,
                columns,
                values,
            },
            Some(cache),
        ) = (statement, insert_cache)
        {
            PhysicalPlan::TableInsert(cache.build_insert_plan(
                table,
                columns.as_deref(),
                values.clone(),
                &schema.catalog,
            )?)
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
        *cached = Some(CompiledPreparedPlan { stamp, physical });
    }
    Ok(&cached.as_ref().expect("compiled plan populated").physical)
}

fn execute_in_tx_ref<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    schema: &mut SchemaState,
    exec_stats: &mut ExecutionStats,
    plan: &PhysicalPlan,
    insert_ops: &mut Vec<BtreeMutation>,
    params: &[Value],
) -> Result<ExecutionResult, EngineError> {
    match plan {
        PhysicalPlan::CreateTable {
            name,
            columns,
            raw_sql,
        } => {
            schema
                .catalog
                .create_table(tx, name.clone(), columns.clone(), raw_sql.clone())?;
            schema.bump_generation();
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::CreateIndex {
            name,
            table,
            unique,
            columns,
            raw_sql,
        } => {
            schema.catalog.create_index(
                tx,
                name.clone(),
                table,
                *unique,
                columns.clone(),
                raw_sql.clone(),
            )?;
            schema.bump_generation();
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::Analyze { target } => {
            schema.stats = schema.catalog.analyze(tx, target.as_deref())?;
            schema.bump_generation();
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::TableInsert(insert) => {
            let inserted = execute_insert_with_ops(tx, insert, insert_ops, params)?;
            Ok(ExecutionResult::RowsAffected(inserted))
        }
        PhysicalPlan::TableUpdate { plan, access } => {
            let updated = execute_update(tx, plan, access, params)?;
            Ok(ExecutionResult::RowsAffected(updated))
        }
        PhysicalPlan::TableDelete { plan, access } => {
            let deleted = execute_delete(tx, plan, access, params)?;
            Ok(ExecutionResult::RowsAffected(deleted))
        }
        PhysicalPlan::Query(op) => {
            let mut reader = &*tx;
            let (query, run_stats) = run_query_with_metrics(op, &mut reader, params)?;
            *exec_stats = run_stats;
            Ok(ExecutionResult::Query(query))
        }
        PhysicalPlan::ExplainQueryPlan(inner) => Ok(ExecutionResult::Query(QueryResult {
            columns: vec!["detail".to_owned()],
            rows: explain_physical_plan(inner),
        })),
        PhysicalPlan::TransactionControl(_) => {
            unreachable!("transaction control statements are handled by session runner")
        }
        PhysicalPlan::DropTable { name, if_exists } => {
            let prev_version = schema.catalog.version();
            schema.catalog.drop_table(tx, name, *if_exists)?;
            if schema.catalog.version() != prev_version {
                schema.stats = schema.catalog.load_stats_in_tx(tx)?;
                schema.bump_generation();
            }
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::DropIndex { name, if_exists } => {
            let prev_version = schema.catalog.version();
            schema.catalog.drop_index(tx, name, *if_exists)?;
            if schema.catalog.version() != prev_version {
                schema.stats = schema.catalog.load_stats_in_tx(tx)?;
                schema.bump_generation();
            }
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::AlterTable { table, action } => {
            schema.catalog.alter_table(tx, table, action.clone())?;
            schema.stats = schema.catalog.load_stats_in_tx(tx)?;
            schema.bump_generation();
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::Pragma {
            schema: db_schema,
            name,
            arg,
        } => execute_write_pragma(
            tx,
            &schema.catalog,
            db_schema.as_deref(),
            name,
            arg.as_ref(),
        ),
        PhysicalPlan::Vacuum { .. } => Err(EngineError::Execution(
            "cannot VACUUM from within a transaction".to_owned(),
        )),
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    fn execute_vacuum(
        &mut self,
        schema_name: Option<&str>,
    ) -> Result<ExecutionResult, EngineError> {
        if let Some(name) = schema_name
            && !name.eq_ignore_ascii_case("main")
        {
            return Err(EngineError::Execution(format!("unknown database {name}")));
        }

        let schema = &mut self.schema;
        let result = self.tx_manager.run_vacuum(|pager, validation_cookie| {
            schema.refresh_from_pager(pager, validation_cookie)?;
            build_vacuum_shadow_pages(pager, &schema.catalog)
        });
        match result {
            Ok(()) => {
                self.schema.reload(&mut self.tx_manager)?;
                Ok(ExecutionResult::Ok)
            }
            Err(err) => {
                self.schema.loaded_schema_cookie = None;
                self.schema.bump_generation();
                Err(err)
            }
        }
    }
}

fn try_execute_cached_insert<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    insert_cache: &mut InsertPlanCache,
    insert_ops: &mut Vec<BtreeMutation>,
    table: &str,
    columns: Option<&[String]>,
    values: &[Vec<Expr>],
) -> Result<usize, EngineError> {
    #[cfg(feature = "write-profile")]
    let plan_started = std::time::Instant::now();
    let target = insert_cache.get_or_resolve(table, columns, catalog)?;
    validate_insert_values(&target, values)?;
    #[cfg(feature = "write-profile")]
    {
        let plan_ns = plan_started.elapsed().as_nanos();
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.plan_ns += plan_ns;
            p.plan_calls += 1;
        });
    }
    execute_insert_direct(tx, &target, values, insert_ops)
}

fn execute_insert_with_ops<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    plan: &InsertPlan,
    ops: &mut Vec<BtreeMutation>,
    params: &[Value],
) -> Result<usize, EngineError> {
    let schema = &plan.target.schema;
    execute_insert_rows(tx, &plan.target, plan.rows.len(), ops, |row_idx| {
        let row_exprs = &plan.rows[row_idx];
        let mut coerced = Vec::with_capacity(schema.columns.len());
        for (col, maybe_expr) in schema.columns.iter().zip(row_exprs) {
            let raw_val = match maybe_expr {
                Some(expr) => eval_expr_with_params(expr, &schema.columns, &[], &[], params)?,
                None => col.default_value.clone(),
            };
            coerced.push(col.apply_affinity(raw_val));
        }
        Ok(coerced)
    })
}

fn execute_insert_direct<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    target: &ResolvedInsertTarget,
    rows: &[Vec<Expr>],
    ops: &mut Vec<BtreeMutation>,
) -> Result<usize, EngineError> {
    let schema = &target.schema;
    execute_insert_rows(tx, target, rows.len(), ops, |row_idx| {
        let row_exprs = &rows[row_idx];
        let mut coerced: Vec<Value> = schema
            .columns
            .iter()
            .map(|col| col.default_value.clone())
            .collect();
        for (&col_idx, expr) in target.column_mapping.iter().zip(row_exprs) {
            let raw_val = eval_expr_with_params(expr, &schema.columns, &[], &[], &[])?;
            coerced[col_idx] = schema.columns[col_idx].apply_affinity(raw_val);
        }
        Ok(coerced)
    })
}

fn execute_insert_rows<S, J, F>(
    tx: &mut WriteTransaction<'_, S, J>,
    target: &ResolvedInsertTarget,
    row_count: usize,
    ops: &mut Vec<BtreeMutation>,
    mut eval_row: F,
) -> Result<usize, EngineError>
where
    S: LockableStore + WritablePageStore,
    J: JournalStore,
    F: FnMut(usize) -> Result<Vec<Value>, EngineError>,
{
    #[cfg(feature = "write-profile")]
    let prep_started = std::time::Instant::now();
    ops.clear();
    let needed_ops = row_count * (1 + target.indexes.len());
    if ops.capacity() < needed_ops {
        ops.reserve(needed_ops - ops.capacity());
    }

    let highest_existing = tx.max_table_rowid(target.schema.root_page)?;
    let mut next_auto_rowid = highest_existing.unwrap_or(0).checked_add(1);
    let mut batch_rowids = if row_count > 1 {
        Some(HashSet::with_capacity(row_count))
    } else {
        None
    };
    let mut fallback_rng_state = if next_auto_rowid.is_none() {
        tx.next_fallback_rowid_seed(target.schema.root_page)
    } else {
        0
    };

    for row_idx in 0..row_count {
        let mut coerced = eval_row(row_idx)?;
        if next_auto_rowid.is_none() && fallback_rng_state == 0 {
            fallback_rng_state = tx.next_fallback_rowid_seed(target.schema.root_page);
        }
        let (rowid, checked_non_duplicate) = resolve_insert_rowid(
            &target.schema,
            target.rowid_alias_idx,
            &mut coerced,
            &mut next_auto_rowid,
            &mut fallback_rng_state,
            |candidate| {
                if batch_rowids
                    .as_ref()
                    .is_some_and(|seen| seen.contains(&candidate))
                {
                    return Ok(true);
                }
                Ok(tx
                    .lookup_table_row(target.schema.root_page, candidate)?
                    .is_some())
            },
        )?;
        if let Some(ref mut seen) = batch_rowids
            && !seen.insert(rowid)
        {
            return Err(EngineError::Execution(format!(
                "UNIQUE constraint failed: duplicate primary key rowid {rowid}"
            )));
        }
        if !checked_non_duplicate
            && highest_existing.is_some_and(|m| rowid <= m)
            && tx
                .lookup_table_row(target.schema.root_page, rowid)?
                .is_some()
        {
            return Err(EngineError::Execution(format!(
                "UNIQUE constraint failed: duplicate primary key rowid {rowid}"
            )));
        }

        validate_not_null(&target.schema, target.rowid_alias_idx, &coerced)?;
        push_insert_row_ops(target, rowid, coerced, ops);
    }

    #[cfg(feature = "write-profile")]
    {
        let prep_ns = prep_started.elapsed().as_nanos();
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.row_prep_ns += prep_ns;
        });
    }
    tx.execute_mutations(ops)?;
    ops.clear();
    Ok(row_count)
}

#[inline]
fn push_insert_row_ops(
    target: &ResolvedInsertTarget,
    rowid: i64,
    coerced: Vec<Value>,
    ops: &mut Vec<BtreeMutation>,
) {
    if target.indexes.is_empty() {
        ops.push(BtreeMutation::TableInsert {
            root_page: target.schema.root_page,
            rowid,
            values: coerced,
        });
        return;
    }
    let table_op_idx = ops.len();
    ops.push(BtreeMutation::TableInsert {
        root_page: target.schema.root_page,
        rowid,
        values: Vec::new(),
    });
    for index in &target.indexes {
        ops.push(BtreeMutation::IndexInsert {
            root_page: index.schema.root_page,
            specs: index.specs.clone(),
            unique: index.schema.unique,
            entry: build_index_entry_without_row_clone(
                &index.schema,
                &coerced,
                target.rowid_alias_idx,
                rowid,
            ),
        });
    }
    if let BtreeMutation::TableInsert { values, .. } = &mut ops[table_op_idx] {
        *values = coerced;
    }
}

fn build_index_entry_without_row_clone(
    index: &IndexSchema,
    table_values: &[Value],
    rowid_alias_idx: Option<usize>,
    rowid: i64,
) -> Vec<Value> {
    let mut entry = Vec::with_capacity(index.columns.len() + 1);
    for col in &index.columns {
        if Some(col.column_index) == rowid_alias_idx {
            entry.push(Value::Integer(rowid));
        } else {
            entry.push(
                table_values
                    .get(col.column_index)
                    .cloned()
                    .unwrap_or(Value::Null),
            );
        }
    }
    entry.push(Value::Integer(rowid));
    entry
}

struct PendingUpdate {
    old_rowid: i64,
    new_rowid: i64,
    old_full_row: Vec<Value>,
    new_full_row: Vec<Value>,
    table_values: Vec<Value>,
}

fn execute_update<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    plan: &UpdatePlan,
    access: &DmlAccessPlan,
    params: &[Value],
) -> Result<usize, EngineError> {
    #[cfg(feature = "write-profile")]
    let prep_started = std::time::Instant::now();
    let target_rows =
        collect_dml_target_rows(tx, &plan.schema, plan.filter.as_ref(), access, params)?;
    let rowid_alias_idx = plan.schema.rowid_alias_index();
    let touches_rowid_alias = rowid_alias_idx.is_some_and(|alias| {
        plan.assignments
            .iter()
            .any(|(col_idx, _)| *col_idx == alias)
    });

    let mut staged = Vec::with_capacity(target_rows.len());
    for (old_rowid, old_row) in target_rows {
        let mut updated = old_row.clone();
        for (col_idx, expr) in &plan.assignments {
            let raw = eval_expr_with_params(expr, &plan.schema.columns, &old_row, &[], params)?;
            updated[*col_idx] = plan.schema.columns[*col_idx].apply_affinity(raw);
        }

        let new_full_row = updated.clone();
        let new_rowid = if let Some(alias_idx) = rowid_alias_idx {
            match updated[alias_idx] {
                Value::Integer(id) => {
                    updated[alias_idx] = Value::Null;
                    id
                }
                Value::Null => {
                    return Err(SchemaError::NotNullViolation {
                        table: plan.schema.name.clone(),
                        column: plan.schema.columns[alias_idx].name.clone(),
                    }
                    .into());
                }
                _ => {
                    return Err(EngineError::Execution(format!(
                        "datatype mismatch for INTEGER PRIMARY KEY column '{}'",
                        plan.schema.columns[alias_idx].name
                    )));
                }
            }
        } else {
            old_rowid
        };

        validate_not_null(&plan.schema, rowid_alias_idx, &updated)?;
        staged.push(PendingUpdate {
            old_rowid,
            new_rowid,
            old_full_row: old_row,
            new_full_row,
            table_values: updated,
        });
    }

    if touches_rowid_alias && !staged.is_empty() {
        let removed_rowids: HashSet<i64> = staged.iter().map(|item| item.old_rowid).collect();
        let mut seen_new_rowids = HashSet::with_capacity(staged.len());
        for item in &staged {
            if !seen_new_rowids.insert(item.new_rowid)
                || (!removed_rowids.contains(&item.new_rowid)
                    && tx
                        .lookup_table_row(plan.schema.root_page, item.new_rowid)?
                        .is_some())
            {
                return Err(EngineError::Execution(format!(
                    "UNIQUE constraint failed: duplicate primary key rowid {}",
                    item.new_rowid
                )));
            }
        }
    }

    let updated_count = staged.len();
    let ops = build_update_ops(plan, &staged, touches_rowid_alias);
    #[cfg(feature = "write-profile")]
    {
        let prep_ns = prep_started.elapsed().as_nanos();
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.row_prep_ns += prep_ns;
        });
    }
    tx.execute_mutations(&ops)?;
    Ok(updated_count)
}

fn values_structurally_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Integer(x), Value::Integer(y)) => x == y,
        (Value::Real(x), Value::Real(y)) => x.to_bits() == y.to_bits(),
        (Value::Text(x), Value::Text(y)) => x.as_bytes() == y.as_bytes(),
        (Value::Blob(x), Value::Blob(y)) => x == y,
        _ => false,
    }
}

fn build_update_ops(
    plan: &UpdatePlan,
    staged: &[PendingUpdate],
    touches_rowid_alias: bool,
) -> Vec<BtreeMutation> {
    if staged.is_empty() {
        return Vec::new();
    }

    let index_count = plan.indexes.len();
    let mut assigned_cols = vec![false; plan.schema.columns.len()];
    for (col_idx, _) in &plan.assignments {
        assigned_cols[*col_idx] = true;
    }

    let mut index_touched = Vec::with_capacity(index_count);
    for index in &plan.indexes {
        let col_assigned = index
            .columns
            .iter()
            .any(|ic| assigned_cols[ic.column_index]);
        index_touched.push(touches_rowid_alias || col_assigned);
    }

    let mut skip_index = vec![false; staged.len() * index_count];
    #[cfg(feature = "write-profile")]
    let mut skipped_index_ops = 0_u64;
    for (row_i, item) in staged.iter().enumerate() {
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            let is_unchanged = !index_touched[idx_i]
                || (item.old_rowid == item.new_rowid
                    && index.columns.iter().all(|ic| {
                        values_structurally_equal(
                            &item.old_full_row[ic.column_index],
                            &item.new_full_row[ic.column_index],
                        )
                    }));
            if is_unchanged {
                skip_index[row_i * index_count + idx_i] = true;
                #[cfg(feature = "write-profile")]
                {
                    skipped_index_ops += 1;
                }
            }
        }
    }
    #[cfg(feature = "write-profile")]
    if skipped_index_ops > 0 {
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.update_skipped_indexes += skipped_index_ops;
        });
    }

    let specs_by_index: Vec<Vec<IndexColumnSpec>> =
        plan.indexes.iter().map(IndexSchema::specs).collect();
    let mut ops = Vec::with_capacity(staged.len() * (1 + 2 * index_count));

    // Remove obsolete index entries first so unique-key swaps across rows execute cleanly.
    for (row_i, item) in staged.iter().enumerate() {
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            if skip_index[row_i * index_count + idx_i] {
                continue;
            }
            ops.push(BtreeMutation::IndexDelete {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                entry: index.build_entry(&item.old_full_row, item.old_rowid),
            });
        }
    }

    for item in staged {
        if item.old_rowid != item.new_rowid {
            ops.push(BtreeMutation::TableDelete {
                root_page: plan.schema.root_page,
                rowid: item.old_rowid,
            });
        }
    }
    for item in staged {
        if item.old_rowid == item.new_rowid {
            ops.push(BtreeMutation::TableUpdate {
                root_page: plan.schema.root_page,
                old_rowid: item.old_rowid,
                new_rowid: item.new_rowid,
                values: item.table_values.clone(),
            });
        } else {
            ops.push(BtreeMutation::TableInsert {
                root_page: plan.schema.root_page,
                rowid: item.new_rowid,
                values: item.table_values.clone(),
            });
        }
    }

    for (row_i, item) in staged.iter().enumerate() {
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            if skip_index[row_i * index_count + idx_i] {
                continue;
            }
            ops.push(BtreeMutation::IndexInsert {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                unique: index.unique,
                entry: index.build_entry(&item.new_full_row, item.new_rowid),
            });
        }
    }

    ops
}

fn execute_delete<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    plan: &DeletePlan,
    access: &DmlAccessPlan,
    params: &[Value],
) -> Result<usize, EngineError> {
    #[cfg(feature = "write-profile")]
    let prep_started = std::time::Instant::now();
    let target_rows =
        collect_dml_target_rows(tx, &plan.schema, plan.filter.as_ref(), access, params)?;
    let deleted = target_rows.len();
    let specs_by_index: Vec<Vec<IndexColumnSpec>> =
        plan.indexes.iter().map(IndexSchema::specs).collect();
    let mut ops = Vec::with_capacity(deleted * (1 + plan.indexes.len()));

    for (rowid, row) in target_rows {
        ops.push(BtreeMutation::TableDelete {
            root_page: plan.schema.root_page,
            rowid,
        });
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            ops.push(BtreeMutation::IndexDelete {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                entry: index.build_entry(&row, rowid),
            });
        }
    }

    #[cfg(feature = "write-profile")]
    {
        let prep_ns = prep_started.elapsed().as_nanos();
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.row_prep_ns += prep_ns;
        });
    }
    tx.execute_mutations(&ops)?;
    Ok(deleted)
}

enum RowidBoundEval {
    Empty,
    Unbounded,
    Inclusive(i64),
}

#[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
fn eval_rowid_bound(
    expr: &Expr,
    affinity: Affinity,
    is_lower: bool,
    inclusive: bool,
    params: &[Value],
) -> Result<RowidBoundEval, EngineError> {
    let raw = eval_expr_with_params(expr, &[], &[], &[], params)?;
    let coerced = apply_value_affinity(affinity, raw);
    Ok(match coerced {
        Value::Null => RowidBoundEval::Empty,
        Value::Integer(k) => {
            if inclusive {
                RowidBoundEval::Inclusive(k)
            } else if is_lower {
                if k == i64::MAX {
                    RowidBoundEval::Empty
                } else {
                    RowidBoundEval::Inclusive(k + 1)
                }
            } else if k == i64::MIN {
                RowidBoundEval::Empty
            } else {
                RowidBoundEval::Inclusive(k - 1)
            }
        }
        Value::Text(_) | Value::Blob(_) => {
            if is_lower {
                RowidBoundEval::Empty
            } else {
                RowidBoundEval::Unbounded
            }
        }
        Value::Real(r) => {
            const MIN_F64: f64 = -9_223_372_036_854_775_808.0;
            const MAX_F64: f64 = 9_223_372_036_854_775_808.0;
            const EXACT_INT_LIMIT: f64 = 4_503_599_627_370_496.0;
            if r.is_nan() {
                RowidBoundEval::Empty
            } else if r <= MIN_F64 {
                if is_lower {
                    if r < MIN_F64 || inclusive {
                        RowidBoundEval::Unbounded
                    } else {
                        RowidBoundEval::Inclusive(i64::MIN + 1)
                    }
                } else if (r - MIN_F64).abs() == 0.0 && inclusive {
                    RowidBoundEval::Inclusive(i64::MIN)
                } else {
                    RowidBoundEval::Empty
                }
            } else if r >= MAX_F64 {
                if is_lower {
                    RowidBoundEval::Empty
                } else {
                    RowidBoundEval::Unbounded
                }
            } else if r.abs() >= EXACT_INT_LIMIT {
                // Beyond 52-bit exact integer float range: scan unbounded and let `plan.filter` decide.
                RowidBoundEval::Unbounded
            } else if is_lower {
                let ceil = r.ceil() as i64;
                if inclusive || r.fract() != 0.0 {
                    RowidBoundEval::Inclusive(ceil)
                } else if ceil == i64::MAX {
                    RowidBoundEval::Empty
                } else {
                    RowidBoundEval::Inclusive(ceil + 1)
                }
            } else {
                let floor = r.floor() as i64;
                if inclusive || r.fract() != 0.0 {
                    RowidBoundEval::Inclusive(floor)
                } else if floor == i64::MIN {
                    RowidBoundEval::Empty
                } else {
                    RowidBoundEval::Inclusive(floor - 1)
                }
            }
        }
    })
}

struct EvalIndexSeekBounds {
    eq_vals: Vec<Value>,
    lower_bound: Option<IndexRangeBound>,
    upper_bound: Option<IndexRangeBound>,
}

fn eval_index_seek_bounds(
    schema: &TableSchema,
    index: &crate::schema::IndexSchema,
    eq_prefix: &[Expr],
    range_lower: Option<&RangeBoundExpr>,
    range_upper: Option<&RangeBoundExpr>,
    params: &[Value],
) -> Result<Option<EvalIndexSeekBounds>, EngineError> {
    let mut eq_vals = Vec::with_capacity(eq_prefix.len());
    for (idx, expr) in eq_prefix.iter().enumerate() {
        if matches!(
            expr,
            Expr::Unary {
                op: crate::sql::UnaryOp::IsNull,
                ..
            }
        ) {
            eq_vals.push(Value::Null);
            continue;
        }
        let raw = eval_expr_with_params(expr, &[], &[], &[], params)?;
        if matches!(raw, Value::Null) {
            return Ok(None);
        }
        let col = &schema.columns[index.columns[idx].column_index];
        eq_vals.push(apply_value_affinity(col.affinity, raw));
    }

    let range_col_affinity = if eq_prefix.len() < index.columns.len() {
        Some(schema.columns[index.columns[eq_prefix.len()].column_index].affinity)
    } else {
        None
    };

    let lower_bound = if let Some(bound) = range_lower {
        let raw = eval_expr_with_params(&bound.expr, &[], &[], &[], params)?;
        if matches!(raw, Value::Null) {
            return Ok(None);
        }
        let coerced = range_col_affinity.map_or(raw.clone(), |aff| apply_value_affinity(aff, raw));
        Some(IndexRangeBound {
            value: coerced,
            inclusive: bound.inclusive,
        })
    } else {
        None
    };

    let upper_bound = if let Some(bound) = range_upper {
        let raw = eval_expr_with_params(&bound.expr, &[], &[], &[], params)?;
        if matches!(raw, Value::Null) {
            return Ok(None);
        }
        let coerced = range_col_affinity.map_or(raw.clone(), |aff| apply_value_affinity(aff, raw));
        Some(IndexRangeBound {
            value: coerced,
            inclusive: bound.inclusive,
        })
    } else {
        None
    };

    Ok(Some(EvalIndexSeekBounds {
        eq_vals,
        lower_bound,
        upper_bound,
    }))
}

fn collect_dml_target_rows<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    schema: &TableSchema,
    filter: Option<&Expr>,
    access: &DmlAccessPlan,
    params: &[Value],
) -> Result<Vec<(i64, Vec<Value>)>, EngineError> {
    match access {
        DmlAccessPlan::RowidEq { expr } => {
            let Some(pk_idx) = schema.rowid_alias_index() else {
                return collect_dml_range_rows(tx, schema, filter, None, None, params);
            };
            let raw = eval_expr_with_params(expr, &[], &[], &[], params)?;
            let coerced = schema.columns[pk_idx].apply_affinity(raw);
            let Value::Integer(rowid) = coerced else {
                return Ok(Vec::new());
            };
            let Some(cell) = tx.lookup_table_row(schema.root_page, rowid)? else {
                return Ok(Vec::new());
            };
            let row = materialize_row_owned(schema, cell);
            if let Some(pred) = filter {
                let cond = eval_expr_with_params(pred, &schema.columns, &row, &[], params)?;
                if !is_truthy(&cond) {
                    return Ok(Vec::new());
                }
            }
            Ok(vec![(rowid, row)])
        }
        DmlAccessPlan::RowidRange { lower, upper } => {
            let Some(pk_idx) = schema.rowid_alias_index() else {
                return collect_dml_range_rows(tx, schema, filter, None, None, params);
            };
            let aff = schema.columns[pk_idx].affinity;
            let lower_bound = if let Some(b) = lower {
                match eval_rowid_bound(&b.expr, aff, true, b.inclusive, params)? {
                    RowidBoundEval::Empty => return Ok(Vec::new()),
                    RowidBoundEval::Unbounded => None,
                    RowidBoundEval::Inclusive(k) => Some(k),
                }
            } else {
                None
            };
            let upper_bound = if let Some(b) = upper {
                match eval_rowid_bound(&b.expr, aff, false, b.inclusive, params)? {
                    RowidBoundEval::Empty => return Ok(Vec::new()),
                    RowidBoundEval::Unbounded => None,
                    RowidBoundEval::Inclusive(k) => Some(k),
                }
            } else {
                None
            };
            if let (Some(lo), Some(hi)) = (lower_bound, upper_bound)
                && lo > hi
            {
                return Ok(Vec::new());
            }
            collect_dml_range_rows(tx, schema, filter, lower_bound, upper_bound, params)
        }
        DmlAccessPlan::IndexSeek {
            index,
            eq_prefix,
            range_lower,
            range_upper,
        } => collect_dml_index_seek_rows(
            tx,
            schema,
            index,
            eq_prefix,
            range_lower.as_ref(),
            range_upper.as_ref(),
            filter,
            params,
        ),
        DmlAccessPlan::TableScan => collect_dml_range_rows(tx, schema, filter, None, None, params),
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_dml_index_seek_rows<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    schema: &TableSchema,
    index: &IndexSchema,
    eq_prefix: &[Expr],
    range_lower: Option<&RangeBoundExpr>,
    range_upper: Option<&RangeBoundExpr>,
    filter: Option<&Expr>,
    params: &[Value],
) -> Result<Vec<(i64, Vec<Value>)>, EngineError> {
    let Some(bounds) =
        eval_index_seek_bounds(schema, index, eq_prefix, range_lower, range_upper, params)?
    else {
        return Ok(Vec::new());
    };
    let specs = index.specs();
    let entries = tx.seek_index_range(
        index.root_page,
        &specs,
        &bounds.eq_vals,
        bounds.lower_bound.as_ref(),
        bounds.upper_bound.as_ref(),
        false,
    )?;
    let mut rows = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some(&Value::Integer(rowid)) = entry.last() else {
            return Err(EngineError::Execution(format!(
                "corrupt index entry in '{}': missing trailing integer rowid",
                index.name
            )));
        };
        let Some(cell) = tx.lookup_table_row(schema.root_page, rowid)? else {
            continue;
        };
        let row = materialize_row_owned(schema, cell);
        if let Some(pred) = filter {
            let cond = eval_expr_with_params(pred, &schema.columns, &row, &[], params)?;
            if !is_truthy(&cond) {
                continue;
            }
        }
        rows.push((rowid, row));
    }
    Ok(rows)
}

fn collect_dml_range_rows<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    schema: &TableSchema,
    filter: Option<&Expr>,
    lower_inclusive: Option<i64>,
    upper_inclusive: Option<i64>,
    params: &[Value],
) -> Result<Vec<(i64, Vec<Value>)>, EngineError> {
    let mut rows = Vec::new();
    let rowid_alias = schema.rowid_alias_index();
    let row_columns = BoundColumn::from_table(&schema.name, schema);
    let filter_max_cols = if let Some(pred) = filter {
        let mut needed = vec![false; row_columns.len()];
        collect_expr_required_cols(pred, &row_columns, &mut needed)?;
        max_record_cols_needed(&needed, rowid_alias)
    } else {
        0
    };
    let mut scratch = RecordScratch::new();
    let decoded_cell = Cell::new(0_u64);

    let on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
        if let Some(pred) = filter {
            let rec = scratch
                .parse(payload, Some(filter_max_cols))
                .map_err(|e| EngineError::Execution(format!("corrupt record header: {e}")))?;
            let lazy = LazyTableRow::new(rowid, rowid_alias, rec, &row_columns, &decoded_cell);
            let cond = eval_bound_expr_ref(pred, &row_columns, &lazy, &[], &[], params)?;
            if !is_truthy_ref(cond.as_ref()) {
                return Ok(ScanControl::Continue);
            }
        }
        let values = decode_record(payload)
            .map_err(|e| EngineError::Execution(format!("corrupt record payload: {e}")))?;
        let row = materialize_row_owned(schema, TableLeafCell { rowid, values });
        rows.push((rowid, row));
        Ok(ScanControl::Continue)
    };

    tx.visit_table_range_stream_with_metrics(
        schema.root_page,
        lower_inclusive,
        upper_inclusive,
        on_row,
    )
    .map_err(|err| match err {
        PagerStreamError::Pager(e) => EngineError::Transaction(e.into()),
        PagerStreamError::Callback(e) => e,
    })?;
    Ok(rows)
}

fn validate_not_null(
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    values: &[Value],
) -> Result<(), EngineError> {
    for (idx, (col, val)) in schema.columns.iter().zip(values).enumerate() {
        if col.not_null && Some(idx) != rowid_alias_idx && matches!(val, Value::Null) {
            return Err(SchemaError::NotNullViolation {
                table: schema.name.clone(),
                column: col.name.clone(),
            }
            .into());
        }
    }
    Ok(())
}

const MAX_RANDOM_ROWID_ATTEMPTS: usize = 100;

fn next_splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn next_positive_candidate_rowid(rng_state: &mut u64) -> i64 {
    loop {
        let raw = next_splitmix64(rng_state) & (i64::MAX as u64);
        if raw != 0 {
            return i64::try_from(raw).expect("63-bit candidate fits in positive i64");
        }
    }
}

fn allocate_auto_rowid<F>(
    next_auto_rowid: &mut Option<i64>,
    fallback_rng_state: &mut u64,
    mut rowid_exists: F,
) -> Result<(i64, bool), EngineError>
where
    F: FnMut(i64) -> Result<bool, EngineError>,
{
    if let Some(rowid) = *next_auto_rowid {
        *next_auto_rowid = rowid.checked_add(1);
        return Ok((rowid, false));
    }
    for _ in 0..MAX_RANDOM_ROWID_ATTEMPTS {
        let candidate = next_positive_candidate_rowid(fallback_rng_state);
        if !rowid_exists(candidate)? {
            return Ok((candidate, true));
        }
    }
    Err(EngineError::Execution(
        "table rowid space exhausted".to_owned(),
    ))
}

fn resolve_insert_rowid<F>(
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    record_values: &mut [Value],
    next_auto_rowid: &mut Option<i64>,
    fallback_rng_state: &mut u64,
    rowid_exists: F,
) -> Result<(i64, bool), EngineError>
where
    F: FnMut(i64) -> Result<bool, EngineError>,
{
    if let Some(alias_idx) = rowid_alias_idx {
        match &record_values[alias_idx] {
            Value::Null => allocate_auto_rowid(next_auto_rowid, fallback_rng_state, rowid_exists),
            Value::Integer(explicit) => {
                let rowid = *explicit;
                if next_auto_rowid.is_some_and(|next| rowid >= next) {
                    *next_auto_rowid = rowid.checked_add(1);
                }
                // SQLite stores NULL in the record slot of an INTEGER PRIMARY KEY column.
                record_values[alias_idx] = Value::Null;
                Ok((rowid, false))
            }
            _ => Err(EngineError::Execution(format!(
                "datatype mismatch for INTEGER PRIMARY KEY column '{}'",
                schema.columns[alias_idx].name
            ))),
        }
    } else {
        allocate_auto_rowid(next_auto_rowid, fallback_rng_state, rowid_exists)
    }
}

fn accumulate_btree_metrics(stats: &mut ExecutionStats, m: BtreeScanMetrics) {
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

struct IndexSeekRequest<'a> {
    root_page: PageId,
    specs: &'a [IndexColumnSpec],
    eq_prefix: &'a [Value],
    range_lower: Option<&'a IndexRangeBound>,
    range_upper: Option<&'a IndexRangeBound>,
    reverse: bool,
}

type StreamRowVisitor<'a> = &'a mut dyn FnMut(i64, &[u8]) -> Result<ScanControl, EngineError>;
type StreamIndexVisitor<'a> = &'a mut dyn FnMut(&[u8]) -> Result<ScanControl, EngineError>;

fn map_stream_err(err: PagerStreamError<EngineError>) -> EngineError {
    match err {
        PagerStreamError::Pager(p) => {
            EngineError::from(crate::transaction::TransactionError::from(p))
        }
        PagerStreamError::Callback(e) => e,
    }
}

trait QueryReader {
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
        let m = Pager::visit_index_range_stream_with_metrics(
            self,
            req.root_page,
            req.specs,
            req.eq_prefix,
            req.range_lower,
            req.range_upper,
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
        let m = WriteTransaction::visit_index_range_stream_with_metrics(
            self,
            req.root_page,
            req.specs,
            req.eq_prefix,
            req.range_lower,
            req.range_upper,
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
        let m = ReadTransaction::visit_index_range_stream_with_metrics(
            self,
            req.root_page,
            req.specs,
            req.eq_prefix,
            req.range_lower,
            req.range_upper,
            req.reverse,
            |payload| on_entry(payload),
        )
        .map_err(map_stream_err)?;
        accumulate_btree_metrics(stats, m);
        Ok(())
    }
}

fn run_query_with_metrics<R: QueryReader>(
    op: &PhysicalOperator,
    reader: &mut R,
    params: &[Value],
) -> Result<(QueryResult, ExecutionStats), EngineError> {
    let before = reader.cache_stats();
    let mut stats = ExecutionStats::default();
    let result = eval_physical_query(op, reader, params, &mut stats)?;
    let after = reader.cache_stats();
    stats.cache_hits = after.hits.saturating_sub(before.hits);
    stats.cache_misses = after.misses.saturating_sub(before.misses);
    stats.rows_returned = u64::try_from(result.rows.len()).unwrap_or(u64::MAX);
    Ok((result, stats))
}

#[allow(clippy::too_many_lines)]
fn eval_physical_query<R: QueryReader>(
    op: &PhysicalOperator,
    reader: &mut R,
    params: &[Value],
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    match op {
        PhysicalOperator::Limit {
            input,
            limit,
            offset,
        } => eval_limit_operator(input, limit, offset.as_ref(), reader, params, stats),
        PhysicalOperator::Projection {
            input,
            row_columns,
            columns,
        } => {
            if let Some((schema, filter)) = unwrap_table_scan_with_filter(input) {
                return eval_streaming_projection(
                    schema,
                    filter,
                    row_columns,
                    columns,
                    None,
                    params,
                    reader,
                    stats,
                );
            }
            if let Some((scan, filter)) = unwrap_rowid_scan_with_filter(input) {
                return eval_streaming_rowid_projection(
                    &scan,
                    filter,
                    row_columns,
                    columns,
                    None,
                    params,
                    reader,
                    stats,
                );
            }
            if let Some((scan, filter)) = unwrap_index_scan_with_filter(input) {
                return eval_streaming_index_projection(
                    &scan,
                    filter,
                    row_columns,
                    columns,
                    None,
                    params,
                    reader,
                    stats,
                );
            }
            eval_projection(
                eval_row_stream(input, reader, params, stats)?,
                row_columns,
                columns,
                params,
            )
        }
        PhysicalOperator::Sort {
            input,
            row_columns,
            order_by,
            projections,
        } => {
            if let Some((schema, filter)) = unwrap_table_scan_with_filter(input) {
                return eval_streaming_sort(
                    schema,
                    filter,
                    row_columns,
                    order_by,
                    projections,
                    None,
                    params,
                    reader,
                    stats,
                );
            }
            eval_sort(
                eval_row_stream(input, reader, params, stats)?,
                row_columns,
                order_by,
                projections,
                None,
                params,
                stats,
            )
        }
        PhysicalOperator::Aggregate {
            input,
            row_columns,
            group_by,
            aggregates,
            having,
            projections,
            order_by,
        } => {
            if let Some((schema, filter)) = unwrap_table_scan_with_filter(input) {
                return eval_streaming_aggregate(
                    schema,
                    filter,
                    row_columns,
                    group_by,
                    aggregates,
                    having.as_ref(),
                    projections,
                    order_by,
                    params,
                    reader,
                    stats,
                );
            }
            if let Some((scan, filter)) = unwrap_index_scan_with_filter(input)
                && scan.covering
            {
                return eval_streaming_index_aggregate(
                    &scan,
                    filter,
                    row_columns,
                    group_by,
                    aggregates,
                    having.as_ref(),
                    projections,
                    order_by,
                    params,
                    reader,
                    stats,
                );
            }
            if let PhysicalOperator::IndexNestedLoopJoin {
                left,
                left_columns,
                right_schema,
                right_index,
                right_columns,
                join_type,
                lookup_keys,
                covering,
                residual_on,
                ..
            } = input.as_ref()
            {
                return eval_streaming_index_join_aggregate(
                    left,
                    left_columns,
                    right_schema,
                    right_index.as_ref(),
                    right_columns,
                    *join_type,
                    lookup_keys,
                    *covering,
                    residual_on.as_ref(),
                    row_columns,
                    group_by,
                    aggregates,
                    having.as_ref(),
                    projections,
                    order_by,
                    params,
                    reader,
                    stats,
                );
            }
            let rows = eval_row_stream(input, reader, params, stats)?;
            eval_aggregate(
                &rows,
                row_columns,
                group_by,
                aggregates,
                having.as_ref(),
                projections,
                order_by,
                params,
                stats,
            )
        }
        PhysicalOperator::Distinct { input } => {
            let mut result = eval_physical_query(input, reader, params, stats)?;
            result.rows = deduplicate_rows(result.rows);
            Ok(result)
        }
        PhysicalOperator::ConstantRow
        | PhysicalOperator::TableScan { .. }
        | PhysicalOperator::RowidScan { .. }
        | PhysicalOperator::IndexRangeScan { .. }
        | PhysicalOperator::NestedLoopJoin { .. }
        | PhysicalOperator::IndexNestedLoopJoin { .. }
        | PhysicalOperator::HashJoin { .. }
        | PhysicalOperator::Filter { .. } => {
            unreachable!(
                "scan, join, and filter operators always feed Projection, Sort, or Aggregate"
            )
        }
    }
}

#[allow(clippy::too_many_lines)]
fn eval_limit_operator<R: QueryReader>(
    input: &PhysicalOperator,
    limit: &Expr,
    offset: Option<&Expr>,
    reader: &mut R,
    params: &[Value],
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    if let PhysicalOperator::Projection {
        input: proj_input,
        row_columns,
        columns,
    } = input
    {
        if let Some((schema, filter)) = unwrap_table_scan_with_filter(proj_input) {
            let skip = match offset {
                Some(expr) => eval_limit_int(expr, "OFFSET", params)?.max(0),
                None => 0,
            };
            let take_limit = eval_limit_int(limit, "LIMIT", params)?;
            return eval_streaming_projection(
                schema,
                filter,
                row_columns,
                columns,
                Some((
                    usize::try_from(skip).unwrap_or(usize::MAX),
                    (take_limit >= 0).then(|| usize::try_from(take_limit).unwrap_or(usize::MAX)),
                )),
                params,
                reader,
                stats,
            );
        }
        if let Some((scan, filter)) = unwrap_rowid_scan_with_filter(proj_input) {
            let skip = match offset {
                Some(expr) => eval_limit_int(expr, "OFFSET", params)?.max(0),
                None => 0,
            };
            let take_limit = eval_limit_int(limit, "LIMIT", params)?;
            return eval_streaming_rowid_projection(
                &scan,
                filter,
                row_columns,
                columns,
                Some((
                    usize::try_from(skip).unwrap_or(usize::MAX),
                    (take_limit >= 0).then(|| usize::try_from(take_limit).unwrap_or(usize::MAX)),
                )),
                params,
                reader,
                stats,
            );
        }
        if let Some((scan, filter)) = unwrap_index_scan_with_filter(proj_input) {
            let skip = match offset {
                Some(expr) => eval_limit_int(expr, "OFFSET", params)?.max(0),
                None => 0,
            };
            let take_limit = eval_limit_int(limit, "LIMIT", params)?;
            return eval_streaming_index_projection(
                &scan,
                filter,
                row_columns,
                columns,
                Some((
                    usize::try_from(skip).unwrap_or(usize::MAX),
                    (take_limit >= 0).then(|| usize::try_from(take_limit).unwrap_or(usize::MAX)),
                )),
                params,
                reader,
                stats,
            );
        }
    }
    if let PhysicalOperator::Sort {
        input: sort_input,
        row_columns,
        order_by,
        projections,
    } = input
    {
        let skip = match offset {
            Some(expr) => eval_limit_int(expr, "OFFSET", params)?.max(0),
            None => 0,
        };
        let take_limit = eval_limit_int(limit, "LIMIT", params)?;
        if take_limit == 0 {
            return Ok(QueryResult {
                columns: projections.iter().map(|c| c.name.clone()).collect(),
                rows: Vec::new(),
            });
        }
        let skip_u = usize::try_from(skip).unwrap_or(usize::MAX);
        let take_u = (take_limit >= 0).then(|| usize::try_from(take_limit).unwrap_or(usize::MAX));
        let top_n = take_u.map(|l| skip_u.saturating_add(l));
        let mut result = if let Some((schema, filter)) = unwrap_table_scan_with_filter(sort_input) {
            eval_streaming_sort(
                schema,
                filter,
                row_columns,
                order_by,
                projections,
                top_n,
                params,
                reader,
                stats,
            )?
        } else {
            eval_sort(
                eval_row_stream(sort_input, reader, params, stats)?,
                row_columns,
                order_by,
                projections,
                top_n,
                params,
                stats,
            )?
        };
        if skip_u > 0 {
            result.rows = result.rows.into_iter().skip(skip_u).collect();
        }
        if let Some(l) = take_u {
            result.rows.truncate(l);
        }
        return Ok(result);
    }
    let result = eval_physical_query(input, reader, params, stats)?;
    apply_limit(result, limit, offset, params)
}

#[allow(clippy::too_many_arguments)]
fn parse_filtered_record<'buf, 'scratch>(
    scratch: &'scratch mut RecordScratch,
    payload: &'buf [u8],
    rowid: i64,
    rowid_alias: Option<usize>,
    row_columns: &[BoundColumn],
    filter: Option<&CompiledFilter<'_>>,
    filter_max_cols: usize,
    all_max_cols: usize,
    params: &[Value],
    decoded_cell: &Cell<u64>,
) -> Result<Option<sqlite_types::BorrowedRecord<'buf, 'scratch>>, EngineError> {
    if let Some(pred) = filter {
        let rec = scratch
            .parse(payload, Some(filter_max_cols))
            .map_err(|e| EngineError::Execution(format!("corrupt record header: {e}")))?;
        let lazy = LazyTableRow::new(rowid, rowid_alias, rec, row_columns, decoded_cell);
        if !pred.is_truthy(row_columns, &lazy, params)? {
            return Ok(None);
        }
        scratch
            .extend_to(payload, Some(all_max_cols))
            .map(Some)
            .map_err(|e| EngineError::Execution(format!("corrupt record header: {e}")))
    } else {
        scratch
            .parse(payload, Some(all_max_cols))
            .map(Some)
            .map_err(|e| EngineError::Execution(format!("corrupt record header: {e}")))
    }
}

fn unwrap_table_scan_with_filter(op: &PhysicalOperator) -> Option<(&TableSchema, Option<&Expr>)> {
    match op {
        PhysicalOperator::TableScan { schema } => Some((schema, None)),
        PhysicalOperator::Filter {
            input, predicate, ..
        } => match input.as_ref() {
            PhysicalOperator::TableScan { schema } => Some((schema, Some(predicate))),
            _ => None,
        },
        _ => None,
    }
}

struct RowidScanPlanRef<'a> {
    schema: &'a TableSchema,
    eq_expr: Option<&'a Expr>,
    range_lower: Option<&'a RangeBoundExpr>,
    range_upper: Option<&'a RangeBoundExpr>,
    reverse: bool,
}

fn unwrap_rowid_scan_with_filter(
    op: &PhysicalOperator,
) -> Option<(RowidScanPlanRef<'_>, Option<&Expr>)> {
    match op {
        PhysicalOperator::RowidScan {
            schema,
            eq_expr,
            range_lower,
            range_upper,
            reverse,
        } => Some((
            RowidScanPlanRef {
                schema,
                eq_expr: eq_expr.as_ref(),
                range_lower: range_lower.as_ref(),
                range_upper: range_upper.as_ref(),
                reverse: *reverse,
            },
            None,
        )),
        PhysicalOperator::Filter {
            input, predicate, ..
        } => match input.as_ref() {
            PhysicalOperator::RowidScan {
                schema,
                eq_expr,
                range_lower,
                range_upper,
                reverse,
            } => Some((
                RowidScanPlanRef {
                    schema,
                    eq_expr: eq_expr.as_ref(),
                    range_lower: range_lower.as_ref(),
                    range_upper: range_upper.as_ref(),
                    reverse: *reverse,
                },
                Some(predicate),
            )),
            _ => None,
        },
        _ => None,
    }
}

enum RowidScanBounds {
    Empty,
    Point(i64),
    Range {
        lower: Option<i64>,
        upper: Option<i64>,
        extra_lower: Option<(Value, bool)>,
        extra_upper: Option<(Value, bool)>,
    },
}

fn eval_rowid_scan_bounds(
    schema: &TableSchema,
    eq_expr: Option<&Expr>,
    range_lower: Option<&RangeBoundExpr>,
    range_upper: Option<&RangeBoundExpr>,
    params: &[Value],
) -> Result<RowidScanBounds, EngineError> {
    let Some(pk_idx) = schema.rowid_alias_index() else {
        return Ok(RowidScanBounds::Range {
            lower: None,
            upper: None,
            extra_lower: None,
            extra_upper: None,
        });
    };
    let aff = schema.columns[pk_idx].affinity;
    if let Some(expr) = eq_expr {
        let raw = eval_expr_with_params(expr, &[], &[], &[], params)?;
        let coerced = apply_value_affinity(aff, raw);
        return Ok(match coerced {
            Value::Integer(rowid) => RowidScanBounds::Point(rowid),
            _ => RowidScanBounds::Empty,
        });
    }

    let mut extra_lower = None;
    let lower = if let Some(b) = range_lower {
        match eval_rowid_bound(&b.expr, aff, true, b.inclusive, params)? {
            RowidBoundEval::Empty => return Ok(RowidScanBounds::Empty),
            RowidBoundEval::Unbounded => {
                let raw = eval_expr_with_params(&b.expr, &[], &[], &[], params)?;
                let coerced = apply_value_affinity(aff, raw);
                if matches!(coerced, Value::Real(_)) {
                    extra_lower = Some((coerced, b.inclusive));
                }
                None
            }
            RowidBoundEval::Inclusive(k) => Some(k),
        }
    } else {
        None
    };

    let mut extra_upper = None;
    let upper = if let Some(b) = range_upper {
        match eval_rowid_bound(&b.expr, aff, false, b.inclusive, params)? {
            RowidBoundEval::Empty => return Ok(RowidScanBounds::Empty),
            RowidBoundEval::Unbounded => {
                let raw = eval_expr_with_params(&b.expr, &[], &[], &[], params)?;
                let coerced = apply_value_affinity(aff, raw);
                if matches!(coerced, Value::Real(_)) {
                    extra_upper = Some((coerced, b.inclusive));
                }
                None
            }
            RowidBoundEval::Inclusive(k) => Some(k),
        }
    } else {
        None
    };

    if let (Some(lo), Some(hi)) = (lower, upper)
        && lo > hi
    {
        return Ok(RowidScanBounds::Empty);
    }

    Ok(RowidScanBounds::Range {
        lower,
        upper,
        extra_lower,
        extra_upper,
    })
}

fn rowid_matches_extra_bounds(
    rowid: i64,
    extra_lower: Option<&(Value, bool)>,
    extra_upper: Option<&(Value, bool)>,
) -> bool {
    let rv = Value::Integer(rowid);
    if let Some((bound, inclusive)) = extra_lower {
        let ord = rv.sqlite_cmp(bound);
        if if *inclusive {
            ord == std::cmp::Ordering::Less
        } else {
            ord != std::cmp::Ordering::Greater
        } {
            return false;
        }
    }
    if let Some((bound, inclusive)) = extra_upper {
        let ord = rv.sqlite_cmp(bound);
        if if *inclusive {
            ord == std::cmp::Ordering::Greater
        } else {
            ord != std::cmp::Ordering::Less
        } {
            return false;
        }
    }
    true
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn eval_streaming_rowid_projection<R: QueryReader>(
    scan: &RowidScanPlanRef<'_>,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    columns: &[ProjectedColumn],
    limit_window: Option<(usize, Option<usize>)>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    let (skip_target, take_limit) = limit_window.unwrap_or((0, None));
    if take_limit == Some(0) {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    }

    let bounds = eval_rowid_scan_bounds(
        scan.schema,
        scan.eq_expr,
        scan.range_lower,
        scan.range_upper,
        params,
    )?;

    match bounds {
        RowidScanBounds::Empty => Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        }),
        RowidScanBounds::Point(rowid) => {
            let Some(cell) =
                reader.lookup_table_row_with_metrics(scan.schema.root_page, rowid, stats)?
            else {
                return Ok(QueryResult {
                    columns: headers,
                    rows: Vec::new(),
                });
            };
            let row = materialize_row(scan.schema, &cell);
            if let Some(pred) = filter {
                let pred_val =
                    eval_bound_expr_with_params(pred, row_columns, &row, &[], &[], params)?;
                if !is_truthy(&pred_val) {
                    return Ok(QueryResult {
                        columns: headers,
                        rows: Vec::new(),
                    });
                }
            }
            if skip_target > 0 {
                return Ok(QueryResult {
                    columns: headers,
                    rows: Vec::new(),
                });
            }
            let mut projected = Vec::with_capacity(columns.len());
            for proj in columns {
                projected.push(eval_bound_expr_with_params(
                    &proj.expr,
                    row_columns,
                    &row,
                    &[],
                    &[],
                    params,
                )?);
            }
            Ok(QueryResult {
                columns: headers,
                rows: vec![projected],
            })
        }
        RowidScanBounds::Range {
            lower,
            upper,
            extra_lower,
            extra_upper,
        } => {
            let rowid_alias = scan.schema.rowid_alias_index();
            let mut filter_needed = vec![false; row_columns.len()];
            if let Some(pred) = filter {
                collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
            }
            let filter_max_cols = max_record_cols_needed(&filter_needed, rowid_alias);

            let mut all_needed = filter_needed;
            for proj in columns {
                collect_expr_required_cols(&proj.expr, row_columns, &mut all_needed)?;
            }
            let all_max_cols = max_record_cols_needed(&all_needed, rowid_alias);

            let mut rows = Vec::new();
            let mut skipped = 0_usize;
            let mut scratch = RecordScratch::new();
            let decoded_cell = Cell::new(0_u64);
            let mut owned_allocs = 0_u64;
            let compiled_filter = filter
                .map(|pred| CompiledFilter::compile(pred, row_columns, params))
                .transpose()?;

            let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
                if !rowid_matches_extra_bounds(rowid, extra_lower.as_ref(), extra_upper.as_ref()) {
                    return Ok(ScanControl::Continue);
                }
                let Some(record) = parse_filtered_record(
                    &mut scratch,
                    payload,
                    rowid,
                    rowid_alias,
                    row_columns,
                    compiled_filter.as_ref(),
                    filter_max_cols,
                    all_max_cols,
                    params,
                    &decoded_cell,
                )?
                else {
                    return Ok(ScanControl::Continue);
                };

                if skipped < skip_target {
                    skipped += 1;
                    return Ok(ScanControl::Continue);
                }

                let lazy =
                    LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
                let mut projected = Vec::with_capacity(columns.len());
                for proj in columns {
                    let val =
                        eval_bound_expr_ref(&proj.expr, row_columns, &lazy, &[], &[], params)?;
                    projected.push(val.into_owned_counted(&mut owned_allocs));
                }
                rows.push(projected);

                if let Some(limit_n) = take_limit
                    && rows.len() >= limit_n
                {
                    return Ok(ScanControl::Stop);
                }
                Ok(ScanControl::Continue)
            };

            reader.visit_table_range_stream_with_metrics(
                scan.schema.root_page,
                lower,
                upper,
                scan.reverse,
                stats,
                &mut on_row,
            )?;
            stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
            stats.owned_values_allocated =
                stats.owned_values_allocated.saturating_add(owned_allocs);
            Ok(QueryResult {
                columns: headers,
                rows,
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_rowid_scan<R: QueryReader>(
    schema: &TableSchema,
    eq_expr: Option<&Expr>,
    range_lower: Option<&RangeBoundExpr>,
    range_upper: Option<&RangeBoundExpr>,
    reverse: bool,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    match eval_rowid_scan_bounds(schema, eq_expr, range_lower, range_upper, params)? {
        RowidScanBounds::Empty => Ok(Vec::new()),
        RowidScanBounds::Point(rowid) => Ok(reader
            .lookup_table_row_with_metrics(schema.root_page, rowid, stats)?
            .map_or_default(|cell| vec![materialize_row(schema, &cell)])),
        RowidScanBounds::Range {
            lower,
            upper,
            extra_lower,
            extra_upper,
        } => {
            let mut rows = Vec::new();
            let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
                if !rowid_matches_extra_bounds(rowid, extra_lower.as_ref(), extra_upper.as_ref()) {
                    return Ok(ScanControl::Continue);
                }
                let decoded = decode_record(payload)
                    .map_err(|err| EngineError::Execution(format!("corrupt record: {err}")))?;
                let cell = TableLeafCell {
                    rowid,
                    values: decoded,
                };
                rows.push(materialize_row(schema, &cell));
                Ok(ScanControl::Continue)
            };
            reader.visit_table_range_stream_with_metrics(
                schema.root_page,
                lower,
                upper,
                reverse,
                stats,
                &mut on_row,
            )?;
            Ok(rows)
        }
    }
}

fn eval_in_probe_keys(
    schema: &TableSchema,
    index: &crate::schema::IndexSchema,
    eq_len: usize,
    in_list: &[Expr],
    reverse: bool,
    params: &[Value],
) -> Result<Vec<Value>, EngineError> {
    let Some(idx_col) = index.columns.get(eq_len) else {
        return Ok(Vec::new());
    };
    let affinity = schema.columns[idx_col.column_index].affinity;
    let collation = idx_col.collation;
    let scan_desc = idx_col.descending ^ reverse;

    let mut keys = Vec::with_capacity(in_list.len());
    for expr in in_list {
        let raw = eval_expr_with_params(expr, &[], &[], &[], params)?;
        if matches!(raw, Value::Null) {
            continue;
        }
        keys.push(apply_value_affinity(affinity, raw));
    }
    keys.sort_by(|a, b| {
        let ord = a.sqlite_cmp_collation(b, collation);
        if scan_desc { ord.reverse() } else { ord }
    });
    keys.dedup_by(|a, b| a.sqlite_cmp_collation(b, collation) == std::cmp::Ordering::Equal);
    Ok(keys)
}

struct IndexScanPlanRef<'a> {
    schema: &'a TableSchema,
    index: &'a crate::schema::IndexSchema,
    eq_prefix: &'a [Expr],
    range_lower: Option<&'a RangeBoundExpr>,
    range_upper: Option<&'a RangeBoundExpr>,
    in_list: Option<&'a [Expr]>,
    reverse: bool,
    covering: bool,
}

fn unwrap_index_scan_with_filter(
    op: &PhysicalOperator,
) -> Option<(IndexScanPlanRef<'_>, Option<&Expr>)> {
    match op {
        PhysicalOperator::IndexRangeScan {
            schema,
            index,
            eq_prefix,
            range_lower,
            range_upper,
            in_list,
            reverse,
            covering,
        } => Some((
            IndexScanPlanRef {
                schema,
                index,
                eq_prefix,
                range_lower: range_lower.as_ref(),
                range_upper: range_upper.as_ref(),
                in_list: in_list.as_deref(),
                reverse: *reverse,
                covering: *covering,
            },
            None,
        )),
        PhysicalOperator::Filter {
            input, predicate, ..
        } => match input.as_ref() {
            PhysicalOperator::IndexRangeScan {
                schema,
                index,
                eq_prefix,
                range_lower,
                range_upper,
                in_list,
                reverse,
                covering,
            } => Some((
                IndexScanPlanRef {
                    schema,
                    index,
                    eq_prefix,
                    range_lower: range_lower.as_ref(),
                    range_upper: range_upper.as_ref(),
                    in_list: in_list.as_deref(),
                    reverse: *reverse,
                    covering: *covering,
                },
                Some(predicate),
            )),
            _ => None,
        },
        _ => None,
    }
}

fn max_index_cols_needed(
    needed: &[bool],
    col_to_index_pos: &[Option<usize>],
    rowid_alias: Option<usize>,
    rowid_pos: usize,
) -> usize {
    let mut max_pos = 0_usize;
    for (col_idx, &flag) in needed.iter().enumerate() {
        if !flag {
            continue;
        }
        if rowid_alias == Some(col_idx) {
            max_pos = max_pos.max(rowid_pos + 1);
        } else if let Some(Some(pos)) = col_to_index_pos.get(col_idx).copied() {
            max_pos = max_pos.max(pos + 1);
        }
    }
    max_pos
}

#[allow(clippy::too_many_arguments)]
fn stream_index_scan_with_in_list<R: QueryReader>(
    scan: &IndexScanPlanRef<'_>,
    specs: &[IndexColumnSpec],
    bounds: &EvalIndexSeekBounds,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
    on_entry: &mut dyn FnMut(&[u8]) -> Result<ScanControl, EngineError>,
) -> Result<(), EngineError> {
    if let Some(list) = scan.in_list {
        let probe_keys = eval_in_probe_keys(
            scan.schema,
            scan.index,
            bounds.eq_vals.len(),
            list,
            scan.reverse,
            params,
        )?;
        if probe_keys.is_empty() {
            return Ok(());
        }
        let mut eq_buf = bounds.eq_vals.clone();
        for key in probe_keys {
            eq_buf.push(key);
            let mut stopped = false;
            let mut wrapped = |payload: &[u8]| -> Result<ScanControl, EngineError> {
                let ctrl = on_entry(payload)?;
                if ctrl == ScanControl::Stop {
                    stopped = true;
                }
                Ok(ctrl)
            };
            reader.visit_index_range_stream_with_metrics(
                IndexSeekRequest {
                    root_page: scan.index.root_page,
                    specs,
                    eq_prefix: &eq_buf,
                    range_lower: None,
                    range_upper: None,
                    reverse: scan.reverse,
                },
                stats,
                &mut wrapped,
            )?;
            eq_buf.pop();
            if stopped {
                break;
            }
        }
        Ok(())
    } else {
        reader.visit_index_range_stream_with_metrics(
            IndexSeekRequest {
                root_page: scan.index.root_page,
                specs,
                eq_prefix: &bounds.eq_vals,
                range_lower: bounds.lower_bound.as_ref(),
                range_upper: bounds.upper_bound.as_ref(),
                reverse: scan.reverse,
            },
            stats,
            on_entry,
        )
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn eval_streaming_index_projection<R: QueryReader>(
    scan: &IndexScanPlanRef<'_>,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    columns: &[ProjectedColumn],
    limit_window: Option<(usize, Option<usize>)>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    let Some(bounds) = eval_index_seek_bounds(
        scan.schema,
        scan.index,
        scan.eq_prefix,
        scan.range_lower,
        scan.range_upper,
        params,
    )?
    else {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    };

    let specs = scan.index.specs();
    let rowid_pos = scan.index.columns.len();
    let (skip_target, take_limit) = limit_window.unwrap_or((0, None));
    if take_limit == Some(0) {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    }

    if scan.covering {
        let rowid_alias = scan.schema.rowid_alias_index();
        let mut col_to_index_pos = vec![None; row_columns.len()];
        for (pos, idx_col) in scan.index.columns.iter().enumerate() {
            if idx_col.column_index < col_to_index_pos.len() {
                col_to_index_pos[idx_col.column_index] = Some(pos);
            }
        }

        let mut filter_needed = vec![false; row_columns.len()];
        if let Some(pred) = filter {
            collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
        }
        let filter_idx_max =
            max_index_cols_needed(&filter_needed, &col_to_index_pos, rowid_alias, rowid_pos);

        let mut all_needed = filter_needed;
        for proj in columns {
            collect_expr_required_cols(&proj.expr, row_columns, &mut all_needed)?;
        }
        let all_idx_max =
            max_index_cols_needed(&all_needed, &col_to_index_pos, rowid_alias, rowid_pos);

        let mut rows = Vec::new();
        let mut skipped = 0_usize;
        let mut scratch = RecordScratch::new();
        let decoded_cell = Cell::new(0_u64);
        let mut owned_allocs = 0_u64;

        let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
            let mut record = scratch
                .parse(
                    payload,
                    Some(if filter.is_some() {
                        filter_idx_max
                    } else {
                        all_idx_max
                    }),
                )
                .map_err(|err| EngineError::Execution(format!("corrupt index record: {err}")))?;
            if let Some(pred) = filter {
                let lazy = LazyIndexRow::new(
                    record,
                    &col_to_index_pos,
                    rowid_alias,
                    rowid_pos,
                    &decoded_cell,
                );
                let pred_val = eval_bound_expr_ref(pred, row_columns, &lazy, &[], &[], params)?;
                if !is_truthy_ref(pred_val.as_ref()) {
                    return Ok(ScanControl::Continue);
                }
                if all_idx_max > filter_idx_max {
                    record = scratch
                        .extend_to(payload, Some(all_idx_max))
                        .map_err(|err| {
                            EngineError::Execution(format!("corrupt index record: {err}"))
                        })?;
                }
            }
            if skipped < skip_target {
                skipped += 1;
                return Ok(ScanControl::Continue);
            }
            let lazy = LazyIndexRow::new(
                record,
                &col_to_index_pos,
                rowid_alias,
                rowid_pos,
                &decoded_cell,
            );
            let mut projected = Vec::with_capacity(columns.len());
            for proj in columns {
                let val = eval_bound_expr_ref(&proj.expr, row_columns, &lazy, &[], &[], params)?;
                projected.push(val.into_owned_counted(&mut owned_allocs));
            }
            rows.push(projected);
            if let Some(limit_n) = take_limit
                && rows.len() >= limit_n
            {
                return Ok(ScanControl::Stop);
            }
            Ok(ScanControl::Continue)
        };

        stream_index_scan_with_in_list(
            scan,
            &specs,
            &bounds,
            params,
            reader,
            stats,
            &mut on_entry,
        )?;
        stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
        stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
        return Ok(QueryResult {
            columns: headers,
            rows,
        });
    }

    let mut rowids = Vec::new();
    let max_rowids = if filter.is_none() {
        take_limit.map(|l| skip_target.saturating_add(l))
    } else {
        None
    };
    let mut scratch = RecordScratch::new();
    let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
        let record = scratch
            .parse(payload, Some(rowid_pos + 1))
            .map_err(|err| EngineError::Execution(format!("corrupt index record: {err}")))?;
        if let Ok(Some(sqlite_types::ValueRef::Integer(rowid))) = record.get_column(rowid_pos) {
            rowids.push(rowid);
            if let Some(cap) = max_rowids
                && rowids.len() >= cap
            {
                return Ok(ScanControl::Stop);
            }
        }
        Ok(ScanControl::Continue)
    };
    stream_index_scan_with_in_list(scan, &specs, &bounds, params, reader, stats, &mut on_entry)?;

    let mut rows = Vec::new();
    let mut skipped = 0_usize;
    for rowid in rowids {
        let Some(cell) =
            reader.lookup_table_row_with_metrics(scan.schema.root_page, rowid, stats)?
        else {
            continue;
        };
        let row = materialize_row(scan.schema, &cell);
        if let Some(pred) = filter {
            let pred_val = eval_bound_expr_with_params(pred, row_columns, &row, &[], &[], params)?;
            if !is_truthy(&pred_val) {
                continue;
            }
        }
        if skipped < skip_target {
            skipped += 1;
            continue;
        }
        let mut projected = Vec::with_capacity(columns.len());
        for proj in columns {
            projected.push(eval_bound_expr_with_params(
                &proj.expr,
                row_columns,
                &row,
                &[],
                &[],
                params,
            )?);
        }
        rows.push(projected);
        if let Some(limit_n) = take_limit
            && rows.len() >= limit_n
        {
            break;
        }
    }
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

#[allow(clippy::too_many_arguments)]
fn eval_streaming_index_aggregate<R: QueryReader>(
    scan: &IndexScanPlanRef<'_>,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    group_by: &[Expr],
    aggregates: &[Expr],
    having: Option<&Expr>,
    projections: &[ProjectedColumn],
    order_by: &[OrderByItem],
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let mut aggregator = StreamingAggregator::new(
        row_columns,
        group_by,
        aggregates,
        having,
        projections,
        order_by,
    )?;
    let Some(bounds) = eval_index_seek_bounds(
        scan.schema,
        scan.index,
        scan.eq_prefix,
        scan.range_lower,
        scan.range_upper,
        params,
    )?
    else {
        return aggregator.finalize(having, projections, order_by, params, stats);
    };

    let rowid_alias = scan.schema.rowid_alias_index();
    let rowid_pos = scan.index.columns.len();
    let mut col_to_index_pos = vec![None; row_columns.len()];
    for (pos, idx_col) in scan.index.columns.iter().enumerate() {
        if idx_col.column_index < col_to_index_pos.len() {
            col_to_index_pos[idx_col.column_index] = Some(pos);
        }
    }

    let mut filter_needed = vec![false; row_columns.len()];
    if let Some(pred) = filter {
        collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
    }
    let filter_idx_max =
        max_index_cols_needed(&filter_needed, &col_to_index_pos, rowid_alias, rowid_pos);

    let agg_needed = compute_aggregate_needed_cols(
        row_columns,
        group_by,
        aggregates,
        having,
        projections,
        order_by,
    )?;
    let mut all_needed = filter_needed;
    for (slot, &flag) in all_needed.iter_mut().zip(&agg_needed) {
        *slot |= flag;
    }
    let all_idx_max = max_index_cols_needed(&all_needed, &col_to_index_pos, rowid_alias, rowid_pos);

    let specs = scan.index.specs();
    let mut scratch = RecordScratch::new();
    let decoded_cell = Cell::new(0_u64);
    let mut owned_allocs = 0_u64;

    let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
        let mut record = scratch
            .parse(
                payload,
                Some(if filter.is_some() {
                    filter_idx_max
                } else {
                    all_idx_max
                }),
            )
            .map_err(|err| EngineError::Execution(format!("corrupt index record: {err}")))?;
        if let Some(pred) = filter {
            let lazy = LazyIndexRow::new(
                record,
                &col_to_index_pos,
                rowid_alias,
                rowid_pos,
                &decoded_cell,
            );
            let pred_val = eval_bound_expr_ref(pred, row_columns, &lazy, &[], &[], params)?;
            if !is_truthy_ref(pred_val.as_ref()) {
                return Ok(ScanControl::Continue);
            }
            if all_idx_max > filter_idx_max {
                record = scratch
                    .extend_to(payload, Some(all_idx_max))
                    .map_err(|err| {
                        EngineError::Execution(format!("corrupt index record: {err}"))
                    })?;
            }
        }
        let lazy = LazyIndexRow::new(
            record,
            &col_to_index_pos,
            rowid_alias,
            rowid_pos,
            &decoded_cell,
        );
        aggregator.step_row(&lazy, params, &mut owned_allocs)?;
        Ok(ScanControl::Continue)
    };

    stream_index_scan_with_in_list(scan, &specs, &bounds, params, reader, stats, &mut on_entry)?;

    stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
    stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
    aggregator.finalize(having, projections, order_by, params, stats)
}

fn expr_has_column_ref(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Function { .. } => false,
        Expr::Column { .. } => true,
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } => expr_has_column_ref(expr),
        Expr::Binary { left, right, .. } => expr_has_column_ref(left) || expr_has_column_ref(right),
        Expr::Between {
            expr, low, high, ..
        } => expr_has_column_ref(expr) || expr_has_column_ref(low) || expr_has_column_ref(high),
        Expr::InList { expr, list, .. } => {
            expr_has_column_ref(expr) || list.iter().any(expr_has_column_ref)
        }
    }
}

fn is_plain_count_all(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Function {
            name,
            wildcard: true,
            distinct: false,
            ..
        } if name.eq_ignore_ascii_case("COUNT")
    )
}

#[allow(clippy::too_many_arguments)]
fn eval_streaming_projection<R: QueryReader>(
    schema: &TableSchema,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    columns: &[ProjectedColumn],
    limit_window: Option<(usize, Option<usize>)>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    let rowid_alias = schema.rowid_alias_index();

    let mut filter_needed = vec![false; row_columns.len()];
    if let Some(pred) = filter {
        collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
    }
    let filter_max_cols = max_record_cols_needed(&filter_needed, rowid_alias);

    let mut all_needed = filter_needed;
    for proj in columns {
        collect_expr_required_cols(&proj.expr, row_columns, &mut all_needed)?;
    }
    let all_max_cols = max_record_cols_needed(&all_needed, rowid_alias);

    let mut rows = Vec::new();
    let mut skipped = 0_usize;
    let (skip_target, take_limit) = limit_window.unwrap_or((0, None));
    let mut scratch = RecordScratch::new();
    let decoded_cell = Cell::new(0_u64);
    let mut owned_allocs = 0_u64;
    let compiled_filter = filter
        .map(|pred| CompiledFilter::compile(pred, row_columns, params))
        .transpose()?;

    let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
        let Some(record) = parse_filtered_record(
            &mut scratch,
            payload,
            rowid,
            rowid_alias,
            row_columns,
            compiled_filter.as_ref(),
            filter_max_cols,
            all_max_cols,
            params,
            &decoded_cell,
        )?
        else {
            return Ok(ScanControl::Continue);
        };

        if skipped < skip_target {
            skipped += 1;
            return Ok(ScanControl::Continue);
        }

        let lazy = LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
        let mut projected = Vec::with_capacity(columns.len());
        for proj in columns {
            let val = eval_bound_expr_ref(&proj.expr, row_columns, &lazy, &[], &[], params)?;
            projected.push(val.into_owned_counted(&mut owned_allocs));
        }
        rows.push(projected);

        if let Some(limit_n) = take_limit
            && rows.len() >= limit_n
        {
            return Ok(ScanControl::Stop);
        }
        Ok(ScanControl::Continue)
    };
    reader.visit_table_stream_with_metrics(schema.root_page, stats, &mut on_row)?;

    stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
    stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

fn collect_cols_with_aliases(
    expr: &Expr,
    row_columns: &[BoundColumn],
    aliases: &[&str],
    needed: &mut [bool],
) -> Result<(), EngineError> {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } => Ok(()),
        Expr::Column { table, name } => {
            if table.is_none() && aliases.iter().any(|a| a.eq_ignore_ascii_case(name)) {
                return Ok(());
            }
            let idx = resolve_bound_column_index(table.as_deref(), name, row_columns)?;
            if let Some(slot) = needed.get_mut(idx) {
                *slot = true;
            }
            Ok(())
        }
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } => {
            collect_cols_with_aliases(expr, row_columns, aliases, needed)
        }
        Expr::Binary { left, right, .. } => {
            collect_cols_with_aliases(left, row_columns, aliases, needed)?;
            collect_cols_with_aliases(right, row_columns, aliases, needed)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_cols_with_aliases(expr, row_columns, aliases, needed)?;
            collect_cols_with_aliases(low, row_columns, aliases, needed)?;
            collect_cols_with_aliases(high, row_columns, aliases, needed)
        }
        Expr::InList { expr, list, .. } => {
            collect_cols_with_aliases(expr, row_columns, aliases, needed)?;
            for item in list {
                collect_cols_with_aliases(item, row_columns, aliases, needed)?;
            }
            Ok(())
        }
        Expr::Function { args, .. } => {
            for arg in args {
                collect_cols_with_aliases(arg, row_columns, aliases, needed)?;
            }
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_streaming_sort<R: QueryReader>(
    schema: &TableSchema,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    order_by: &[OrderByItem],
    projections: &[ProjectedColumn],
    top_n: Option<usize>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = projections.iter().map(|c| c.name.clone()).collect();
    if top_n == Some(0) {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    }
    let collations = resolve_order_by_collations(row_columns, projections, order_by);
    let alias_names: Vec<&str> = projections.iter().map(|p| p.name.as_str()).collect();
    let rowid_alias = schema.rowid_alias_index();

    let mut filter_needed = vec![false; row_columns.len()];
    if let Some(pred) = filter {
        collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
    }
    let filter_max_cols = max_record_cols_needed(&filter_needed, rowid_alias);

    let mut all_needed = filter_needed;
    for proj in projections {
        collect_expr_required_cols(&proj.expr, row_columns, &mut all_needed)?;
    }
    for item in order_by {
        collect_cols_with_aliases(&item.expr, row_columns, &alias_names, &mut all_needed)?;
    }
    let all_max_cols = max_record_cols_needed(&all_needed, rowid_alias);

    let mut entries = Vec::new();
    let mut top_n_collector = top_n.map(|k| TopNCollector::new(k, order_by, &collations));
    let mut scratch = RecordScratch::new();
    let decoded_cell = Cell::new(0_u64);
    let mut owned_allocs = 0_u64;
    let compiled_filter = filter
        .map(|pred| CompiledFilter::compile(pred, row_columns, params))
        .transpose()?;

    let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
        let Some(record) = parse_filtered_record(
            &mut scratch,
            payload,
            rowid,
            rowid_alias,
            row_columns,
            compiled_filter.as_ref(),
            filter_max_cols,
            all_max_cols,
            params,
            &decoded_cell,
        )?
        else {
            return Ok(ScanControl::Continue);
        };

        let lazy = LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
        let mut projected = Vec::with_capacity(projections.len());
        for proj in projections {
            let val = eval_bound_expr_ref(&proj.expr, row_columns, &lazy, &[], &[], params)?;
            projected.push(val.into_owned_counted(&mut owned_allocs));
        }
        let aliases: Vec<(&str, &Value)> = projections
            .iter()
            .zip(&projected)
            .map(|(p, val)| (p.name.as_str(), val))
            .collect();
        let mut sort_keys = Vec::with_capacity(order_by.len());
        for item in order_by {
            let val = eval_bound_expr_ref(&item.expr, row_columns, &lazy, &aliases, &[], params)?;
            sort_keys.push(val.into_owned_counted(&mut owned_allocs));
        }
        if let Some(ref mut collector) = top_n_collector {
            collector.push(projected, sort_keys);
        } else {
            entries.push((projected, sort_keys));
        }
        Ok(ScanControl::Continue)
    };
    reader.visit_table_stream_with_metrics(schema.root_page, stats, &mut on_row)?;

    stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
    stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
    let rows = if let Some(collector) = top_n_collector {
        collector.into_sorted_rows(stats)
    } else {
        sort_entries(&mut entries, order_by, &collations, stats);
        entries.into_iter().map(|(row, _)| row).collect()
    };
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn eval_streaming_aggregate<R: QueryReader>(
    schema: &TableSchema,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    group_by: &[Expr],
    aggregates: &[Expr],
    having: Option<&Expr>,
    projections: &[ProjectedColumn],
    order_by: &[OrderByItem],
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    if filter.is_none()
        && group_by.is_empty()
        && having.is_none()
        && order_by.is_empty()
        && !aggregates.is_empty()
        && aggregates.iter().all(is_plain_count_all)
        && !projections.iter().any(|p| expr_has_column_ref(&p.expr))
    {
        let total = reader.count_table_rows_with_metrics(schema.root_page, stats)?;
        let count_val = Value::Integer(i64::try_from(total).unwrap_or(i64::MAX));
        let bindings: Vec<AggregateBinding<'_>> = aggregates
            .iter()
            .map(|expr| AggregateBinding {
                expr,
                value: &count_val,
            })
            .collect();
        let headers: Vec<String> = projections.iter().map(|c| c.name.clone()).collect();
        let mut row = Vec::with_capacity(projections.len());
        for proj in projections {
            row.push(eval_bound_expr_with_params(
                &proj.expr,
                row_columns,
                &[],
                &[],
                &bindings,
                params,
            )?);
        }
        return Ok(QueryResult {
            columns: headers,
            rows: vec![row],
        });
    }

    let rowid_alias = schema.rowid_alias_index();
    let mut filter_needed = vec![false; row_columns.len()];
    if let Some(pred) = filter {
        collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
    }
    let filter_max_cols = max_record_cols_needed(&filter_needed, rowid_alias);

    let agg_needed = compute_aggregate_needed_cols(
        row_columns,
        group_by,
        aggregates,
        having,
        projections,
        order_by,
    )?;
    let mut all_needed = filter_needed;
    for (slot, &flag) in all_needed.iter_mut().zip(&agg_needed) {
        *slot |= flag;
    }
    let all_max_cols = max_record_cols_needed(&all_needed, rowid_alias);

    let mut aggregator = StreamingAggregator::new(
        row_columns,
        group_by,
        aggregates,
        having,
        projections,
        order_by,
    )?;
    let mut scratch = RecordScratch::new();
    let decoded_cell = Cell::new(0_u64);
    let mut owned_allocs = 0_u64;
    let compiled_filter = filter
        .map(|pred| CompiledFilter::compile(pred, row_columns, params))
        .transpose()?;

    if let Some(agg_col) = aggregator.single_scalar_column()
        && compiled_filter
            .as_ref()
            .is_none_or(|cf| cf.single_col_index() == Some(agg_col))
    {
        let default_val = row_columns
            .get(agg_col)
            .map_or(sqlite_types::ValueRef::Null, |bc| {
                bc.column.default_value.as_ref()
            });
        let mut decoded_count = 0_u64;
        let filter_ref = compiled_filter.as_ref();
        let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
            let val = if rowid_alias == Some(agg_col) {
                sqlite_types::ValueRef::Integer(rowid)
            } else {
                decoded_count = decoded_count.saturating_add(1);
                match sqlite_types::read_single_column_ref(payload, agg_col)
                    .map_err(|e| EngineError::Execution(format!("corrupt record header: {e}")))?
                {
                    Some(v) => v,
                    None => default_val,
                }
            };
            if let Some(cf) = filter_ref
                && !cf.is_truthy_col_val(val)
            {
                return Ok(ScanControl::Continue);
            }
            aggregator.step_scalar_single_col(val, &mut owned_allocs);
            Ok(ScanControl::Continue)
        };
        reader.visit_table_stream_with_metrics(schema.root_page, stats, &mut on_row)?;
        stats.values_decoded = stats.values_decoded.saturating_add(decoded_count);
        stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
        return aggregator.finalize(having, projections, order_by, params, stats);
    }

    let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
        let Some(record) = parse_filtered_record(
            &mut scratch,
            payload,
            rowid,
            rowid_alias,
            row_columns,
            compiled_filter.as_ref(),
            filter_max_cols,
            all_max_cols,
            params,
            &decoded_cell,
        )?
        else {
            return Ok(ScanControl::Continue);
        };

        let lazy = LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
        aggregator.step_row(&lazy, params, &mut owned_allocs)?;
        Ok(ScanControl::Continue)
    };
    reader.visit_table_stream_with_metrics(schema.root_page, stats, &mut on_row)?;

    stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
    stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
    aggregator.finalize(having, projections, order_by, params, stats)
}

fn apply_limit(
    mut result: QueryResult,
    limit: &Expr,
    offset: Option<&Expr>,
    params: &[Value],
) -> Result<QueryResult, EngineError> {
    let skip = match offset {
        Some(expr) => eval_limit_int(expr, "OFFSET", params)?.max(0),
        None => 0,
    };
    let take_limit = eval_limit_int(limit, "LIMIT", params)?;
    let skip_usize = usize::try_from(skip).unwrap_or(usize::MAX);
    let mut iter = result.rows.into_iter().skip(skip_usize);
    result.rows = if take_limit < 0 {
        iter.collect()
    } else {
        let count = usize::try_from(take_limit).unwrap_or(usize::MAX);
        iter.by_ref().take(count).collect()
    };
    Ok(result)
}

fn eval_projection(
    source_rows: Vec<Vec<Value>>,
    row_columns: &[BoundColumn],
    columns: &[crate::planner::ProjectedColumn],
    params: &[Value],
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    let mut rows = Vec::with_capacity(source_rows.len());
    for row in source_rows {
        let mut projected = Vec::with_capacity(columns.len());
        for proj in columns {
            projected.push(eval_bound_expr_with_params(
                &proj.expr,
                row_columns,
                &row,
                &[],
                &[],
                params,
            )?);
        }
        rows.push(projected);
    }
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

fn eval_sort(
    source_rows: Vec<Vec<Value>>,
    row_columns: &[BoundColumn],
    order_by: &[crate::sql::OrderByItem],
    projections: &[crate::planner::ProjectedColumn],
    top_n: Option<usize>,
    params: &[Value],
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = projections.iter().map(|c| c.name.clone()).collect();
    if top_n == Some(0) {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    }
    let collations = resolve_order_by_collations(row_columns, projections, order_by);
    let mut entries = if top_n.is_none() {
        Vec::with_capacity(source_rows.len())
    } else {
        Vec::new()
    };
    let mut top_n_collector = top_n.map(|k| TopNCollector::new(k, order_by, &collations));

    for row in source_rows {
        let mut projected = Vec::with_capacity(projections.len());
        for proj in projections {
            projected.push(eval_bound_expr_with_params(
                &proj.expr,
                row_columns,
                &row,
                &[],
                &[],
                params,
            )?);
        }
        let aliases: Vec<(&str, &Value)> = projections
            .iter()
            .zip(&projected)
            .map(|(p, val)| (p.name.as_str(), val))
            .collect();
        let mut sort_keys = Vec::with_capacity(order_by.len());
        for item in order_by {
            sort_keys.push(eval_bound_expr_with_params(
                &item.expr,
                row_columns,
                &row,
                &aliases,
                &[],
                params,
            )?);
        }
        if let Some(ref mut collector) = top_n_collector {
            collector.push(projected, sort_keys);
        } else {
            entries.push((projected, sort_keys));
        }
    }

    let rows = if let Some(collector) = top_n_collector {
        collector.into_sorted_rows(stats)
    } else {
        sort_entries(&mut entries, order_by, &collations, stats);
        entries.into_iter().map(|(row, _)| row).collect()
    };
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

#[allow(clippy::too_many_lines)]
fn eval_row_stream<R: QueryReader>(
    op: &PhysicalOperator,
    reader: &mut R,
    params: &[Value],
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    match op {
        PhysicalOperator::ConstantRow => Ok(vec![Vec::new()]),
        PhysicalOperator::TableScan { schema } => {
            let cells = reader.read_table_with_metrics(schema.root_page, stats)?;
            stats.rows_materialized = stats
                .rows_materialized
                .saturating_add(u64::try_from(cells.len()).unwrap_or(u64::MAX));
            for cell in &cells {
                stats.values_decoded = stats
                    .values_decoded
                    .saturating_add(u64::try_from(cell.values.len()).unwrap_or(u64::MAX));
                for v in &cell.values {
                    if matches!(v, Value::Text(_) | Value::Blob(_)) {
                        stats.owned_values_allocated =
                            stats.owned_values_allocated.saturating_add(1);
                    }
                }
            }
            Ok(cells
                .into_iter()
                .map(|cell| materialize_row_owned(schema, cell))
                .collect())
        }
        PhysicalOperator::RowidScan {
            schema,
            eq_expr,
            range_lower,
            range_upper,
            reverse,
        } => eval_rowid_scan(
            schema,
            eq_expr.as_ref(),
            range_lower.as_ref(),
            range_upper.as_ref(),
            *reverse,
            params,
            reader,
            stats,
        ),
        PhysicalOperator::IndexRangeScan {
            schema,
            index,
            eq_prefix,
            range_lower,
            range_upper,
            in_list,
            reverse,
            covering,
        } => eval_index_range_scan(
            schema,
            index,
            eq_prefix,
            range_lower.as_ref(),
            range_upper.as_ref(),
            in_list.as_deref(),
            *reverse,
            *covering,
            params,
            reader,
            stats,
        ),
        PhysicalOperator::NestedLoopJoin {
            left,
            right,
            join_type,
            left_columns,
            right_columns,
            on,
        } => eval_nested_loop_join(
            left,
            right,
            *join_type,
            left_columns,
            right_columns,
            on.as_ref(),
            params,
            reader,
            stats,
        ),
        PhysicalOperator::IndexNestedLoopJoin {
            left,
            left_columns,
            right_schema,
            right_index,
            right_columns,
            join_type,
            lookup_keys,
            covering,
            residual_on,
            ..
        } => eval_index_nested_loop_join(
            left,
            left_columns,
            right_schema,
            right_index.as_ref(),
            right_columns,
            *join_type,
            lookup_keys,
            *covering,
            residual_on.as_ref(),
            params,
            reader,
            stats,
        ),
        PhysicalOperator::HashJoin {
            left,
            right,
            join_type,
            left_columns,
            right_columns,
            hash_keys,
            residual_on,
        } => eval_hash_join(
            left,
            right,
            *join_type,
            left_columns,
            right_columns,
            hash_keys,
            residual_on.as_ref(),
            params,
            reader,
            stats,
        ),
        PhysicalOperator::Filter {
            input,
            row_columns,
            predicate,
        } => {
            let mut rows = eval_row_stream(input, reader, params, stats)?;
            let mut write_idx = 0usize;
            for read_idx in 0..rows.len() {
                let cond = eval_bound_expr_with_params(
                    predicate,
                    row_columns,
                    &rows[read_idx],
                    &[],
                    &[],
                    params,
                )?;
                if is_truthy(&cond) {
                    if write_idx != read_idx {
                        rows.swap(write_idx, read_idx);
                    }
                    write_idx += 1;
                }
            }
            rows.truncate(write_idx);
            Ok(rows)
        }
        other => Err(EngineError::Execution(format!(
            "unexpected operator in row stream: {other:?}"
        ))),
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_nested_loop_join<R: QueryReader>(
    left: &PhysicalOperator,
    right: &PhysicalOperator,
    join_type: JoinType,
    left_columns: &[BoundColumn],
    right_columns: &[BoundColumn],
    on: Option<&Expr>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    let left_rows = eval_row_stream(left, reader, params, stats)?;
    let right_rows = eval_row_stream(right, reader, params, stats)?;
    let mut joined_cols = left_columns.to_vec();
    joined_cols.extend(right_columns.iter().cloned());

    let mut out = Vec::new();
    for lrow in &left_rows {
        let mut matched = false;
        for rrow in &right_rows {
            let mut combined = Vec::with_capacity(lrow.len() + rrow.len());
            combined.extend_from_slice(lrow);
            combined.extend_from_slice(rrow);

            let ok = match on {
                Some(pred) => is_truthy(&eval_bound_expr_with_params(
                    pred,
                    &joined_cols,
                    &combined,
                    &[],
                    &[],
                    params,
                )?),
                None => true,
            };
            if ok {
                out.push(combined);
                matched = true;
            }
        }
        if join_type == JoinType::Left && !matched {
            let mut combined = Vec::with_capacity(lrow.len() + right_columns.len());
            combined.extend_from_slice(lrow);
            combined.resize(lrow.len() + right_columns.len(), Value::Null);
            out.push(combined);
        }
    }
    Ok(out)
}

struct HashBuildEntry {
    row_idx: usize,
    keys: Vec<Value>,
    next: Option<usize>,
}

#[allow(clippy::too_many_arguments)]
fn eval_hash_join<R: QueryReader>(
    left: &PhysicalOperator,
    right: &PhysicalOperator,
    join_type: JoinType,
    left_columns: &[BoundColumn],
    right_columns: &[BoundColumn],
    hash_keys: &[HashJoinKey],
    residual_on: Option<&Expr>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    let left_rows = eval_row_stream(left, reader, params, stats)?;
    let right_rows = eval_row_stream(right, reader, params, stats)?;
    let mut joined_cols = left_columns.to_vec();
    joined_cols.extend(right_columns.iter().cloned());

    let side_affs: Vec<(Option<Affinity>, Option<Affinity>)> = hash_keys
        .iter()
        .map(|hk| comparison_side_affinities(hk.left_affinity, hk.right_affinity))
        .collect();

    let mut heads: HashMap<u64, usize> = HashMap::with_capacity(right_rows.len());
    let mut entries: Vec<HashBuildEntry> = Vec::with_capacity(right_rows.len());

    for (row_idx, rrow) in right_rows.iter().enumerate() {
        let mut keys = Vec::with_capacity(hash_keys.len());
        let mut has_null = false;
        for (k, hk) in hash_keys.iter().enumerate() {
            let raw =
                eval_bound_expr_with_params(&hk.right_expr, right_columns, rrow, &[], &[], params)?;
            let val = apply_optional_value_affinity(side_affs[k].1, raw);
            if matches!(val, Value::Null) {
                has_null = true;
                break;
            }
            keys.push(val);
        }
        if has_null {
            continue;
        }
        let hash = hash_join_keys(&keys, hash_keys);
        let entry_idx = entries.len();
        let prev = heads.insert(hash, entry_idx);
        entries.push(HashBuildEntry {
            row_idx,
            keys,
            next: prev,
        });
    }

    let mut out = Vec::new();
    let mut probe_keys = Vec::with_capacity(hash_keys.len());
    let mut combined_buf = Vec::new();

    for lrow in &left_rows {
        probe_keys.clear();
        let mut has_null = false;
        for (k, hk) in hash_keys.iter().enumerate() {
            let raw =
                eval_bound_expr_with_params(&hk.left_expr, left_columns, lrow, &[], &[], params)?;
            let val = apply_optional_value_affinity(side_affs[k].0, raw);
            if matches!(val, Value::Null) {
                has_null = true;
                break;
            }
            probe_keys.push(val);
        }

        if has_null {
            if join_type == JoinType::Left {
                let mut combined = Vec::with_capacity(lrow.len() + right_columns.len());
                combined.extend_from_slice(lrow);
                combined.resize(lrow.len() + right_columns.len(), Value::Null);
                out.push(combined);
            }
            continue;
        }

        let hash = hash_join_keys(&probe_keys, hash_keys);
        let mut matched = false;
        let mut cur = heads.get(&hash).copied();
        while let Some(entry_idx) = cur {
            let entry = &entries[entry_idx];
            if keys_equal_collated(&probe_keys, &entry.keys, hash_keys) {
                let rrow = &right_rows[entry.row_idx];
                combined_buf.clear();
                combined_buf.extend_from_slice(lrow);
                combined_buf.extend_from_slice(rrow);
                let ok = match residual_on {
                    Some(pred) => is_truthy(&eval_bound_expr_with_params(
                        pred,
                        &joined_cols,
                        &combined_buf,
                        &[],
                        &[],
                        params,
                    )?),
                    None => true,
                };
                if ok {
                    out.push(combined_buf.clone());
                    matched = true;
                }
            }
            cur = entry.next;
        }

        if join_type == JoinType::Left && !matched {
            let mut combined = Vec::with_capacity(lrow.len() + right_columns.len());
            combined.extend_from_slice(lrow);
            combined.resize(lrow.len() + right_columns.len(), Value::Null);
            out.push(combined);
        }
    }

    Ok(out)
}

fn keys_equal_collated(lhs: &[Value], rhs: &[Value], specs: &[HashJoinKey]) -> bool {
    lhs.iter()
        .zip(rhs.iter())
        .zip(specs.iter())
        .all(|((l, r), spec)| {
            l.as_ref().sqlite_cmp_collation(r.as_ref(), spec.collation) == std::cmp::Ordering::Equal
        })
}

fn hash_join_keys(keys: &[Value], specs: &[HashJoinKey]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mix = |h: &mut u64, byte: u8| {
        *h ^= u64::from(byte);
        *h = h.wrapping_mul(0x0100_0000_01b3);
    };
    let mix_u64 = |h: &mut u64, v: u64| {
        for b in v.to_le_bytes() {
            mix(h, b);
        }
    };
    for (val, spec) in keys.iter().zip(specs) {
        match val {
            Value::Null => mix(&mut h, 0),
            Value::Integer(i) => {
                mix(&mut h, 1);
                mix_u64(&mut h, i.cast_unsigned());
            }
            Value::Real(f) => {
                if f.is_finite()
                    && f.fract() == 0.0
                    && *f >= -9_223_372_036_854_775_808.0_f64
                    && *f < 9_223_372_036_854_775_808.0_f64
                {
                    #[allow(clippy::cast_possible_truncation)]
                    let i = *f as i64;
                    mix(&mut h, 1);
                    mix_u64(&mut h, i.cast_unsigned());
                } else if f.is_nan() {
                    mix(&mut h, 0);
                } else {
                    mix(&mut h, 2);
                    let bits = if *f == 0.0 {
                        0.0_f64.to_bits()
                    } else {
                        f.to_bits()
                    };
                    mix_u64(&mut h, bits);
                }
            }
            Value::Text(s) => {
                mix(&mut h, 3);
                let bytes = match spec.collation {
                    sqlite_types::Collation::Rtrim => s.trim_end_matches(' ').as_bytes(),
                    _ => s.as_bytes(),
                };
                mix_u64(&mut h, bytes.len() as u64);
                match spec.collation {
                    sqlite_types::Collation::NoCase => {
                        for &b in bytes {
                            mix(&mut h, b.to_ascii_lowercase());
                        }
                    }
                    sqlite_types::Collation::Binary | sqlite_types::Collation::Rtrim => {
                        for &b in bytes {
                            mix(&mut h, b);
                        }
                    }
                }
            }
            Value::Blob(b) => {
                mix(&mut h, 4);
                mix_u64(&mut h, b.len() as u64);
                for &byte in b {
                    mix(&mut h, byte);
                }
            }
        }
    }
    h
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn eval_index_nested_loop_join<R: QueryReader>(
    left: &PhysicalOperator,
    left_columns: &[BoundColumn],
    right_schema: &TableSchema,
    right_index: Option<&crate::schema::IndexSchema>,
    right_columns: &[BoundColumn],
    join_type: JoinType,
    lookup_keys: &[(Expr, usize)],
    covering: bool,
    residual_on: Option<&Expr>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    let mut out = Vec::new();
    for_each_index_nested_loop_match(
        left,
        left_columns,
        right_schema,
        right_index,
        right_columns,
        join_type,
        lookup_keys,
        covering,
        residual_on,
        params,
        reader,
        stats,
        &mut |combined| {
            out.push(combined.to_vec());
            Ok(())
        },
    )?;
    Ok(out)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn eval_streaming_index_join_aggregate<R: QueryReader>(
    left: &PhysicalOperator,
    left_columns: &[BoundColumn],
    right_schema: &TableSchema,
    right_index: Option<&crate::schema::IndexSchema>,
    right_columns: &[BoundColumn],
    join_type: JoinType,
    lookup_keys: &[(Expr, usize)],
    covering: bool,
    residual_on: Option<&Expr>,
    row_columns: &[BoundColumn],
    group_by: &[Expr],
    aggregates: &[Expr],
    having: Option<&Expr>,
    projections: &[ProjectedColumn],
    order_by: &[OrderByItem],
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    if group_by.is_empty()
        && having.is_none()
        && order_by.is_empty()
        && !aggregates.is_empty()
        && aggregates.iter().all(is_plain_count_all)
        && !projections.iter().any(|p| expr_has_column_ref(&p.expr))
        && join_type == JoinType::Inner
        && residual_on.is_none()
    {
        let left_rows = eval_row_stream(left, reader, params, stats)?;
        let mut probe_vals = Vec::with_capacity(lookup_keys.len());
        let specs = right_index.map(crate::schema::IndexSchema::specs);
        let mut total = 0_u64;

        for lrow in &left_rows {
            probe_vals.clear();
            let mut has_null = false;
            for (outer_expr, right_col_idx) in lookup_keys {
                let raw =
                    eval_bound_expr_with_params(outer_expr, left_columns, lrow, &[], &[], params)?;
                if matches!(raw, Value::Null) {
                    has_null = true;
                    break;
                }
                let aff = right_schema.columns[*right_col_idx].affinity;
                probe_vals.push(apply_value_affinity(aff, raw));
            }
            if has_null {
                continue;
            }
            match (right_index, specs.as_deref()) {
                (Some(index), Some(specs)) => {
                    let mut on_entry = |_payload: &[u8]| -> Result<ScanControl, EngineError> {
                        total = total.saturating_add(1);
                        Ok(ScanControl::Continue)
                    };
                    reader.visit_index_range_stream_with_metrics(
                        IndexSeekRequest {
                            root_page: index.root_page,
                            specs,
                            eq_prefix: &probe_vals,
                            range_lower: None,
                            range_upper: None,
                            reverse: false,
                        },
                        stats,
                        &mut on_entry,
                    )?;
                }
                _ => {
                    if let Some(Value::Integer(rowid)) = probe_vals.first()
                        && reader
                            .lookup_table_row_with_metrics(right_schema.root_page, *rowid, stats)?
                            .is_some()
                    {
                        total = total.saturating_add(1);
                    }
                }
            }
        }

        let count_val = Value::Integer(i64::try_from(total).unwrap_or(i64::MAX));
        let bindings: Vec<AggregateBinding<'_>> = aggregates
            .iter()
            .map(|expr| AggregateBinding {
                expr,
                value: &count_val,
            })
            .collect();
        let headers: Vec<String> = projections.iter().map(|c| c.name.clone()).collect();
        let mut row = Vec::with_capacity(projections.len());
        for proj in projections {
            row.push(eval_bound_expr_with_params(
                &proj.expr,
                row_columns,
                &[],
                &[],
                &bindings,
                params,
            )?);
        }
        return Ok(QueryResult {
            columns: headers,
            rows: vec![row],
        });
    }

    let mut aggregator = StreamingAggregator::new(
        row_columns,
        group_by,
        aggregates,
        having,
        projections,
        order_by,
    )?;
    let mut owned_allocs = 0_u64;
    for_each_index_nested_loop_match(
        left,
        left_columns,
        right_schema,
        right_index,
        right_columns,
        join_type,
        lookup_keys,
        covering,
        residual_on,
        params,
        reader,
        stats,
        &mut |combined| aggregator.step_row(&combined, params, &mut owned_allocs),
    )?;
    stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
    aggregator.finalize(having, projections, order_by, params, stats)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn for_each_index_nested_loop_match<R: QueryReader, F>(
    left: &PhysicalOperator,
    left_columns: &[BoundColumn],
    right_schema: &TableSchema,
    right_index: Option<&crate::schema::IndexSchema>,
    right_columns: &[BoundColumn],
    join_type: JoinType,
    lookup_keys: &[(Expr, usize)],
    covering: bool,
    residual_on: Option<&Expr>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
    on_match: &mut F,
) -> Result<(), EngineError>
where
    F: FnMut(&[Value]) -> Result<(), EngineError>,
{
    let left_rows = eval_row_stream(left, reader, params, stats)?;
    let mut joined_cols = left_columns.to_vec();
    joined_cols.extend(right_columns.iter().cloned());

    let specs = right_index.map(crate::schema::IndexSchema::specs);
    let mut probe_vals = Vec::with_capacity(lookup_keys.len());
    let mut matched_rowids = Vec::new();
    let mut index_scratch = RecordScratch::new();
    let mut rrow_buf = Vec::with_capacity(right_schema.columns.len());
    let mut combined_buf = Vec::new();
    let rowid_alias = right_schema.rowid_alias_index();

    for lrow in &left_rows {
        probe_vals.clear();
        let mut has_null = false;
        for (outer_expr, right_col_idx) in lookup_keys {
            let raw =
                eval_bound_expr_with_params(outer_expr, left_columns, lrow, &[], &[], params)?;
            if matches!(raw, Value::Null) {
                has_null = true;
                break;
            }
            let aff = right_schema.columns[*right_col_idx].affinity;
            probe_vals.push(apply_value_affinity(aff, raw));
        }

        let mut matched = false;
        if !has_null {
            match (right_index, specs.as_deref()) {
                (Some(index), Some(specs)) if covering => {
                    let rowid_pos = index.columns.len();
                    let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
                        let rec = index_scratch.parse(payload, None).map_err(|e| {
                            EngineError::Execution(format!("corrupt index record: {e}"))
                        })?;
                        rrow_buf.clear();
                        rrow_buf.resize(right_schema.columns.len(), Value::Null);
                        for (pos, idx_col) in index.columns.iter().enumerate() {
                            if let Some(vr) = rec.get_column(pos).map_err(|e| {
                                EngineError::Execution(format!("corrupt index column: {e}"))
                            })? {
                                rrow_buf[idx_col.column_index] = vr.to_owned();
                            }
                        }
                        if let Some(alias_idx) = rowid_alias
                            && let Some(sqlite_types::ValueRef::Integer(rowid)) =
                                rec.get_column(rowid_pos).map_err(|e| {
                                    EngineError::Execution(format!("corrupt index rowid: {e}"))
                                })?
                        {
                            rrow_buf[alias_idx] = Value::Integer(rowid);
                        }
                        combined_buf.clear();
                        combined_buf.extend_from_slice(lrow);
                        combined_buf.extend_from_slice(&rrow_buf);
                        let ok = match residual_on {
                            Some(pred) => is_truthy(&eval_bound_expr_with_params(
                                pred,
                                &joined_cols,
                                &combined_buf,
                                &[],
                                &[],
                                params,
                            )?),
                            None => true,
                        };
                        if ok {
                            matched = true;
                            on_match(&combined_buf)?;
                        }
                        Ok(ScanControl::Continue)
                    };
                    reader.visit_index_range_stream_with_metrics(
                        IndexSeekRequest {
                            root_page: index.root_page,
                            specs,
                            eq_prefix: &probe_vals,
                            range_lower: None,
                            range_upper: None,
                            reverse: false,
                        },
                        stats,
                        &mut on_entry,
                    )?;
                }
                (Some(index), Some(specs)) => {
                    matched_rowids.clear();
                    let rowid_pos = index.columns.len();
                    let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
                        let rec = index_scratch.parse(payload, None).map_err(|e| {
                            EngineError::Execution(format!("corrupt index record: {e}"))
                        })?;
                        if let Some(sqlite_types::ValueRef::Integer(rowid)) =
                            rec.get_column(rowid_pos).map_err(|e| {
                                EngineError::Execution(format!("corrupt index rowid: {e}"))
                            })?
                        {
                            matched_rowids.push(rowid);
                        }
                        Ok(ScanControl::Continue)
                    };
                    reader.visit_index_range_stream_with_metrics(
                        IndexSeekRequest {
                            root_page: index.root_page,
                            specs,
                            eq_prefix: &probe_vals,
                            range_lower: None,
                            range_upper: None,
                            reverse: false,
                        },
                        stats,
                        &mut on_entry,
                    )?;
                    for &rowid in &matched_rowids {
                        if let Some(cell) = reader.lookup_table_row_with_metrics(
                            right_schema.root_page,
                            rowid,
                            stats,
                        )? {
                            let rrow = materialize_row(right_schema, &cell);
                            combined_buf.clear();
                            combined_buf.extend_from_slice(lrow);
                            combined_buf.extend_from_slice(&rrow);
                            let ok = match residual_on {
                                Some(pred) => is_truthy(&eval_bound_expr_with_params(
                                    pred,
                                    &joined_cols,
                                    &combined_buf,
                                    &[],
                                    &[],
                                    params,
                                )?),
                                None => true,
                            };
                            if ok {
                                matched = true;
                                on_match(&combined_buf)?;
                            }
                        }
                    }
                }
                _ => {
                    if let Some(Value::Integer(rowid)) = probe_vals.first()
                        && let Some(cell) = reader.lookup_table_row_with_metrics(
                            right_schema.root_page,
                            *rowid,
                            stats,
                        )?
                    {
                        let rrow = materialize_row(right_schema, &cell);
                        combined_buf.clear();
                        combined_buf.extend_from_slice(lrow);
                        combined_buf.extend_from_slice(&rrow);
                        let ok = match residual_on {
                            Some(pred) => is_truthy(&eval_bound_expr_with_params(
                                pred,
                                &joined_cols,
                                &combined_buf,
                                &[],
                                &[],
                                params,
                            )?),
                            None => true,
                        };
                        if ok {
                            matched = true;
                            on_match(&combined_buf)?;
                        }
                    }
                }
            }
        }

        if join_type == JoinType::Left && !matched {
            combined_buf.clear();
            combined_buf.extend_from_slice(lrow);
            combined_buf.resize(lrow.len() + right_columns.len(), Value::Null);
            on_match(&combined_buf)?;
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn eval_index_range_scan<R: QueryReader>(
    schema: &TableSchema,
    index: &crate::schema::IndexSchema,
    eq_prefix: &[Expr],
    range_lower: Option<&RangeBoundExpr>,
    range_upper: Option<&RangeBoundExpr>,
    in_list: Option<&[Expr]>,
    reverse: bool,
    covering: bool,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    let Some(bounds) =
        eval_index_seek_bounds(schema, index, eq_prefix, range_lower, range_upper, params)?
    else {
        return Ok(Vec::new());
    };

    let specs = index.specs();
    let entries = if let Some(list) = in_list {
        let probe_keys =
            eval_in_probe_keys(schema, index, bounds.eq_vals.len(), list, reverse, params)?;
        if probe_keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut all_entries = Vec::new();
        let mut eq_buf = bounds.eq_vals.clone();
        for key in probe_keys {
            eq_buf.push(key);
            let part = reader.seek_index_range_with_metrics(
                IndexSeekRequest {
                    root_page: index.root_page,
                    specs: &specs,
                    eq_prefix: &eq_buf,
                    range_lower: None,
                    range_upper: None,
                    reverse,
                },
                stats,
            )?;
            all_entries.extend(part);
            eq_buf.pop();
        }
        all_entries
    } else {
        reader.seek_index_range_with_metrics(
            IndexSeekRequest {
                root_page: index.root_page,
                specs: &specs,
                eq_prefix: &bounds.eq_vals,
                range_lower: bounds.lower_bound.as_ref(),
                range_upper: bounds.upper_bound.as_ref(),
                reverse,
            },
            stats,
        )?
    };

    let mut rows = Vec::with_capacity(entries.len());
    for entry in entries {
        if let Some(row) = materialize_index_entry(schema, index, &entry, covering, reader, stats)?
        {
            rows.push(row);
        }
    }
    Ok(rows)
}

fn materialize_index_entry<R: QueryReader>(
    schema: &TableSchema,
    index: &crate::schema::IndexSchema,
    entry: &[Value],
    covering: bool,
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Option<Vec<Value>>, EngineError> {
    if covering {
        let mut row = vec![Value::Null; schema.columns.len()];
        for (pos, idx_col) in index.columns.iter().enumerate() {
            if let Some(val) = entry.get(pos) {
                row[idx_col.column_index] = val.clone();
            }
        }
        if let Some(alias_idx) = schema.rowid_alias_index()
            && let Some(Value::Integer(rowid)) = entry.last()
        {
            row[alias_idx] = Value::Integer(*rowid);
        }
        Ok(Some(row))
    } else if let Some(Value::Integer(rowid)) = entry.last() {
        Ok(reader
            .lookup_table_row_with_metrics(schema.root_page, *rowid, stats)?
            .map(|cell| materialize_row(schema, &cell)))
    } else {
        Ok(None)
    }
}

fn eval_limit_int(expr: &Expr, clause: &str, params: &[Value]) -> Result<i64, EngineError> {
    match eval_expr_with_params(expr, &[], &[], &[], params)? {
        Value::Integer(n) => Ok(n),
        Value::Text(s) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| EngineError::Execution(format!("datatype mismatch in {clause} clause"))),
        _ => Err(EngineError::Execution(format!(
            "datatype mismatch in {clause} clause"
        ))),
    }
}
