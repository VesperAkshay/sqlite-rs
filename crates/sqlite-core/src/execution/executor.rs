//! Top-level SQL execution engine integrating parser, catalog, planners, and transactions.

use std::cell::Cell;
use std::collections::{BTreeSet, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use sqlite_journal::{FileJournalStore, JournalStore, MemoryJournalStore};
use sqlite_pager::{BtreeMutation, BtreeScanMetrics, CacheStats, Pager, PagerStreamError};
use sqlite_storage::{
    DatabaseFile, LockableStore, MemoryPageStore, PageId, PageSize, PageStore, WritablePageStore,
};
use sqlite_types::{
    Affinity, Collation, IndexColumnSpec, IndexRangeBound, RecordScratch, ScanControl,
    TableLeafCell, Value, decode_record,
};

use crate::execution::aggregate::{
    SqliteGroupKey, StreamingAggregator, TopNCollector, compare_sort_keys,
    compute_aggregate_needed_cols, deduplicate_rows, eval_aggregate_with_sq,
    resolve_order_by_collations, sort_entries,
};
use crate::execution::expression::{
    AggregateBinding, CompiledFilter, LazyIndexRow, LazyTableRow, OuterFrame, SubqueryDriver,
    SubqueryEnv, check_constraint_passes, collect_expr_required_cols, eval_bound_expr_ref,
    eval_bound_expr_ref_with_sq, eval_bound_expr_with_params, eval_bound_expr_with_sq,
    eval_expr_with_params, is_truthy, is_truthy_ref, max_record_cols_needed,
    resolve_bound_column_index, with_session_counters,
};
use crate::execution::pragma::{
    busy_timeout_query_result, execute_read_pragma, execute_write_pragma, is_mutating_pragma,
    journal_mode_query_result, parse_busy_timeout_arg, parse_journal_mode_name,
    parse_synchronous_mode_arg, parse_wal_autocheckpoint_arg, parse_wal_checkpoint_mode_arg,
    validate_pragma_schema, wal_autocheckpoint_query_result, wal_checkpoint_query_result,
};
use crate::execution::prepared::{
    CompiledPreparedPlan, Params, PlanSchemaStamp, PreparedStatement, Row,
    validate_preparable_statement,
};
use crate::execution::scan::{materialize_row, materialize_row_owned};
use crate::execution::vacuum::build_vacuum_shadow_pages;
use crate::execution::{EngineError, ExecutionResult, ExecutionStats, QueryResult};
use crate::planner::{
    DeletePlan, DmlAccessPlan, HashJoinKey, InsertPlanCache, PhysicalCte, PhysicalInsertPlan,
    PhysicalInsertSource, PhysicalOperator, PhysicalPlan, PhysicalPlanner, PhysicalSubquery,
    PlanBuilder, PlannedInsertSource, PlannedUpsertAction, ProjectedColumn, RangeBoundExpr,
    ResolvedInsertTarget, TxControlOp, UpdatePlan, UpsertConflictTarget, explain_physical_plan,
    validate_insert_values,
};
use crate::schema::table::apply_value_affinity;
use crate::schema::{BoundColumn, Catalog, DatabaseStats, IndexSchema, SchemaError, TableSchema};
use crate::sql::{
    CompoundOp, Expr, InsertSource, JoinType, Literal, OrderByItem, QueryExpr, Statement,
    parse_statement_for_prepare, parse_statements,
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
    session_counters: (i64, usize),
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
    /// Creates an empty in-memory SQLite database with the default 4096-byte page size.
    ///
    /// # Errors
    /// Returns [`EngineError`] if initialization fails.
    ///
    /// # Examples
    /// ```
    /// use sqlite_core::Database;
    ///
    /// let mut db = Database::open_in_memory().unwrap();
    /// db.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT);").unwrap();
    /// ```
    pub fn open_in_memory() -> Result<Self, EngineError> {
        let page_size = PageSize::new(4096)?;
        Self::open_memory(page_size)
    }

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

/// Builder for configuring and opening a disk-backed [`Database`].
///
/// # Examples
/// ```
/// use std::time::Duration;
/// use sqlite_core::{OpenOptions, PageSize};
///
/// let opts = OpenOptions::new()
///     .read_only(false)
///     .create(true)
///     .page_size(PageSize::new(4096).unwrap())
///     .cache_capacity(256)
///     .busy_timeout(Duration::from_millis(500));
/// let _ = opts;
/// ```
#[derive(Debug, Clone)]
pub struct OpenOptions {
    read_only: bool,
    create_if_missing: bool,
    page_size: Option<PageSize>,
    cache_capacity: usize,
    busy_timeout: Duration,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenOptions {
    /// Creates a new [`OpenOptions`] with read-write, create-if-missing, 4096-byte pages,
    /// default cache capacity, and zero busy timeout.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            read_only: false,
            create_if_missing: true,
            page_size: None,
            cache_capacity: DEFAULT_CACHE_CAPACITY,
            busy_timeout: Duration::ZERO,
        }
    }

    /// Opens the database in read-only mode when `read_only` is `true`.
    #[must_use]
    pub const fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Controls whether a missing database file is created when opening in read-write mode.
    #[must_use]
    pub const fn create(mut self, create: bool) -> Self {
        self.create_if_missing = create;
        self
    }

    /// Sets the page size used when creating a new database file.
    #[must_use]
    pub const fn page_size(mut self, page_size: PageSize) -> Self {
        self.page_size = Some(page_size);
        self
    }

    /// Sets the in-memory page cache capacity (number of cached pages).
    #[must_use]
    pub const fn cache_capacity(mut self, capacity: usize) -> Self {
        self.cache_capacity = capacity;
        self
    }

    /// Sets the lock acquisition busy timeout.
    #[must_use]
    pub const fn busy_timeout(mut self, timeout: Duration) -> Self {
        self.busy_timeout = timeout;
        self
    }

    /// Opens or creates the database at `path` using the configured options.
    ///
    /// # Errors
    /// Returns [`EngineError`] if opening, creating, or loading `sqlite_schema` fails.
    pub fn open<P: AsRef<Path>>(
        self,
        path: P,
    ) -> Result<Database<DatabaseFile, FileJournalStore>, EngineError> {
        let path_ref = path.as_ref();
        let store = if self.read_only {
            DatabaseFile::open(path_ref)?
        } else if path_ref.exists() || !self.create_if_missing {
            DatabaseFile::open_read_write(path_ref)?
        } else {
            let page_size = match self.page_size {
                Some(ps) => ps,
                None => PageSize::new(4096)?,
            };
            DatabaseFile::create(path_ref, page_size)?
        };
        let journal = FileJournalStore::for_database(path_ref);
        let mut db = Database::from_parts(store, journal, self.cache_capacity)?;
        if !self.busy_timeout.is_zero() {
            db.set_busy_timeout(self.busy_timeout);
        }
        Ok(db)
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
            session_counters: (0, 0),
        })
    }

    /// Returns the rowid of the most recent successful row `INSERT` on this connection.
    #[must_use]
    pub const fn last_insert_rowid(&self) -> i64 {
        self.session_counters.0
    }

    /// Returns the number of rows inserted, updated, or deleted by the most recent DML statement.
    #[must_use]
    pub const fn changes(&self) -> usize {
        self.session_counters.1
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
        let mut counters = self.session_counters;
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
                    &mut counters,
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
                            with_session_counters(counters.0, counters.1, || {
                                run_query_with_metrics(op, &mut &*pager, params)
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
                            with_session_counters(counters.0, counters.1, || {
                                run_query_with_metrics(&op, &mut &*pager, &[])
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
                    &mut counters,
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
        self.session_counters = counters;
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

        let mut counters = self.session_counters;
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
                    alias: None,
                    columns,
                    source: InsertSource::Values(values),
                    on_conflict,
                } = &inner_stmt
                    && on_conflict.is_empty()
                {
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
                            counters.1 = 0;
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
                            &mut counters,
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
            session_counters: &mut self.session_counters,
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
                session_counters: &mut self.session_counters,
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

    /// Executes a single SQL statement with typed parameters, returning the affected row count.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parsing, parameter binding, planning, or execution fails.
    ///
    /// # Examples
    /// ```
    /// use sqlite_core::{Database, params};
    ///
    /// let mut db = Database::open_in_memory().unwrap();
    /// db.execute("CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);").unwrap();
    /// let n = db.execute_params("INSERT INTO users VALUES (?1, ?2);", params![1_i64, "alice"]).unwrap();
    /// assert_eq!(n, 1);
    /// ```
    pub fn execute_params<P: Params>(
        &mut self,
        sql: &str,
        params: P,
    ) -> Result<usize, EngineError> {
        let mut stmt = self.prepare(sql)?;
        self.execute_prepared_params(&mut stmt, params)
    }

    /// Binds `params` into `stmt` and executes it, returning the affected row count.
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

    /// Executes a `SELECT` / `EXPLAIN QUERY PLAN` / read `PRAGMA` with typed parameters and returns
    /// a streaming [`Rows`] cursor holding a read snapshot until dropped.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parsing, parameter binding, planning, or lock acquisition fails.
    pub fn query_rows<P: Params>(
        &mut self,
        sql: &str,
        params: P,
    ) -> Result<Rows<'_, S, J>, EngineError> {
        let mut stmt = self.prepare(sql)?;
        self.query_rows_with_hint(&mut stmt, params, 64)
    }

    /// Binds `params` into `stmt` and returns a streaming [`Rows`] cursor.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parameter binding, validation, or lock acquisition fails.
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
        let rtx = self.tx_manager.begin_read()?;
        let pager = rtx.pager();
        let cookie = rtx.current_schema_cookie();
        self.schema.refresh_from_pager(pager, cookie)?;
        ensure_compiled_plan(stmt, &self.schema, None)?;
        let plan = stmt
            .cached
            .as_ref()
            .expect("ensure_compiled_plan populates cached")
            .physical
            .clone();
        let bound_params = stmt.bound_values().to_vec();
        open_rows_from_plan(
            RowsReader::OwnedRead(rtx),
            &self.schema.catalog,
            &plan,
            bound_params,
            batch_hint,
            self.session_counters,
            Some(&mut self.last_execution_stats),
        )
    }

    /// Executes a query expecting **exactly 1 row**, pulling at most 2 rows from the stream.
    ///
    /// Returns [`EngineError::QueryReturnedNoRows`] on 0 rows or
    /// [`EngineError::QueryReturnedMoreThanOneRow`] on 2 or more rows.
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

    /// Executes a query expecting **0 or 1 row**, pulling at most 2 rows from the stream.
    ///
    /// Returns `Ok(None)` on 0 rows or [`EngineError::QueryReturnedMoreThanOneRow`] on 2+ rows.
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

    /// Runs a closure inside an explicit write transaction, committing on `Ok` and rolling back
    /// automatically on `Err` or panic unwind.
    ///
    /// # Errors
    /// Propagates any error returned by `f` or by starting/committing the transaction.
    pub fn transaction<T, E, F>(&mut self, f: F) -> Result<T, E>
    where
        E: From<EngineError>,
        F: FnOnce(&mut TransactionSession<'_, S, J>) -> Result<T, E>,
    {
        let db_id = self.db_id;
        let tx = self.tx_manager.begin().map_err(EngineError::from)?;
        if let Err(err) = self.schema.refresh_in_tx(&tx) {
            let _ = tx.rollback();
            return Err(err.into());
        }
        let (outcome, needs_reload) = {
            let mut session = TransactionSession {
                db_id,
                tx: Some(tx),
                schema: &mut self.schema,
                last_execution_stats: &mut self.last_execution_stats,
                session_counters: &mut self.session_counters,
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
                                Err(EngineError::from(err).into())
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
        } else if outcome.is_ok() {
            self.schema.loaded_schema_cookie = self.tx_manager.pager().current_schema_cookie();
        }
        outcome
    }

    /// Runs a closure inside a pinned read-only snapshot transaction (`ReadSession`), releasing
    /// the shared lock and WAL snapshot pin on return or panic.
    ///
    /// # Errors
    /// Propagates any error returned by `f` or by starting the read transaction.
    pub fn read_transaction<T, E, F>(&mut self, f: F) -> Result<T, E>
    where
        E: From<EngineError>,
        F: FnOnce(&mut ReadSession<'_, S, J>) -> Result<T, E>,
    {
        let db_id = self.db_id;
        let rtx = self.tx_manager.begin_read().map_err(EngineError::from)?;
        {
            let pager = rtx.pager();
            let cookie = rtx.current_schema_cookie();
            self.schema.refresh_from_pager(pager, cookie)?;
        }
        let mut session = ReadSession {
            db_id,
            tx: rtx,
            schema: &self.schema,
            session_counters: self.session_counters,
            last_execution_stats: &mut self.last_execution_stats,
        };
        f(&mut session)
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
    tx: Option<ActiveDeferredTx<'tx, S, J>>,
    schema: &'tx mut SchemaState,
    last_execution_stats: &'tx mut ExecutionStats,
    session_counters: &'tx mut (i64, usize),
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
    db_id: u64,
    tx: Option<WriteTransaction<'tx, S, J>>,
    schema: &'tx mut SchemaState,
    last_execution_stats: &'tx mut ExecutionStats,
    session_counters: &'tx mut (i64, usize),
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

/// Interactive read-only snapshot session passed to [`Database::read_transaction`].
pub struct ReadSession<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    db_id: u64,
    tx: ReadTransaction<'tx, S, J>,
    schema: &'tx SchemaState,
    session_counters: (i64, usize),
    last_execution_stats: &'tx mut ExecutionStats,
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

enum RowsReader<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    OwnedRead(ReadTransaction<'tx, S, J>),
    BorrowedRead(&'tx ReadTransaction<'tx, S, J>),
    BorrowedWrite(&'tx WriteTransaction<'tx, S, J>),
}

macro_rules! dispatch_rows_reader {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            Self::OwnedRead(r) => QueryReader::$method(&mut (&*r) $(, $arg)*),
            Self::BorrowedRead(r) => QueryReader::$method(&mut (*r) $(, $arg)*),
            Self::BorrowedWrite(w) => QueryReader::$method(&mut (*w) $(, $arg)*),
        }
    };
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> QueryReader for RowsReader<'_, S, J> {
    fn cache_stats(&self) -> CacheStats {
        match self {
            Self::OwnedRead(r) => r.cache_stats(),
            Self::BorrowedRead(r) => (*r).cache_stats(),
            Self::BorrowedWrite(w) => (*w).cache_stats(),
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
/// Holds a read snapshot / shared lock (when created from [`Database`]) and releases it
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
    finished: bool,
    session_counters: (i64, usize),
    last_execution_stats: Option<&'tx mut ExecutionStats>,
    before_cache_stats: CacheStats,
}

impl<'tx, S: LockableStore + WritablePageStore, J: JournalStore> Rows<'tx, S, J> {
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
        let res = with_session_counters(self.session_counters.0, self.session_counters.1, || {
            self.stream.next_row(&mut ctx)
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
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Drop for Rows<'_, S, J> {
    fn drop(&mut self) {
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

fn validate_query_statement(stmt: &Statement) -> Result<(), EngineError> {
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

fn open_rows_from_plan<'tx, S: LockableStore + WritablePageStore + 'tx, J: JournalStore + 'tx>(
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
                RowsReader::BorrowedWrite(_) => {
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
        finished: false,
        session_counters,
        last_execution_stats,
        before_cache_stats,
    })
}

fn execute_read_pragma_in_rtx<S: LockableStore + WritablePageStore, J: JournalStore>(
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
        execute_read_pragma(rtx, catalog, schema, name, arg, rtx.sync_mode())?
    };
    match res {
        ExecutionResult::Query(qr) => Ok(qr),
        _ => Ok(QueryResult::default()),
    }
}

fn collect_exactly_one_row<T, S: LockableStore + WritablePageStore, J: JournalStore, F>(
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

fn collect_optional_row<T, S: LockableStore + WritablePageStore, J: JournalStore, F>(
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
                alias: None,
                columns,
                source: InsertSource::Values(values),
                on_conflict,
            },
            Some(cache),
        ) = (statement, insert_cache)
            && on_conflict.is_empty()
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
                target: insert_plan.target,
                alias: None,
                source: PhysicalInsertSource::Values(rows),
                on_conflict: Vec::new(),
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
        *cached = Some(CompiledPreparedPlan { stamp, physical });
    }
    Ok(&cached.as_ref().expect("compiled plan populated").physical)
}

#[allow(clippy::too_many_lines)]
fn execute_in_tx_ref<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    schema: &mut SchemaState,
    exec_stats: &mut ExecutionStats,
    session_counters: &mut (i64, usize),
    plan: &PhysicalPlan,
    insert_ops: &mut Vec<BtreeMutation>,
    params: &[Value],
) -> Result<ExecutionResult, EngineError> {
    match plan {
        PhysicalPlan::CreateTable {
            name,
            columns,
            constraints,
            raw_sql,
        } => {
            schema.catalog.create_table(
                tx,
                name.clone(),
                columns.clone(),
                constraints.clone(),
                raw_sql.clone(),
            )?;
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
            let res = with_session_counters(session_counters.0, session_counters.1, || {
                execute_insert_with_ops(tx, insert, insert_ops, params)
            });
            match res {
                Ok((changed, last_rid)) => {
                    session_counters.1 = changed;
                    if let Some(rid) = last_rid {
                        session_counters.0 = rid;
                    }
                    Ok(ExecutionResult::RowsAffected(changed))
                }
                Err(err) => {
                    session_counters.1 = 0;
                    Err(err)
                }
            }
        }
        PhysicalPlan::TableUpdate { plan, access } => {
            let res = with_session_counters(session_counters.0, session_counters.1, || {
                execute_update(tx, plan, access, params)
            });
            match res {
                Ok(updated) => {
                    session_counters.1 = updated;
                    Ok(ExecutionResult::RowsAffected(updated))
                }
                Err(err) => {
                    session_counters.1 = 0;
                    Err(err)
                }
            }
        }
        PhysicalPlan::TableDelete { plan, access } => {
            let res = with_session_counters(session_counters.0, session_counters.1, || {
                execute_delete(tx, plan, access, params)
            });
            match res {
                Ok(deleted) => {
                    session_counters.1 = deleted;
                    Ok(ExecutionResult::RowsAffected(deleted))
                }
                Err(err) => {
                    session_counters.1 = 0;
                    Err(err)
                }
            }
        }
        PhysicalPlan::Query(op) => {
            let mut reader = &*tx;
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
            if let crate::sql::AlterTableAction::AddColumn { column, .. } = action
                && !column.checks.is_empty()
                && let Some(tbl) = schema
                    .catalog
                    .tables()
                    .iter()
                    .find(|t| t.name.eq_ignore_ascii_case(table))
                && !column.primary_key
                && !column.unique
                && tbl.column_index(&column.name).is_none()
            {
                let new_col = crate::schema::ColumnSchema::from_def(column.clone());
                if !(new_col.not_null && matches!(new_col.default_value, Value::Null)) {
                    let mut cols = tbl.columns.clone();
                    cols.push(new_col.clone());
                    let rowid_alias_idx = tbl.rowid_alias_index();
                    let cells = tx.read_table(tbl.root_page)?;
                    for cell in &cells {
                        let mut row_vals = materialize_row(tbl, cell);
                        if let Some(alias_idx) = rowid_alias_idx {
                            row_vals[alias_idx] = Value::Integer(cell.rowid);
                        }
                        row_vals.push(new_col.default_value.clone());
                        for check_expr in &column.checks {
                            let val =
                                eval_expr_with_params(check_expr, &cols, &row_vals, &[], &[])?;
                            if !check_constraint_passes(val.as_ref()) {
                                return Err(EngineError::Constraint {
                                    kind: super::ConstraintKind::Check,
                                    message: "CHECK constraint failed".to_owned(),
                                });
                            }
                        }
                    }
                }
            }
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
) -> Result<(usize, Option<i64>), EngineError> {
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
    plan: &PhysicalInsertPlan,
    ops: &mut Vec<BtreeMutation>,
    params: &[Value],
) -> Result<(usize, Option<i64>), EngineError> {
    let schema = &plan.target.schema;
    let materialized_rows: Vec<Vec<Value>> = match &plan.source {
        PhysicalInsertSource::Values(rows) => {
            let mut out = Vec::with_capacity(rows.len());
            for row_exprs in rows {
                let mut coerced = Vec::with_capacity(schema.columns.len());
                for (col, maybe_expr) in schema.columns.iter().zip(row_exprs) {
                    let raw_val = match maybe_expr {
                        Some(expr) => {
                            eval_expr_with_params(expr, &schema.columns, &[], &[], params)?
                        }
                        None => col.default_value.clone(),
                    };
                    coerced.push(col.apply_affinity(raw_val));
                }
                out.push(coerced);
            }
            out
        }
        PhysicalInsertSource::Select(sel_op) => {
            let query_res = {
                let mut reader = &*tx;
                let (q, _) = run_query_with_metrics(sel_op, &mut reader, params)?;
                q
            };
            let mut out = Vec::with_capacity(query_res.rows.len());
            for src_row in query_res.rows {
                let mut coerced: Vec<Value> = schema
                    .columns
                    .iter()
                    .map(|col| col.default_value.clone())
                    .collect();
                for (&col_idx, raw_val) in plan.target.column_mapping.iter().zip(src_row) {
                    coerced[col_idx] = schema.columns[col_idx].apply_affinity(raw_val);
                }
                out.push(coerced);
            }
            out
        }
    };

    if plan.on_conflict.is_empty() {
        execute_insert_rows(tx, &plan.target, materialized_rows.len(), ops, |row_idx| {
            Ok(materialized_rows[row_idx].clone())
        })
    } else {
        execute_upsert_rows(tx, plan, materialized_rows, ops, params)
    }
}

fn execute_insert_direct<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    target: &ResolvedInsertTarget,
    rows: &[Vec<Expr>],
    ops: &mut Vec<BtreeMutation>,
) -> Result<(usize, Option<i64>), EngineError> {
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
) -> Result<(usize, Option<i64>), EngineError>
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
    let mut last_inserted_rowid = None;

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
            return Err(EngineError::Constraint {
                kind: super::ConstraintKind::PrimaryKey,
                message: format!("UNIQUE constraint failed: duplicate primary key rowid {rowid}"),
            });
        }
        if !checked_non_duplicate
            && highest_existing.is_some_and(|m| rowid <= m)
            && tx
                .lookup_table_row(target.schema.root_page, rowid)?
                .is_some()
        {
            return Err(EngineError::Constraint {
                kind: super::ConstraintKind::PrimaryKey,
                message: format!("UNIQUE constraint failed: duplicate primary key rowid {rowid}"),
            });
        }

        validate_not_null(&target.schema, target.rowid_alias_idx, &coerced)?;
        validate_check_constraints(&target.schema, target.rowid_alias_idx, rowid, &coerced)?;
        last_inserted_rowid = Some(rowid);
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
    Ok((row_count, last_inserted_rowid))
}

fn validate_check_constraints(
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    rowid: i64,
    row: &[Value],
) -> Result<(), EngineError> {
    if schema.checks.is_empty() {
        return Ok(());
    }
    let full_row: Option<Vec<Value>>;
    let eval_slice: &[Value] = if let Some(alias_idx) = rowid_alias_idx {
        let mut owned = row.to_vec();
        owned[alias_idx] = Value::Integer(rowid);
        full_row = Some(owned);
        full_row.as_deref().expect("just set")
    } else {
        row
    };
    for expr in &schema.checks {
        let val = eval_expr_with_params(expr, &schema.columns, eval_slice, &[], &[])?;
        if !check_constraint_passes(val.as_ref()) {
            return Err(EngineError::Constraint {
                kind: super::ConstraintKind::Check,
                message: "CHECK constraint failed".to_owned(),
            });
        }
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn execute_upsert_rows<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    plan: &PhysicalInsertPlan,
    rows: Vec<Vec<Value>>,
    ops: &mut Vec<BtreeMutation>,
    params: &[Value],
) -> Result<(usize, Option<i64>), EngineError> {
    let target = &plan.target;
    let schema = &target.schema;
    let target_qual = plan.alias.as_deref().unwrap_or(&schema.name);
    let mut upsert_cols = BoundColumn::from_table(target_qual, schema);
    upsert_cols.extend(BoundColumn::from_table("excluded", schema));
    let target_only_cols = BoundColumn::from_table(target_qual, schema);

    tx.begin_statement_undo()?;
    let res = (|| -> Result<(usize, Option<i64>), EngineError> {
        let mut changed = 0usize;
        let mut last_inserted_rowid = None;
        let mut fallback_rng_state = 0u64;

        for mut coerced in rows {
            let highest_existing = tx.max_table_rowid(schema.root_page)?;
            let mut next_auto_rowid = highest_existing.unwrap_or(0).checked_add(1);
            if next_auto_rowid.is_none() && fallback_rng_state == 0 {
                fallback_rng_state = tx.next_fallback_rowid_seed(schema.root_page);
            }
            let explicit_rowid_conflict =
                target.rowid_alias_idx.and_then(|idx| match &coerced[idx] {
                    Value::Integer(rid) => Some(*rid),
                    _ => None,
                });

            let (rowid, _) = resolve_insert_rowid(
                schema,
                target.rowid_alias_idx,
                &mut coerced,
                &mut next_auto_rowid,
                &mut fallback_rng_state,
                |candidate| Ok(tx.lookup_table_row(schema.root_page, candidate)?.is_some()),
            )?;

            let mut conflicts: Vec<(UpsertConflictTarget, i64)> = Vec::new();
            if let Some(explicit_rid) = explicit_rowid_conflict
                && tx
                    .lookup_table_row(schema.root_page, explicit_rid)?
                    .is_some()
            {
                conflicts.push((UpsertConflictTarget::RowidAlias, explicit_rid));
            }
            for (idx_pos, idx_target) in target.indexes.iter().enumerate() {
                if !idx_target.schema.unique {
                    continue;
                }
                let mut key_vals = Vec::with_capacity(idx_target.schema.columns.len());
                let mut has_null = false;
                for ic in &idx_target.schema.columns {
                    let v = if Some(ic.column_index) == target.rowid_alias_idx {
                        Value::Integer(rowid)
                    } else {
                        coerced[ic.column_index].clone()
                    };
                    if matches!(v, Value::Null) {
                        has_null = true;
                        break;
                    }
                    key_vals.push(v);
                }
                if has_null {
                    continue;
                }
                let mut found_rid = None;
                let mut dummy_stats = ExecutionStats::default();
                let mut reader = &*tx;
                let mut on_entry = |payload: &[u8]| {
                    let vals = decode_record(payload)
                        .map_err(|e| EngineError::Execution(e.to_string()))?;
                    if let Some(Value::Integer(rid)) = vals.last() {
                        found_rid = Some(*rid);
                    }
                    Ok(ScanControl::Stop)
                };
                QueryReader::visit_index_range_stream_with_metrics(
                    &mut reader,
                    IndexSeekRequest {
                        root_page: idx_target.schema.root_page,
                        specs: &idx_target.specs,
                        eq_prefix: &key_vals,
                        range_lower: None,
                        range_upper: None,
                        reverse: false,
                    },
                    &mut dummy_stats,
                    &mut on_entry,
                )?;
                if let Some(existing_rid) = found_rid {
                    conflicts.push((UpsertConflictTarget::Index(idx_pos), existing_rid));
                }
            }

            if conflicts.is_empty() {
                validate_not_null(schema, target.rowid_alias_idx, &coerced)?;
                validate_check_constraints(schema, target.rowid_alias_idx, rowid, &coerced)?;
                ops.clear();
                push_insert_row_ops(target, rowid, coerced, ops);
                tx.execute_mutations(ops)?;
                ops.clear();
                changed += 1;
                last_inserted_rowid = Some(rowid);
            } else {
                let matched = plan.on_conflict.iter().find_map(|c| {
                    conflicts
                        .iter()
                        .find(|(ct, _)| c.target.is_none() || c.target == Some(*ct))
                        .map(|(_, rid)| (c, *rid))
                });
                let Some((clause, existing_rid)) = matched else {
                    return Err(EngineError::Constraint {
                        kind: super::ConstraintKind::Unique,
                        message: "UNIQUE constraint failed".to_owned(),
                    });
                };
                match &clause.action {
                    PlannedUpsertAction::DoNothing => {}
                    PlannedUpsertAction::DoUpdate {
                        assignments,
                        where_clause,
                    } => {
                        let existing_cell = tx
                            .lookup_table_row(schema.root_page, existing_rid)?
                            .ok_or_else(|| {
                                EngineError::Execution(format!(
                                    "conflicting row {existing_rid} disappeared"
                                ))
                            })?;
                        let existing_row: Vec<Value> = schema
                            .columns
                            .iter()
                            .enumerate()
                            .map(|(idx, col)| {
                                if Some(idx) == target.rowid_alias_idx {
                                    Value::Integer(existing_rid)
                                } else {
                                    existing_cell
                                        .values
                                        .get(idx)
                                        .cloned()
                                        .unwrap_or_else(|| col.default_value.clone())
                                }
                            })
                            .collect();
                        if let Some(alias_idx) = target.rowid_alias_idx
                            && alias_idx < coerced.len()
                        {
                            coerced[alias_idx] = Value::Integer(rowid);
                        }
                        let mut combined_row =
                            Vec::with_capacity(existing_row.len() + coerced.len());
                        combined_row.extend_from_slice(&existing_row);
                        combined_row.extend_from_slice(&coerced);

                        if let Some(pred) = where_clause {
                            let cond = eval_upsert_bound_expr(
                                pred,
                                &target_only_cols,
                                &upsert_cols,
                                &existing_row,
                                &combined_row,
                                params,
                            )?;
                            if !is_truthy(&cond) {
                                continue;
                            }
                        }

                        let mut updated = existing_row.clone();
                        for (col_idx, expr) in assignments {
                            let val = eval_upsert_bound_expr(
                                expr,
                                &target_only_cols,
                                &upsert_cols,
                                &existing_row,
                                &combined_row,
                                params,
                            )?;
                            updated[*col_idx] = schema.columns[*col_idx].apply_affinity(val);
                        }

                        let new_rowid = if let Some(alias_idx) = target.rowid_alias_idx {
                            match updated[alias_idx] {
                                Value::Integer(rid) => rid,
                                Value::Null => {
                                    return Err(EngineError::Constraint {
                                        kind: super::ConstraintKind::NotNull,
                                        message: format!(
                                            "NOT NULL constraint failed: {}.{}",
                                            schema.name, schema.columns[alias_idx].name
                                        ),
                                    });
                                }
                                _ => {
                                    return Err(EngineError::Execution(format!(
                                        "datatype mismatch for INTEGER PRIMARY KEY column '{}'",
                                        schema.columns[alias_idx].name
                                    )));
                                }
                            }
                        } else {
                            existing_rid
                        };
                        if new_rowid != existing_rid
                            && tx.lookup_table_row(schema.root_page, new_rowid)?.is_some()
                        {
                            return Err(EngineError::Constraint {
                                kind: super::ConstraintKind::PrimaryKey,
                                message: format!(
                                    "UNIQUE constraint failed: duplicate primary key rowid {new_rowid}"
                                ),
                            });
                        }

                        validate_not_null(schema, target.rowid_alias_idx, &updated)?;
                        validate_check_constraints(
                            schema,
                            target.rowid_alias_idx,
                            new_rowid,
                            &updated,
                        )?;

                        let mut new_full_row = updated.clone();
                        if let Some(alias_idx) = target.rowid_alias_idx {
                            new_full_row[alias_idx] = Value::Integer(new_rowid);
                            updated[alias_idx] = Value::Null;
                        }

                        let dummy_update_plan = UpdatePlan {
                            schema: schema.clone(),
                            indexes: target.indexes.iter().map(|i| i.schema.clone()).collect(),
                            assignments: assignments.clone(),
                            filter: None,
                            subqueries: Vec::new(),
                        };
                        let touches_rowid_alias = target
                            .rowid_alias_idx
                            .is_some_and(|a| assignments.iter().any(|(idx, _)| *idx == a));
                        let update_ops = build_update_ops(
                            &dummy_update_plan,
                            &[PendingUpdate {
                                old_rowid: existing_rid,
                                new_rowid,
                                old_full_row: existing_row,
                                new_full_row,
                                table_values: updated,
                            }],
                            touches_rowid_alias,
                        );
                        tx.execute_mutations(&update_ops)?;
                        changed += 1;
                    }
                }
            }
        }
        Ok((changed, last_inserted_rowid))
    })();

    match res {
        Ok(outcome) => {
            tx.commit_statement_undo();
            Ok(outcome)
        }
        Err(err) => {
            tx.rollback_statement_undo();
            Err(err)
        }
    }
}

fn eval_upsert_bound_expr(
    expr: &Expr,
    target_only_cols: &[BoundColumn],
    upsert_cols: &[BoundColumn],
    target_row: &[Value],
    combined_row: &[Value],
    params: &[Value],
) -> Result<Value, EngineError> {
    let qualified = qualify_unqualified_columns(expr, &target_only_cols[0].qualifier);
    eval_bound_expr_with_params(&qualified, upsert_cols, combined_row, &[], &[], params).or_else(
        |_| eval_bound_expr_with_params(expr, target_only_cols, target_row, &[], &[], params),
    )
}

#[allow(clippy::too_many_lines)]
fn qualify_unqualified_columns(expr: &Expr, target_qual: &str) -> Expr {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Column { table: Some(_), .. } => {
            expr.clone()
        }
        Expr::Column { table: None, name } => Expr::Column {
            table: Some(target_qual.to_owned()),
            name: name.clone(),
        },
        Expr::Function {
            name,
            args,
            wildcard,
            distinct,
            filter,
        } => Expr::Function {
            name: name.clone(),
            args: args
                .iter()
                .map(|a| qualify_unqualified_columns(a, target_qual))
                .collect(),
            wildcard: *wildcard,
            distinct: *distinct,
            filter: filter
                .as_deref()
                .map(|f| Box::new(qualify_unqualified_columns(f, target_qual))),
        },
        Expr::Unary { op, expr } => Expr::Unary {
            op: *op,
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
        },
        Expr::Collate { expr, collation } => Expr::Collate {
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
            collation: collation.clone(),
        },
        Expr::Binary { left, op, right } => Expr::Binary {
            left: Box::new(qualify_unqualified_columns(left, target_qual)),
            op: *op,
            right: Box::new(qualify_unqualified_columns(right, target_qual)),
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
            low: Box::new(qualify_unqualified_columns(low, target_qual)),
            high: Box::new(qualify_unqualified_columns(high, target_qual)),
            negated: *negated,
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
            list: list
                .iter()
                .map(|i| qualify_unqualified_columns(i, target_qual))
                .collect(),
            negated: *negated,
        },
        Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::ScalarSubquery(_) => expr.clone(),
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => Expr::Case {
            operand: operand
                .as_deref()
                .map(|o| Box::new(qualify_unqualified_columns(o, target_qual))),
            when_clauses: when_clauses
                .iter()
                .map(|(w, t)| {
                    (
                        qualify_unqualified_columns(w, target_qual),
                        qualify_unqualified_columns(t, target_qual),
                    )
                })
                .collect(),
            else_clause: else_clause
                .as_deref()
                .map(|e| Box::new(qualify_unqualified_columns(e, target_qual))),
        },
        Expr::Cast { expr, type_name } => Expr::Cast {
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
            type_name: type_name.clone(),
        },
        Expr::Like {
            expr,
            pattern,
            escape,
            negated,
            is_glob,
        } => Expr::Like {
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
            pattern: Box::new(qualify_unqualified_columns(pattern, target_qual)),
            escape: escape
                .as_deref()
                .map(|e| Box::new(qualify_unqualified_columns(e, target_qual))),
            negated: *negated,
            is_glob: *is_glob,
        },
    }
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
        validate_check_constraints(&plan.schema, rowid_alias_idx, new_rowid, &updated)?;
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
                return Err(EngineError::Constraint {
                    kind: super::ConstraintKind::PrimaryKey,
                    message: format!(
                        "UNIQUE constraint failed: duplicate primary key rowid {}",
                        item.new_rowid
                    ),
                });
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

pub(super) struct EvalIndexSeekBounds {
    pub(super) eq_vals: Vec<Value>,
    pub(super) lower_bound: Option<IndexRangeBound>,
    pub(super) upper_bound: Option<IndexRangeBound>,
}

pub(super) fn eval_index_seek_bounds(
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

pub(super) struct IndexSeekRequest<'a> {
    pub(super) root_page: PageId,
    pub(super) specs: &'a [IndexColumnSpec],
    pub(super) eq_prefix: &'a [Value],
    pub(super) range_lower: Option<&'a IndexRangeBound>,
    pub(super) range_upper: Option<&'a IndexRangeBound>,
    pub(super) reverse: bool,
}

pub(super) type StreamRowVisitor<'a> =
    &'a mut dyn FnMut(i64, &[u8]) -> Result<ScanControl, EngineError>;
pub(super) type StreamIndexVisitor<'a> =
    &'a mut dyn FnMut(&[u8]) -> Result<ScanControl, EngineError>;

fn map_stream_err(err: PagerStreamError<EngineError>) -> EngineError {
    match err {
        PagerStreamError::Pager(p) => {
            EngineError::from(crate::transaction::TransactionError::from(p))
        }
        PagerStreamError::Callback(e) => e,
    }
}

pub(super) trait QueryReader {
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

const MAX_RECURSIVE_CTE_ITERATIONS: usize = 10_000;
const MAX_RECURSIVE_CTE_ROWS: usize = 1_000_000;

pub(super) struct ExecutorSubqueryContext<'a, R: QueryReader> {
    pub(super) reader: &'a mut R,
    pub(super) params: &'a [Value],
    pub(super) stats: &'a mut ExecutionStats,
    pub(super) subqueries: Vec<PhysicalSubquery>,
    pub(super) cache: Vec<Option<QueryResult>>,
    pub(super) ctes: Vec<(String, Vec<Vec<Value>>)>,
}

impl<R: QueryReader> ExecutorSubqueryContext<'_, R> {
    pub(super) fn has_active_scope(&self, outer: &[OuterFrame<'_>]) -> bool {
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
}

#[allow(clippy::too_many_lines)]
fn eval_physical_query<R: QueryReader>(
    op: &PhysicalOperator,
    reader: &mut R,
    params: &[Value],
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let mut ctx = ExecutorSubqueryContext {
        reader,
        params,
        stats,
        subqueries: Vec::new(),
        cache: Vec::new(),
        ctes: Vec::new(),
    };
    eval_physical_query_with_ctx(op, &mut ctx, &[])
}

#[allow(clippy::too_many_lines)]
pub(super) fn eval_physical_query_with_ctx<R: QueryReader>(
    op: &PhysicalOperator,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
) -> Result<QueryResult, EngineError> {
    match op {
        PhysicalOperator::SubqueryScope { input, subqueries } => {
            let prev_len = ctx.subqueries.len();
            ctx.subqueries.extend(subqueries.iter().cloned());
            ctx.cache.resize(ctx.subqueries.len(), None);
            let res = eval_physical_query_with_ctx(input, ctx, outer);
            ctx.subqueries.truncate(prev_len);
            ctx.cache.truncate(prev_len);
            res
        }
        PhysicalOperator::WithCtes { ctes, input } => {
            let prev_ctes_len = ctx.ctes.len();
            for cte in ctes {
                let rows = eval_cte_rows(cte, ctx)?;
                ctx.ctes.push((cte.name.clone(), rows));
            }
            let res = eval_physical_query_with_ctx(input, ctx, outer);
            ctx.ctes.truncate(prev_ctes_len);
            res
        }
        PhysicalOperator::Compound {
            left,
            op,
            right,
            output_columns,
            order_by,
            limit,
            offset,
        } => {
            let left_res = eval_physical_query_with_ctx(left, ctx, outer)?;
            let right_res = eval_physical_query_with_ctx(right, ctx, outer)?;
            let mut rows = apply_compound_set_op(left_res.rows, *op, right_res.rows);
            if !order_by.is_empty() {
                sort_compound_rows(&mut rows, output_columns, order_by, ctx.stats)?;
            }
            if let Some(lim_expr) = limit {
                let skip = match offset {
                    Some(expr) => eval_limit_int(expr, "OFFSET", ctx.params)?.max(0),
                    None => 0,
                };
                let take_limit = eval_limit_int(lim_expr, "LIMIT", ctx.params)?;
                let skip_u = usize::try_from(skip).unwrap_or(usize::MAX);
                let take_u =
                    (take_limit >= 0).then(|| usize::try_from(take_limit).unwrap_or(usize::MAX));
                rows = slice_rows(rows, skip_u, take_u);
            }
            Ok(QueryResult {
                columns: output_columns.iter().map(|c| c.name.clone()).collect(),
                rows,
            })
        }
        PhysicalOperator::Limit {
            input,
            limit,
            offset,
        } => eval_limit_operator(input, limit, offset.as_ref(), ctx, outer),
        PhysicalOperator::Projection {
            input,
            row_columns,
            columns,
        } => {
            if !ctx.has_active_scope(outer) {
                if let Some((schema, filter)) = unwrap_table_scan_with_filter(input) {
                    return eval_streaming_projection(
                        schema,
                        filter,
                        row_columns,
                        columns,
                        None,
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
                    );
                }
                if let Some((scan, filter)) = unwrap_rowid_scan_with_filter(input) {
                    return eval_streaming_rowid_projection(
                        &scan,
                        filter,
                        row_columns,
                        columns,
                        None,
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
                    );
                }
                if let Some((scan, filter)) = unwrap_index_scan_with_filter(input) {
                    return eval_streaming_index_projection(
                        &scan,
                        filter,
                        row_columns,
                        columns,
                        None,
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
                    );
                }
            }
            let stream_rows = eval_row_stream_with_ctx(input, ctx, outer)?;
            eval_projection_with_ctx(stream_rows, row_columns, columns, ctx, outer)
        }
        PhysicalOperator::Sort {
            input,
            row_columns,
            order_by,
            projections,
        } => {
            if !ctx.has_active_scope(outer)
                && let Some((schema, filter)) = unwrap_table_scan_with_filter(input)
            {
                return eval_streaming_sort(
                    schema,
                    filter,
                    row_columns,
                    order_by,
                    projections,
                    None,
                    ctx.params,
                    ctx.reader,
                    ctx.stats,
                );
            }
            let stream_rows = eval_row_stream_with_ctx(input, ctx, outer)?;
            eval_sort_with_ctx(
                stream_rows,
                row_columns,
                order_by,
                projections,
                None,
                ctx,
                outer,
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
            if !ctx.has_active_scope(outer) {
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
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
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
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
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
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
                    );
                }
            }
            let rows = eval_row_stream_with_ctx(input, ctx, outer)?;
            let params = ctx.params;
            let mut stats_placeholder = std::mem::take(ctx.stats);
            let sq = if ctx.has_active_scope(outer) {
                Some(SubqueryEnv { driver: ctx, outer })
            } else {
                None
            };
            let res = eval_aggregate_with_sq(
                &rows,
                row_columns,
                group_by,
                aggregates,
                having.as_ref(),
                projections,
                order_by,
                params,
                &mut stats_placeholder,
                sq,
            );
            *ctx.stats = stats_placeholder;
            res
        }
        PhysicalOperator::Distinct { input } => {
            let mut result = eval_physical_query_with_ctx(input, ctx, outer)?;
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
        | PhysicalOperator::Filter { .. }
        | PhysicalOperator::SubqueryScan { .. }
        | PhysicalOperator::CteScan { .. } => {
            unreachable!(
                "scan, join, and filter operators always feed Projection, Sort, or Aggregate"
            )
        }
    }
}

fn eval_cte_rows<R: QueryReader>(
    cte: &PhysicalCte,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
) -> Result<Vec<Vec<Value>>, EngineError> {
    if !cte.recursive {
        return eval_physical_query_with_ctx(&cte.op, ctx, &[]).map(|r| r.rows);
    }
    let PhysicalOperator::Compound {
        left: anchor,
        op,
        right: recursive_term,
        output_columns,
        order_by,
        limit,
        offset,
    } = &cte.op
    else {
        return eval_physical_query_with_ctx(&cte.op, ctx, &[]).map(|r| r.rows);
    };

    let mut working = eval_physical_query_with_ctx(anchor, ctx, &[])?.rows;
    let is_union_distinct = *op == CompoundOp::Union;
    let mut seen: BTreeSet<SqliteGroupKey> = BTreeSet::new();
    let mut all_rows = Vec::new();
    if is_union_distinct {
        for row in working.drain(..) {
            if seen.insert(SqliteGroupKey(row.clone())) {
                all_rows.push(row);
            }
        }
        working.clone_from(&all_rows);
    } else {
        all_rows.extend(working.iter().cloned());
    }

    let cte_slot = ctx.ctes.len();
    ctx.ctes.push((cte.name.clone(), Vec::new()));

    for iter in 0..MAX_RECURSIVE_CTE_ITERATIONS {
        if working.is_empty() {
            break;
        }
        ctx.ctes[cte_slot].1 = working;
        let next_res = eval_physical_query_with_ctx(recursive_term, ctx, &[]);
        let next_rows = match next_res {
            Ok(r) => r.rows,
            Err(e) => {
                ctx.ctes.truncate(cte_slot);
                return Err(e);
            }
        };

        let mut new_rows = Vec::new();
        if is_union_distinct {
            for row in next_rows {
                if seen.insert(SqliteGroupKey(row.clone())) {
                    new_rows.push(row);
                }
            }
        } else {
            new_rows = next_rows;
        }

        if all_rows.len().saturating_add(new_rows.len()) > MAX_RECURSIVE_CTE_ROWS {
            ctx.ctes.truncate(cte_slot);
            return Err(EngineError::Execution(format!(
                "recursive CTE '{}' exceeded maximum row limit ({MAX_RECURSIVE_CTE_ROWS})",
                cte.name
            )));
        }
        all_rows.extend(new_rows.iter().cloned());
        working = new_rows;

        if iter + 1 == MAX_RECURSIVE_CTE_ITERATIONS && !working.is_empty() {
            ctx.ctes.truncate(cte_slot);
            return Err(EngineError::Execution(format!(
                "recursive CTE '{}' exceeded maximum iteration limit ({MAX_RECURSIVE_CTE_ITERATIONS})",
                cte.name
            )));
        }
    }

    ctx.ctes.truncate(cte_slot);

    if !order_by.is_empty() {
        sort_compound_rows(&mut all_rows, output_columns, order_by, ctx.stats)?;
    }
    if let Some(lim_expr) = limit {
        let skip = match offset {
            Some(expr) => eval_limit_int(expr, "OFFSET", ctx.params)?.max(0),
            None => 0,
        };
        let take_limit = eval_limit_int(lim_expr, "LIMIT", ctx.params)?;
        let skip_u = usize::try_from(skip).unwrap_or(usize::MAX);
        let take_u = (take_limit >= 0).then(|| usize::try_from(take_limit).unwrap_or(usize::MAX));
        all_rows = slice_rows(all_rows, skip_u, take_u);
    }

    Ok(all_rows)
}

fn apply_compound_set_op(
    mut left: Vec<Vec<Value>>,
    op: CompoundOp,
    right: Vec<Vec<Value>>,
) -> Vec<Vec<Value>> {
    match op {
        CompoundOp::UnionAll => {
            left.extend(right);
            left
        }
        CompoundOp::Union => {
            left.extend(right);
            deduplicate_rows(left)
        }
        CompoundOp::Intersect => {
            let right_set: BTreeSet<SqliteGroupKey> =
                right.into_iter().map(SqliteGroupKey).collect();
            let filtered: Vec<Vec<Value>> = left
                .into_iter()
                .filter(|r| right_set.contains(&SqliteGroupKey(r.clone())))
                .collect();
            deduplicate_rows(filtered)
        }
        CompoundOp::Except => {
            let right_set: BTreeSet<SqliteGroupKey> =
                right.into_iter().map(SqliteGroupKey).collect();
            let filtered: Vec<Vec<Value>> = left
                .into_iter()
                .filter(|r| !right_set.contains(&SqliteGroupKey(r.clone())))
                .collect();
            deduplicate_rows(filtered)
        }
    }
}

fn sort_compound_rows(
    rows: &mut Vec<Vec<Value>>,
    output_columns: &[ProjectedColumn],
    order_by: &[OrderByItem],
    stats: &mut ExecutionStats,
) -> Result<(), EngineError> {
    let mut col_indices = Vec::with_capacity(order_by.len());
    let mut collations = Vec::with_capacity(order_by.len());
    for item in order_by {
        let mut coll = Collation::Binary;
        let mut inner = &item.expr;
        while let Expr::Collate { expr, collation } = inner {
            coll = crate::schema::table::parse_collation_name(
                Some(collation.as_str()),
                Collation::Binary,
            )?;
            inner = expr;
        }
        let idx = match inner {
            Expr::Literal(Literal::Integer(pos)) => usize::try_from(*pos - 1).map_err(|_| {
                EngineError::Execution("compound ORDER BY position out of range".to_owned())
            })?,
            Expr::Column { table: None, name } => output_columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| {
                    EngineError::Execution(format!("unknown ORDER BY column '{name}'"))
                })?,
            _ => {
                return Err(EngineError::Execution(
                    "unsupported compound ORDER BY expression".to_owned(),
                ));
            }
        };
        if idx >= output_columns.len() {
            return Err(EngineError::Execution(
                "compound ORDER BY position out of range".to_owned(),
            ));
        }
        col_indices.push(idx);
        collations.push(coll);
    }

    let mut entries: Vec<(Vec<Value>, Vec<Value>)> = rows
        .drain(..)
        .map(|row| {
            let keys = col_indices
                .iter()
                .map(|&idx| row.get(idx).cloned().unwrap_or(Value::Null))
                .collect();
            (row, keys)
        })
        .collect();
    sort_entries(&mut entries, order_by, &collations, stats);
    *rows = entries.into_iter().map(|(r, _)| r).collect();
    let _ = compare_sort_keys;
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn eval_limit_operator<R: QueryReader>(
    input: &PhysicalOperator,
    limit: &Expr,
    offset: Option<&Expr>,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
) -> Result<QueryResult, EngineError> {
    let params = ctx.params;
    if !ctx.has_active_scope(outer) {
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
                        (take_limit >= 0)
                            .then(|| usize::try_from(take_limit).unwrap_or(usize::MAX)),
                    )),
                    params,
                    ctx.reader,
                    ctx.stats,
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
                        (take_limit >= 0)
                            .then(|| usize::try_from(take_limit).unwrap_or(usize::MAX)),
                    )),
                    params,
                    ctx.reader,
                    ctx.stats,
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
                        (take_limit >= 0)
                            .then(|| usize::try_from(take_limit).unwrap_or(usize::MAX)),
                    )),
                    params,
                    ctx.reader,
                    ctx.stats,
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
            let take_u =
                (take_limit >= 0).then(|| usize::try_from(take_limit).unwrap_or(usize::MAX));
            let top_n = take_u.map(|l| skip_u.saturating_add(l));
            let mut result =
                if let Some((schema, filter)) = unwrap_table_scan_with_filter(sort_input) {
                    eval_streaming_sort(
                        schema,
                        filter,
                        row_columns,
                        order_by,
                        projections,
                        top_n,
                        params,
                        ctx.reader,
                        ctx.stats,
                    )?
                } else {
                    let rows = eval_row_stream_with_ctx(sort_input, ctx, outer)?;
                    eval_sort_with_ctx(rows, row_columns, order_by, projections, top_n, ctx, outer)?
                };
            if skip_u > 0 {
                result.rows = result.rows.into_iter().skip(skip_u).collect();
            }
            if let Some(l) = take_u {
                result.rows.truncate(l);
            }
            return Ok(result);
        }
    }
    if let Some(columns) = operator_output_columns(input)
        && is_row_streamable_for_limit(input)
    {
        let skip = match offset {
            Some(expr) => eval_limit_int(expr, "OFFSET", ctx.params)?.max(0),
            None => 0,
        };
        let take_limit = eval_limit_int(limit, "LIMIT", ctx.params)?;
        let skip_u = usize::try_from(skip).unwrap_or(usize::MAX);
        let remaining =
            (take_limit >= 0).then(|| usize::try_from(take_limit).unwrap_or(usize::MAX));
        if remaining == Some(0) {
            return Ok(QueryResult {
                columns,
                rows: Vec::new(),
            });
        }
        let child_hint = remaining.map_or(64, |rem| skip_u.saturating_add(rem).clamp(1, 64));
        let (inner_op, prev_sq_len) = match input {
            PhysicalOperator::SubqueryScope {
                input: inner,
                subqueries,
            } => {
                let prev = ctx.subqueries.len();
                ctx.subqueries.extend(subqueries.iter().cloned());
                ctx.cache.resize(ctx.subqueries.len(), None);
                (inner.as_ref(), Some(prev))
            }
            _ => (input, None),
        };
        let stream_res = (|| {
            let mut stream = super::stream::build_row_stream(inner_op, ctx, outer, child_hint)?;
            for _ in 0..skip_u {
                if stream.next_row(ctx)?.is_none() {
                    return Ok(QueryResult {
                        columns: columns.clone(),
                        rows: Vec::new(),
                    });
                }
            }
            let mut rows = Vec::with_capacity(remaining.unwrap_or(0).min(1024));
            let mut left = remaining;
            while left != Some(0) {
                let Some(row) = stream.next_row(ctx)? else {
                    break;
                };
                rows.push(row);
                if let Some(rem) = &mut left {
                    *rem = rem.saturating_sub(1);
                }
            }
            Ok(QueryResult {
                columns: columns.clone(),
                rows,
            })
        })();
        if let Some(prev) = prev_sq_len {
            ctx.subqueries.truncate(prev);
            ctx.cache.truncate(prev);
        }
        return stream_res;
    }

    let result = eval_physical_query_with_ctx(input, ctx, outer)?;
    apply_limit(result, limit, offset, ctx.params)
}

fn operator_output_columns(op: &PhysicalOperator) -> Option<Vec<String>> {
    match op {
        PhysicalOperator::SubqueryScope { input, .. }
        | PhysicalOperator::WithCtes { input, .. }
        | PhysicalOperator::Distinct { input }
        | PhysicalOperator::Limit { input, .. } => operator_output_columns(input),
        PhysicalOperator::Projection { columns, .. } => {
            Some(columns.iter().map(|c| c.name.clone()).collect())
        }
        PhysicalOperator::Sort { projections, .. }
        | PhysicalOperator::Aggregate { projections, .. } => {
            Some(projections.iter().map(|c| c.name.clone()).collect())
        }
        PhysicalOperator::Compound { output_columns, .. } => {
            Some(output_columns.iter().map(|c| c.name.clone()).collect())
        }
        _ => None,
    }
}

fn is_row_streamable_for_limit(op: &PhysicalOperator) -> bool {
    match op {
        PhysicalOperator::SubqueryScope { input, .. } | PhysicalOperator::Limit { input, .. } => {
            is_row_streamable_for_limit(input)
        }
        PhysicalOperator::Projection { .. } => true,
        _ => false,
    }
}

fn slice_rows(rows: Vec<Vec<Value>>, skip: usize, take: Option<usize>) -> Vec<Vec<Value>> {
    let iter = rows.into_iter().skip(skip);
    match take {
        Some(n) => iter.take(n).collect(),
        None => iter.collect(),
    }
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

pub(super) enum RowidScanBounds {
    Empty,
    Point(i64),
    Range {
        lower: Option<i64>,
        upper: Option<i64>,
        extra_lower: Option<(Value, bool)>,
        extra_upper: Option<(Value, bool)>,
    },
}

pub(super) fn eval_rowid_scan_bounds(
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

pub(super) fn rowid_matches_extra_bounds(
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

pub(super) fn eval_in_probe_keys(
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
        Expr::Literal(_) | Expr::Parameter { .. } => false,
        Expr::Column { .. }
        | Expr::InSubquery { .. }
        | Expr::Exists { .. }
        | Expr::ScalarSubquery(_) => true,
        Expr::Function { args, filter, .. } => {
            args.iter().any(expr_has_column_ref)
                || filter.as_deref().is_some_and(expr_has_column_ref)
        }
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } | Expr::Cast { expr, .. } => {
            expr_has_column_ref(expr)
        }
        Expr::Binary { left, right, .. } => expr_has_column_ref(left) || expr_has_column_ref(right),
        Expr::Between {
            expr, low, high, ..
        } => expr_has_column_ref(expr) || expr_has_column_ref(low) || expr_has_column_ref(high),
        Expr::InList { expr, list, .. } => {
            expr_has_column_ref(expr) || list.iter().any(expr_has_column_ref)
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            operand.as_deref().is_some_and(expr_has_column_ref)
                || when_clauses
                    .iter()
                    .any(|(w, t)| expr_has_column_ref(w) || expr_has_column_ref(t))
                || else_clause.as_deref().is_some_and(expr_has_column_ref)
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            expr_has_column_ref(expr)
                || expr_has_column_ref(pattern)
                || escape.as_deref().is_some_and(expr_has_column_ref)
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
            filter: None,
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
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } | Expr::Cast { expr, .. } => {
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
        Expr::InSubquery { expr, .. } => {
            collect_cols_with_aliases(expr, row_columns, aliases, needed)?;
            needed.fill(true);
            Ok(())
        }
        Expr::Exists { .. } | Expr::ScalarSubquery(_) => {
            needed.fill(true);
            Ok(())
        }
        Expr::Function { args, filter, .. } => {
            for arg in args {
                collect_cols_with_aliases(arg, row_columns, aliases, needed)?;
            }
            if let Some(pred) = filter {
                collect_cols_with_aliases(pred, row_columns, aliases, needed)?;
            }
            Ok(())
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op) = operand {
                collect_cols_with_aliases(op, row_columns, aliases, needed)?;
            }
            for (w, t) in when_clauses {
                collect_cols_with_aliases(w, row_columns, aliases, needed)?;
                collect_cols_with_aliases(t, row_columns, aliases, needed)?;
            }
            if let Some(el) = else_clause {
                collect_cols_with_aliases(el, row_columns, aliases, needed)?;
            }
            Ok(())
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            collect_cols_with_aliases(expr, row_columns, aliases, needed)?;
            collect_cols_with_aliases(pattern, row_columns, aliases, needed)?;
            if let Some(esc) = escape {
                collect_cols_with_aliases(esc, row_columns, aliases, needed)?;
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

fn eval_projection_with_ctx<R: QueryReader>(
    source_rows: Vec<Vec<Value>>,
    row_columns: &[BoundColumn],
    columns: &[crate::planner::ProjectedColumn],
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    let mut rows = Vec::with_capacity(source_rows.len());
    let params = ctx.params;
    for row in source_rows {
        let mut projected = Vec::with_capacity(columns.len());
        for proj in columns {
            let sq = if ctx.has_active_scope(outer) {
                Some(SubqueryEnv { driver: ctx, outer })
            } else {
                None
            };
            projected.push(eval_bound_expr_with_sq(
                &proj.expr,
                row_columns,
                &row,
                &[],
                &[],
                params,
                sq,
            )?);
        }
        rows.push(projected);
    }
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

fn eval_sort_with_ctx<R: QueryReader>(
    source_rows: Vec<Vec<Value>>,
    row_columns: &[BoundColumn],
    order_by: &[crate::sql::OrderByItem],
    projections: &[crate::planner::ProjectedColumn],
    top_n: Option<usize>,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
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
    let params = ctx.params;

    for row in source_rows {
        let mut projected = Vec::with_capacity(projections.len());
        for proj in projections {
            let sq = if ctx.has_active_scope(outer) {
                Some(SubqueryEnv { driver: ctx, outer })
            } else {
                None
            };
            projected.push(eval_bound_expr_with_sq(
                &proj.expr,
                row_columns,
                &row,
                &[],
                &[],
                params,
                sq,
            )?);
        }
        let aliases: Vec<(&str, &Value)> = projections
            .iter()
            .zip(&projected)
            .map(|(p, val)| (p.name.as_str(), val))
            .collect();
        let mut sort_keys = Vec::with_capacity(order_by.len());
        for item in order_by {
            let sq = if ctx.has_active_scope(outer) {
                Some(SubqueryEnv { driver: ctx, outer })
            } else {
                None
            };
            sort_keys.push(eval_bound_expr_with_sq(
                &item.expr,
                row_columns,
                &row,
                &aliases,
                &[],
                params,
                sq,
            )?);
        }
        if let Some(ref mut collector) = top_n_collector {
            collector.push(projected, sort_keys);
        } else {
            entries.push((projected, sort_keys));
        }
    }

    let rows = if let Some(collector) = top_n_collector {
        collector.into_sorted_rows(ctx.stats)
    } else {
        sort_entries(&mut entries, order_by, &collations, ctx.stats);
        entries.into_iter().map(|(row, _)| row).collect()
    };
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

#[allow(clippy::too_many_lines)]
fn eval_row_stream_with_ctx<R: QueryReader>(
    op: &PhysicalOperator,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
) -> Result<Vec<Vec<Value>>, EngineError> {
    match op {
        PhysicalOperator::SubqueryScan { input, .. } => {
            eval_physical_query_with_ctx(input, ctx, outer).map(|r| r.rows)
        }
        PhysicalOperator::CteScan { cte_name, .. } => ctx
            .ctes
            .iter()
            .rev()
            .find(|(name, _)| name.eq_ignore_ascii_case(cte_name))
            .map(|(_, rows)| rows.clone())
            .ok_or_else(|| EngineError::Execution(format!("unknown CTE '{cte_name}'"))),
        PhysicalOperator::Filter {
            input,
            row_columns,
            predicate,
        } => {
            let mut rows = eval_row_stream_with_ctx(input, ctx, outer)?;
            let params = ctx.params;
            let mut write_idx = 0usize;
            for read_idx in 0..rows.len() {
                let sq = if ctx.has_active_scope(outer) {
                    Some(SubqueryEnv { driver: ctx, outer })
                } else {
                    None
                };
                let cond = eval_bound_expr_ref_with_sq(
                    predicate,
                    row_columns,
                    &&rows[read_idx][..],
                    &[],
                    &[],
                    params,
                    sq,
                )?;
                if is_truthy_ref(cond.as_ref()) {
                    if write_idx != read_idx {
                        rows.swap(write_idx, read_idx);
                    }
                    write_idx += 1;
                }
            }
            rows.truncate(write_idx);
            Ok(rows)
        }
        PhysicalOperator::NestedLoopJoin {
            left,
            right,
            join_type,
            left_columns,
            right_columns,
            on,
        } => {
            let left_rows = eval_row_stream_with_ctx(left, ctx, outer)?;
            let right_rows = eval_row_stream_with_ctx(right, ctx, outer)?;
            let mut joined_cols = left_columns.clone();
            joined_cols.extend(right_columns.iter().cloned());
            let params = ctx.params;
            let mut out = Vec::new();
            for lrow in &left_rows {
                let mut matched = false;
                for rrow in &right_rows {
                    let mut combined = Vec::with_capacity(lrow.len() + rrow.len());
                    combined.extend_from_slice(lrow);
                    combined.extend_from_slice(rrow);
                    let ok = match on {
                        Some(pred) => {
                            let sq = if ctx.has_active_scope(outer) {
                                Some(SubqueryEnv { driver: ctx, outer })
                            } else {
                                None
                            };
                            is_truthy(&eval_bound_expr_with_sq(
                                pred,
                                &joined_cols,
                                &combined,
                                &[],
                                &[],
                                params,
                                sq,
                            )?)
                        }
                        None => true,
                    };
                    if ok {
                        out.push(combined);
                        matched = true;
                    }
                }
                if *join_type == JoinType::Left && !matched {
                    let mut combined = Vec::with_capacity(lrow.len() + right_columns.len());
                    combined.extend_from_slice(lrow);
                    combined.resize(lrow.len() + right_columns.len(), Value::Null);
                    out.push(combined);
                }
            }
            Ok(out)
        }
        PhysicalOperator::HashJoin { .. } => {
            let mut stream = super::stream::build_row_stream(op, ctx, outer, 64)?;
            let mut out = Vec::new();
            while let Some(row) = stream.next_row(ctx)? {
                out.push(row);
            }
            Ok(out)
        }
        other => eval_row_stream(other, ctx.reader, ctx.params, ctx.stats),
    }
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
        PhysicalOperator::HashJoin { .. } => {
            let mut ctx = ExecutorSubqueryContext {
                reader,
                params,
                stats,
                subqueries: Vec::new(),
                cache: Vec::new(),
                ctes: Vec::new(),
            };
            let mut stream = super::stream::build_row_stream(op, &mut ctx, &[], 64)?;
            let mut out = Vec::new();
            while let Some(row) = stream.next_row(&mut ctx)? {
                out.push(row);
            }
            Ok(out)
        }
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

pub(super) struct HashBuildEntry {
    pub(super) row_idx: usize,
    pub(super) keys: Vec<Value>,
    pub(super) next: Option<usize>,
}

pub(super) fn keys_equal_collated(lhs: &[Value], rhs: &[Value], specs: &[HashJoinKey]) -> bool {
    lhs.iter()
        .zip(rhs.iter())
        .zip(specs.iter())
        .all(|((l, r), spec)| {
            l.as_ref().sqlite_cmp_collation(r.as_ref(), spec.collation) == std::cmp::Ordering::Equal
        })
}

pub(super) fn hash_join_keys(keys: &[Value], specs: &[HashJoinKey]) -> u64 {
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
pub(super) fn probe_index_nested_loop_row<R: QueryReader, F>(
    lrow: &[Value],
    left_columns: &[BoundColumn],
    right_schema: &TableSchema,
    right_index: Option<&crate::schema::IndexSchema>,
    specs: Option<&[IndexColumnSpec]>,
    right_col_count: usize,
    joined_cols: &[BoundColumn],
    join_type: JoinType,
    lookup_keys: &[(Expr, usize)],
    covering: bool,
    residual_on: Option<&Expr>,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
    on_match: &mut F,
) -> Result<(), EngineError>
where
    F: FnMut(&[Value]) -> Result<(), EngineError>,
{
    let mut probe_vals = Vec::with_capacity(lookup_keys.len());
    let mut has_null = false;
    for (outer_expr, right_col_idx) in lookup_keys {
        let params = ctx.params;
        let sq = if ctx.has_active_scope(outer) {
            Some(SubqueryEnv { driver: ctx, outer })
        } else {
            None
        };
        let raw = eval_bound_expr_with_sq(outer_expr, left_columns, lrow, &[], &[], params, sq)?;
        if matches!(raw, Value::Null) {
            has_null = true;
            break;
        }
        let aff = right_schema.columns[*right_col_idx].affinity;
        probe_vals.push(apply_value_affinity(aff, raw));
    }

    let mut matched = false;
    let mut index_scratch = RecordScratch::new();
    let mut rrow_buf = Vec::with_capacity(right_schema.columns.len());
    let mut combined_buf = Vec::new();
    let rowid_alias = right_schema.rowid_alias_index();

    if !has_null {
        match (right_index, specs) {
            (Some(index), Some(specs)) if covering => {
                let rowid_pos = index.columns.len();
                let need_sq_defer = residual_on.is_some() && ctx.has_active_scope(outer);
                if need_sq_defer {
                    let mut collected_rrows: Vec<Vec<Value>> = Vec::new();
                    let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
                        let rec = index_scratch.parse(payload, None).map_err(|e| {
                            EngineError::Execution(format!("corrupt index record: {e}"))
                        })?;
                        let mut rrow = vec![Value::Null; right_schema.columns.len()];
                        for (pos, idx_col) in index.columns.iter().enumerate() {
                            if let Some(vr) = rec.get_column(pos).map_err(|e| {
                                EngineError::Execution(format!("corrupt index column: {e}"))
                            })? {
                                rrow[idx_col.column_index] = vr.to_owned();
                            }
                        }
                        if let Some(alias_idx) = rowid_alias
                            && let Some(sqlite_types::ValueRef::Integer(rowid)) =
                                rec.get_column(rowid_pos).map_err(|e| {
                                    EngineError::Execution(format!("corrupt index rowid: {e}"))
                                })?
                        {
                            rrow[alias_idx] = Value::Integer(rowid);
                        }
                        collected_rrows.push(rrow);
                        Ok(ScanControl::Continue)
                    };
                    ctx.reader.visit_index_range_stream_with_metrics(
                        IndexSeekRequest {
                            root_page: index.root_page,
                            specs,
                            eq_prefix: &probe_vals,
                            range_lower: None,
                            range_upper: None,
                            reverse: false,
                        },
                        ctx.stats,
                        &mut on_entry,
                    )?;
                    for rrow in &collected_rrows {
                        combined_buf.clear();
                        combined_buf.extend_from_slice(lrow);
                        combined_buf.extend_from_slice(rrow);
                        let ok = match residual_on {
                            Some(pred) => {
                                let params = ctx.params;
                                let sq = if ctx.has_active_scope(outer) {
                                    Some(SubqueryEnv { driver: ctx, outer })
                                } else {
                                    None
                                };
                                is_truthy(&eval_bound_expr_with_sq(
                                    pred,
                                    joined_cols,
                                    &combined_buf,
                                    &[],
                                    &[],
                                    params,
                                    sq,
                                )?)
                            }
                            None => true,
                        };
                        if ok {
                            matched = true;
                            on_match(&combined_buf)?;
                        }
                    }
                } else {
                    let params = ctx.params;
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
                                joined_cols,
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
                    ctx.reader.visit_index_range_stream_with_metrics(
                        IndexSeekRequest {
                            root_page: index.root_page,
                            specs,
                            eq_prefix: &probe_vals,
                            range_lower: None,
                            range_upper: None,
                            reverse: false,
                        },
                        ctx.stats,
                        &mut on_entry,
                    )?;
                }
            }
            (Some(index), Some(specs)) => {
                let mut matched_rowids = Vec::new();
                let rowid_pos = index.columns.len();
                let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
                    let rec = index_scratch.parse(payload, None).map_err(|e| {
                        EngineError::Execution(format!("corrupt index record: {e}"))
                    })?;
                    if let Some(sqlite_types::ValueRef::Integer(rowid)) = rec
                        .get_column(rowid_pos)
                        .map_err(|e| EngineError::Execution(format!("corrupt index rowid: {e}")))?
                    {
                        matched_rowids.push(rowid);
                    }
                    Ok(ScanControl::Continue)
                };
                ctx.reader.visit_index_range_stream_with_metrics(
                    IndexSeekRequest {
                        root_page: index.root_page,
                        specs,
                        eq_prefix: &probe_vals,
                        range_lower: None,
                        range_upper: None,
                        reverse: false,
                    },
                    ctx.stats,
                    &mut on_entry,
                )?;
                for &rowid in &matched_rowids {
                    if let Some(cell) = ctx.reader.lookup_table_row_with_metrics(
                        right_schema.root_page,
                        rowid,
                        ctx.stats,
                    )? {
                        let rrow = materialize_row(right_schema, &cell);
                        combined_buf.clear();
                        combined_buf.extend_from_slice(lrow);
                        combined_buf.extend_from_slice(&rrow);
                        let ok = match residual_on {
                            Some(pred) => {
                                let params = ctx.params;
                                let sq = if ctx.has_active_scope(outer) {
                                    Some(SubqueryEnv { driver: ctx, outer })
                                } else {
                                    None
                                };
                                is_truthy(&eval_bound_expr_with_sq(
                                    pred,
                                    joined_cols,
                                    &combined_buf,
                                    &[],
                                    &[],
                                    params,
                                    sq,
                                )?)
                            }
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
                    && let Some(cell) = ctx.reader.lookup_table_row_with_metrics(
                        right_schema.root_page,
                        *rowid,
                        ctx.stats,
                    )?
                {
                    let rrow = materialize_row(right_schema, &cell);
                    combined_buf.clear();
                    combined_buf.extend_from_slice(lrow);
                    combined_buf.extend_from_slice(&rrow);
                    let ok = match residual_on {
                        Some(pred) => {
                            let params = ctx.params;
                            let sq = if ctx.has_active_scope(outer) {
                                Some(SubqueryEnv { driver: ctx, outer })
                            } else {
                                None
                            };
                            is_truthy(&eval_bound_expr_with_sq(
                                pred,
                                joined_cols,
                                &combined_buf,
                                &[],
                                &[],
                                params,
                                sq,
                            )?)
                        }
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
        combined_buf.resize(lrow.len() + right_col_count, Value::Null);
        on_match(&combined_buf)?;
    }

    Ok(())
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
    let mut ctx = ExecutorSubqueryContext {
        reader,
        params,
        stats,
        subqueries: Vec::new(),
        cache: Vec::new(),
        ctes: Vec::new(),
    };
    for lrow in &left_rows {
        probe_index_nested_loop_row(
            lrow,
            left_columns,
            right_schema,
            right_index,
            specs.as_deref(),
            right_columns.len(),
            &joined_cols,
            join_type,
            lookup_keys,
            covering,
            residual_on,
            &mut ctx,
            &[],
            on_match,
        )?;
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

pub(super) fn materialize_index_entry<R: QueryReader>(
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

pub(super) fn eval_limit_int(
    expr: &Expr,
    clause: &str,
    params: &[Value],
) -> Result<i64, EngineError> {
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
