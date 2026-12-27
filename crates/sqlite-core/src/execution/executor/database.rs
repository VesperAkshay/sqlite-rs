use super::{
    CacheStats, Catalog, DEFAULT_CACHE_CAPACITY, DatabaseStats, DeferredSession, Duration,
    EngineError, ExecutionResult, ExecutionStats, InsertPlanCache, JournalStore, LockableStore,
    MemoryJournalStore, MemoryPageStore, NEXT_DATABASE_ID, Ordering, PageSize, Pager, Params, Path,
    PreparedStatement, QueryResult, ReadSession, ReadTransaction, Row, Rows, RowsReader,
    SchemaState, TransactionManager, TransactionSession, WritablePageStore, WriteTransaction,
    collect_exactly_one_row, collect_optional_row, ensure_compiled_plan, is_returning_dml_stmt,
    open_rows_from_plan, parse_statement_for_prepare, validate_preparable_statement,
    validate_query_statement,
};
#[cfg(not(target_arch = "wasm32"))]
use sqlite_journal::FileJournalStore;
#[cfg(not(target_arch = "wasm32"))]
use sqlite_storage::DatabaseFile;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum LockMode {
    Normal,
    Exclusive,
}
/// Embedded SQL database engine owning storage, journaling, transaction, and schema state.
pub struct Database<S: LockableStore, J> {
    pub(super) attached: super::attached::Registry,
    pub(super) default_mode: LockMode,
    pub(super) runtime: crate::runtime::Runtime,
    pub(super) db_id: u64,
    pub(super) tx_manager: TransactionManager<S, J>,
    pub(in crate::execution::executor) schema: SchemaState,
    pub(super) last_execution_stats: ExecutionStats,
    pub(super) session_counters: (i64, usize),
    pub(super) foreign_keys_enabled: bool,
    pub(super) recursive_triggers: bool,
    pub(super) max_operator_memory: usize,
    pub(super) temp_store: crate::execution::TempStore,
    pub(super) max_temp_spill_bytes: Option<usize>,
    pub(super) temp_dir: Option<std::path::PathBuf>,
    pub(super) cache_setting: i32,
    pub(super) pending_size: Option<sqlite_storage::PageSize>,
    pub(super) pending_auto_vacuum: Option<sqlite_types::AutoVacuumMode>,
    pub(super) query_only: bool,
    pub(super) db_path: Option<std::path::PathBuf>,
}

#[cfg(not(target_arch = "wasm32"))]
impl Database<DatabaseFile, FileJournalStore> {
    /// Creates a new empty SQLite database file on disk and opens it.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the file already exists or initialization fails.
    pub fn create<P: AsRef<Path>>(path: P, page_size: PageSize) -> Result<Self, EngineError> {
        let path_ref = path.as_ref();
        let store = DatabaseFile::create(path_ref, page_size)?;
        let journal = FileJournalStore::for_database(path_ref);
        let mut db = Self::from_parts(store, journal, DEFAULT_CACHE_CAPACITY)?;
        db.db_path =
            Some(std::fs::canonicalize(path_ref).unwrap_or_else(|_| path_ref.to_path_buf()));
        Ok(db)
    }

    /// Opens an existing SQLite database file on disk, recovering any hot journal first.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the database cannot be opened or its schema cannot be loaded.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, EngineError> {
        let path_ref = path.as_ref();
        let store = DatabaseFile::open_read_write(path_ref)?;
        let journal = FileJournalStore::for_database(path_ref);
        let mut db = Self::from_parts(store, journal, DEFAULT_CACHE_CAPACITY)?;
        db.db_path =
            Some(std::fs::canonicalize(path_ref).unwrap_or_else(|_| path_ref.to_path_buf()));
        Ok(db)
    }

    /// Opens an existing SQLite database file on disk in read-only mode without modifying it.
    ///
    /// # Errors
    /// Returns [`EngineError`] if the database cannot be opened or a hot journal requires write recovery.
    pub fn open_read_only<P: AsRef<Path>>(path: P) -> Result<Self, EngineError> {
        let path_ref = path.as_ref();
        let store = DatabaseFile::open(path_ref)?;
        let journal = FileJournalStore::for_database(path_ref);
        let mut db = Self::from_parts(store, journal, DEFAULT_CACHE_CAPACITY)?;
        db.db_path =
            Some(std::fs::canonicalize(path_ref).unwrap_or_else(|_| path_ref.to_path_buf()));
        Ok(db)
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
    /// Opens an independent copy of a complete UTF-8 Format 3 image.
    ///
    /// # Errors
    /// Returns an error for an empty, malformed or unsupported database.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, EngineError> {
        if bytes.len() < 100 {
            return Err(EngineError::Execution("truncated database image".into()));
        }
        let store = MemoryPageStore::from_bytes(bytes.to_vec())?;
        Self::from_parts(store, MemoryJournalStore::new(), DEFAULT_CACHE_CAPACITY)
    }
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
    hooks: Option<std::sync::Arc<dyn sqlite_storage::PlatformHooks>>,
    read_only: bool,
    create_if_missing: bool,
    page_size: Option<PageSize>,
    cache_capacity: usize,
    max_dirty_pages: Option<usize>,
    busy_timeout: Duration,
    max_operator_memory: usize,
    temp_store: crate::execution::TempStore,
    max_temp_spill_bytes: Option<usize>,
    temp_dir: Option<std::path::PathBuf>,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

/// Open options bound to a virtual filesystem.
pub struct VfsOptions(OpenOptions, std::sync::Arc<dyn sqlite_storage::Vfs>);
impl VfsOptions {
    /// Open the named database and recover its virtual sidecars.
    /// # Errors
    /// Fails on inaccessible files, invalid headers or recovery errors.
    pub fn open(
        self,
        path: impl AsRef<Path>,
    ) -> Result<Database<sqlite_storage::VfsPages, sqlite_journal::VfsLog>, EngineError> {
        let Self(opts, fs) = self;
        let path = path.as_ref();
        let pages = sqlite_storage::VfsPages::open(
            fs.clone(),
            path,
            opts.create_if_missing,
            !opts.read_only,
            opts.page_size.unwrap_or(PageSize::new(4096)?),
        )?;
        let journal =
            sqlite_journal::VfsLog::new(fs.clone(), sqlite_journal::journal_path_for(path));
        let wal = sqlite_journal::VfsLog::new(fs.clone(), sqlite_journal::wal_path_for(path));
        let mut db = Database::open_with_wal(pages, journal, Box::new(wal), opts.cache_capacity)?;
        db.set_busy_timeout(opts.busy_timeout);
        db.set_temp_store(crate::execution::TempStore::Memory);
        db.set_max_operator_memory(opts.max_operator_memory);
        if let Some(n) = opts.max_dirty_pages {
            db.set_max_dirty_pages(n);
        }
        if let Some(hooks) = opts.hooks {
            db.set_platform_hooks(hooks);
        }
        db.db_path = Some(path.into());
        db.attached.vfs = Some(fs);
        Ok(db)
    }
}
impl OpenOptions {
    /// Select virtual file services after setting connection options.
    #[must_use]
    pub fn vfs(self, fs: std::sync::Arc<dyn sqlite_storage::Vfs>) -> VfsOptions {
        VfsOptions(self, fs)
    }

    /// Select application-provided time and random services.
    #[must_use]
    pub fn platform_hooks(
        mut self,
        hooks: std::sync::Arc<dyn sqlite_storage::PlatformHooks>,
    ) -> Self {
        self.hooks = Some(hooks);
        self
    }

    /// Creates a new [`OpenOptions`] with read-write, create-if-missing, 4096-byte pages,
    /// default cache capacity, and zero busy timeout.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            hooks: None,
            read_only: false,
            create_if_missing: true,
            page_size: None,
            cache_capacity: DEFAULT_CACHE_CAPACITY,
            max_dirty_pages: None,
            busy_timeout: Duration::ZERO,
            max_operator_memory: crate::execution::DEFAULT_MAX_OPERATOR_MEMORY,
            temp_store: crate::execution::TempStore::Default,
            max_temp_spill_bytes: None,
            temp_dir: None,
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

    /// Sets the maximum number of dirty pages held in memory before spilling to disk.
    #[must_use]
    pub const fn max_dirty_pages(mut self, pages: usize) -> Self {
        self.max_dirty_pages = Some(pages);
        self
    }

    /// Sets the lock acquisition busy timeout.
    #[must_use]
    pub const fn busy_timeout(mut self, timeout: Duration) -> Self {
        self.busy_timeout = timeout;
        self
    }

    /// Sets the per-operator memory budget (in bytes) for buffered query operators (`HashJoin`,
    /// `Sort`, `Aggregate`, `Distinct`, `Window`). `0` disables the limit.
    #[must_use]
    pub const fn max_operator_memory(mut self, bytes: usize) -> Self {
        self.max_operator_memory = bytes;
        self
    }

    /// Sets the temporary spill storage mode (`PRAGMA temp_store`).
    #[must_use]
    pub const fn temp_store(mut self, mode: crate::execution::TempStore) -> Self {
        self.temp_store = mode;
        self
    }

    /// Sets an upper bound on total temporary spill bytes written per query.
    #[must_use]
    pub const fn max_temp_spill_bytes(mut self, bytes: usize) -> Self {
        self.max_temp_spill_bytes = Some(bytes);
        self
    }

    /// Sets a custom directory for temporary spill files (defaults to `std::env::temp_dir()`).
    #[must_use]
    pub fn temp_dir<P: AsRef<Path>>(mut self, dir: P) -> Self {
        self.temp_dir = Some(dir.as_ref().to_path_buf());
        self
    }

    #[cfg(not(target_arch = "wasm32"))]
    /// Opens or creates the database at `path` using the configured options.
    ///
    /// # Errors
    /// Returns [`EngineError`] if opening, creating, or loading `sqlite_schema` fails.
    pub fn open<P: AsRef<Path>>(
        self,
        path: P,
    ) -> Result<Database<DatabaseFile, FileJournalStore>, EngineError> {
        let path_ref = path.as_ref();
        let store = sqlite_storage::StdFsVfs.open_database(
            path_ref,
            self.read_only,
            self.create_if_missing,
            self.page_size,
        )?;
        let journal = FileJournalStore::for_database(path_ref);
        let mut tx_manager = TransactionManager::open_with_busy_timeout(
            store,
            journal,
            self.cache_capacity,
            self.busy_timeout,
        )?;
        if !self.busy_timeout.is_zero() {
            tx_manager.set_busy_timeout(self.busy_timeout);
        }
        let mut db = Database::from_tx_manager(tx_manager)?;
        if let Some(hooks) = self.hooks {
            db.set_platform_hooks(hooks);
        }
        if let Some(max_dirty) = self.max_dirty_pages {
            db.set_max_dirty_pages(max_dirty);
        }
        db.set_max_operator_memory(self.max_operator_memory);
        db.set_temp_store(self.temp_store);
        db.max_temp_spill_bytes = self.max_temp_spill_bytes;
        db.temp_dir = self.temp_dir;
        db.db_path =
            Some(std::fs::canonicalize(path_ref).unwrap_or_else(|_| path_ref.to_path_buf()));
        Ok(db)
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    /// Clone the thread-safe cancellation signal for this connection.
    #[must_use]
    pub fn interrupt_handle(&self) -> crate::InterruptHandle {
        self.runtime.interrupt.clone()
    }
    /// Invoke a progress callback every n execution checks. Return true to cancel.
    /// A zero interval unregisters the callback.
    pub fn set_progress_handler(
        &mut self,
        n_steps: usize,
        callback: impl FnMut() -> bool + Send + 'static,
    ) {
        self.runtime.callbacks_mut().progress = if n_steps == 0 {
            None
        } else {
            Some((
                n_steps,
                std::sync::Arc::new(std::sync::Mutex::new(callback)),
            ))
        };
    }
    /// Remove the progress callback.
    pub fn clear_progress_handler(&mut self) {
        self.runtime.callbacks_mut().progress = None;
    }
    /// Read connection budgets.
    #[must_use]
    pub const fn limits(&self) -> crate::Limits {
        self.runtime.limits
    }
    /// Configure execution budgets for subsequent statements.
    pub const fn set_limits(&mut self, limits: crate::Limits) {
        self.runtime.limits = limits;
        self.tx_manager.max_pages = limits.max_page_count;
    }
    /// Select connection time and random services.
    pub fn set_platform_hooks(&mut self, hooks: std::sync::Arc<dyn sqlite_storage::PlatformHooks>) {
        self.tx_manager.set_platform_hooks(hooks.clone());
        self.runtime.callbacks_mut().hooks = Some(hooks);
    }

    /// Copies a single committed snapshot including pages visible in the WAL.
    ///
    /// # Errors
    /// Fails if the snapshot cannot be pinned, read or represented in memory.
    pub fn serialize(&mut self) -> Result<Vec<u8>, EngineError> {
        let tx = self.tx_manager.begin_read()?;
        let size = tx.page_size().as_usize();
        let count = tx.page_count();
        let len = (count as usize)
            .checked_mul(size)
            .ok_or_else(|| EngineError::Execution("database too large".into()))?;
        let mut image = Vec::new();
        image
            .try_reserve_exact(len)
            .map_err(|_| EngineError::Execution("database too large".into()))?;
        for id in 1..=count {
            tx.with_page(sqlite_storage::PageId::new(id)?, |page| {
                image.extend_from_slice(page);
            })?;
        }
        // A standalone snapshot has no sidecar. Record the logical size, even
        // when the main file has yet to catch up with the latest WAL commit.
        if image.len() >= 100 {
            image[18..20].fill(1);
            image[28..32].copy_from_slice(&count.to_be_bytes());
            image.copy_within(24..28, 92);
        }
        Ok(image)
    }

    /// Constructs a [`Database`] from explicit storage, journal, and pager capacity.
    ///
    /// # Errors
    /// Returns [`EngineError`] if opening the transaction manager or loading `sqlite_schema` fails.
    pub fn from_parts(store: S, journal: J, cache_capacity: usize) -> Result<Self, EngineError> {
        let tx_manager = TransactionManager::open(store, journal, cache_capacity)?;
        Self::from_tx_manager(tx_manager)
    }

    /// Constructs a [`Database`] using an explicit [`sqlite_journal::WalStore`] implementation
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
        // Defer schema resolution until callers can register file-specific collations.
        let (catalog, stats, loaded_schema_cookie) = match Catalog::load(&mut tx_manager) {
            Ok(cat) => {
                let stats = cat.load_stats(&mut tx_manager)?;
                (cat, stats, tx_manager.pager().current_schema_cookie())
            }
            Err(crate::SchemaError::InvalidIndexDefinition(msg))
                if msg.starts_with("no such collation sequence:") =>
            {
                (Catalog::default(), DatabaseStats::default(), None)
            }
            Err(e) => return Err(e.into()),
        };
        Ok(Self {
            default_mode: LockMode::Normal,
            runtime: crate::runtime::Runtime::default(),
            db_id: NEXT_DATABASE_ID.fetch_add(1, Ordering::Relaxed),
            tx_manager,
            schema: SchemaState::new(catalog, stats, loaded_schema_cookie),
            last_execution_stats: ExecutionStats::default(),
            session_counters: (0, 0),
            foreign_keys_enabled: false,
            recursive_triggers: false,
            max_operator_memory: crate::execution::DEFAULT_MAX_OPERATOR_MEMORY,
            temp_store: crate::execution::TempStore::Default,
            max_temp_spill_bytes: None,
            temp_dir: None,
            cache_setting: -2000,
            pending_size: None,
            pending_auto_vacuum: None,
            query_only: false,
            db_path: None,
            attached: super::attached::Registry::default(),
        })
    }

    /// Returns the configured per-operator memory budget in bytes (`0` = unlimited).
    #[must_use]
    pub const fn max_operator_memory(&self) -> usize {
        self.max_operator_memory
    }

    /// Sets the per-operator memory budget in bytes (`0` = unlimited).
    pub const fn set_max_operator_memory(&mut self, bytes: usize) {
        self.max_operator_memory = bytes;
    }

    /// Sets the maximum number of dirty pages held in memory before spilling to disk.
    pub fn set_max_dirty_pages(&mut self, pages: usize) {
        self.tx_manager.set_max_dirty_pages(pages);
    }

    /// Returns the dirty-page and subjournal spill statistics for the latest transaction.
    #[must_use]
    pub const fn last_dirty_page_spill_stats(&self) -> super::DirtyPageSpillStats {
        self.tx_manager.dirty_page_spill_stats()
    }

    /// Returns persistent B-tree write cursor telemetry.
    #[must_use]
    pub fn cursor_write_stats(&self) -> super::CursorWriteStats {
        self.tx_manager.cursor_write_stats()
    }

    /// Returns the configured temporary storage mode (`PRAGMA temp_store`).
    #[must_use]
    pub const fn temp_store(&self) -> crate::execution::TempStore {
        self.temp_store
    }

    /// Sets the temporary storage mode (`PRAGMA temp_store`).
    pub const fn set_temp_store(&mut self, mode: crate::execution::TempStore) {
        self.temp_store = mode;
    }

    /// Sets the maximum total temporary spill bytes allowed per query (`None` = unlimited).
    pub const fn set_max_temp_spill_bytes(&mut self, bytes: Option<usize>) {
        self.max_temp_spill_bytes = bytes;
    }

    /// Sets a custom directory for temporary spill files (`None` = `std::env::temp_dir()`).
    pub fn set_temp_dir(&mut self, dir: Option<std::path::PathBuf>) {
        self.temp_dir = dir;
    }

    pub(crate) fn spill_config(&self) -> crate::execution::spill::SpillConfig {
        crate::execution::spill::SpillConfig {
            work_mem_bytes: self.max_operator_memory,
            max_spill_bytes: self.max_temp_spill_bytes,
            temp_store: self.temp_store,
            is_memory_db: self.tx_manager.is_in_memory(),
            temp_dir: self.temp_dir.clone(),
        }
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

    /// Returns `true` if `PRAGMA query_only` is enabled on this connection.
    #[must_use]
    pub const fn is_query_only(&self) -> bool {
        self.query_only
    }

    /// Enables or disables `PRAGMA query_only` on this connection.
    pub const fn set_query_only(&mut self, enabled: bool) {
        self.query_only = enabled;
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
        let _scope = self.runtime.start(sql)?;
        #[cfg(feature = "write-profile")]
        let prepare_started = std::time::Instant::now();
        #[cfg(feature = "write-profile")]
        let parse_started = std::time::Instant::now();
        let routed = self.attached.active() || super::attached::special(sql);
        let parsed = if routed {
            let input = crate::sql::namespace::Input::new(sql)?;
            match input.command()? {
                crate::sql::namespace::Command::Attach(expr, _) => {
                    parse_statement_for_prepare(&format!("SELECT {expr}"))?
                }
                _ => parse_statement_for_prepare(&input.normalized()?)?,
            }
        } else {
            parse_statement_for_prepare(sql)?
        };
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
        stmt.original_sql = Some(sql.to_owned());
        stmt.routed = routed;
        if routed {
            return Ok(stmt);
        }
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
    /// Starts an interactive deferred transaction pinning the current snapshot on first
    /// read (MVCC snapshot in WAL mode) and upgrading lazily on the first mutating SQL
    /// statement (`BusySnapshot` if a concurrent writer committed meanwhile).
    ///
    /// # Errors
    /// Returns [`EngineError`] if acquiring a `Shared` lock or refreshing schema fails.
    pub fn begin_deferred(&mut self) -> Result<DeferredSession<'_, S, J>, EngineError> {
        self.begin_transaction(crate::TransactionMode::Deferred)
    }

    /// Opens an interactive transaction using the requested SQL BEGIN mode.
    ///
    /// # Errors
    /// Returns an error if the requested writer lock or schema cannot be acquired.
    pub fn begin_transaction(
        &mut self,
        mode: crate::TransactionMode,
    ) -> Result<DeferredSession<'_, S, J>, EngineError> {
        let tx = ActiveDeferredTx::start(&mut self.tx_manager, &mut self.schema, mode)?;
        Ok(DeferredSession {
            runtime: self.runtime.clone(),
            tx: Some(tx),
            schema: &mut self.schema,
            last_execution_stats: &mut self.last_execution_stats,
            session_counters: &mut self.session_counters,
            insert_cache: InsertPlanCache::new(),
            insert_ops: Vec::new(),
            savepoints: Vec::new(),
            foreign_keys_enabled: self.foreign_keys_enabled,
            query_only: self.query_only,
            db_path: self.db_path.clone(),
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
        let _scope = self.runtime.enter();
        if self.query_only {
            return Err(EngineError::Execution(
                "attempt to write a readonly database".to_owned(),
            ));
        }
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
                savepoints: Vec::new(),
                foreign_keys_enabled: self.foreign_keys_enabled,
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
        let _scope = self.runtime.enter();
        if stmt.db_id != self.db_id {
            return Err(EngineError::Execution(
                "prepared statement belongs to a different Database instance".to_owned(),
            ));
        }
        if self.attached.active() || stmt.routed {
            if !is_returning_dml_stmt(&stmt.statement) {
                validate_query_statement(&stmt.statement)?;
            }
            params.bind_to(stmt)?;
            return match self.execute_prepared(stmt)? {
                ExecutionResult::Query(qr) => Ok(Rows::from_query_result(
                    qr,
                    self.session_counters,
                    Some(&mut self.last_execution_stats),
                )),
                _ => Err(EngineError::Execution(
                    "statement did not produce rows".into(),
                )),
            };
        }
        if is_returning_dml_stmt(&stmt.statement) {
            params.bind_to(stmt)?;
            return match self.execute_prepared(stmt)? {
                ExecutionResult::Query(qr) => Ok(Rows::from_query_result(
                    qr,
                    self.session_counters,
                    Some(&mut self.last_execution_stats),
                )),
                _ => Err(EngineError::Execution(
                    "RETURNING statement did not produce query rows".to_owned(),
                )),
            };
        }
        validate_query_statement(&stmt.statement)?;
        params.bind_to(stmt)?;
        let spill_config = self.spill_config();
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
        let mut rows = open_rows_from_plan(
            RowsReader::OwnedRead(rtx),
            &self.schema.catalog,
            &plan,
            bound_params,
            batch_hint,
            self.session_counters,
            Some(&mut self.last_execution_stats),
        )?;
        rows.set_spill_config(spill_config);
        Ok(rows)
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
        let _scope = self.runtime.enter();
        if self.query_only {
            return Err(
                EngineError::Execution("attempt to write a readonly database".to_owned()).into(),
            );
        }
        let db_id = self.db_id;
        let tx = self.tx_manager.begin().map_err(EngineError::from)?;
        if let Err(err) = self.schema.refresh_in_tx(&tx) {
            let _ = tx.rollback();
            return Err(err.into());
        }
        let prev_gen = self.schema.catalog_generation;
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
                savepoints: Vec::new(),
                foreign_keys_enabled: self.foreign_keys_enabled,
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
            let current_cookie = self.tx_manager.pager().current_schema_cookie();
            if self.schema.catalog_generation == prev_gen
                && current_cookie != self.schema.loaded_schema_cookie
            {
                let _ = self.schema.reload(&mut self.tx_manager);
            } else {
                self.schema.loaded_schema_cookie = current_cookie;
            }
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
        let _scope = self.runtime.enter();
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

pub(super) enum ActiveDeferredTx<'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    Pending(&'tx mut TransactionManager<S, J>),
    Read(ReadTransaction<'tx, S, J>),
    Write(WriteTransaction<'tx, S, J>),
}
