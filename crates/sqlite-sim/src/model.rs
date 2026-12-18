//! Stateful deterministic shadow model tracking tables, columns, indexes,
//! prepared statement templates, and transactional checkpoints (`ROLLBACK` restore).

use std::collections::BTreeMap;

use crate::op::ColumnSpec;

/// Shadow metadata for a live table.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct ShadowTable {
    /// Current table name.
    pub name: String,
    /// Ordered columns.
    pub columns: Vec<ColumnSpec>,
    /// Rowid key counter used to keep generated inserts mostly unique.
    pub next_rowid: i64,
    /// Known inserted primary keys (for point-lookup/update/delete targeting).
    pub sample_rowids: Vec<i64>,
    /// Set once a rowid `>= i64::MAX - 1024` has been assigned so differential traces avoid
    /// `NULL`/auto-rowid inserts that trigger SQLite's nondeterministic `sqlite3_randomness()`.
    pub near_max_rowid: bool,
    /// Whether this table was created with `STRICT`.
    pub strict: bool,
    /// Whether this table was created with `WITHOUT ROWID`.
    pub without_rowid: bool,
    /// Optional generated column name (excluded from direct INSERT/UPDATE target lists).
    pub has_generated: bool,
}

/// Shadow metadata for an explicit secondary index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowIndex {
    /// Index name.
    pub name: String,
    /// Owning table name.
    pub table: String,
    /// Indexed column name.
    pub column: String,
    /// Whether `UNIQUE` was specified.
    pub unique: bool,
    /// Optional partial index `WHERE` predicate.
    pub partial_where: Option<String>,
}

/// Shadow metadata for a live SQL view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowView {
    /// View name.
    pub name: String,
    /// Underlying source table name.
    pub source_table: String,
    /// Exposed column names.
    pub columns: Vec<String>,
    /// Whether this view has at least one `INSTEAD OF` trigger attached.
    pub has_instead_of_trigger: bool,
}

/// Shadow metadata for a prepared statement slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowPrepared {
    /// Table targeted by this prepared statement (used to guard valid reuse vs DDL tests).
    pub target_table: String,
    /// Parameterized SQL template.
    pub sql: String,
    /// Ordered slot names (`""` for `?`/`?NNN`, or `:name`/`@name`/`$name`).
    pub param_names: Vec<String>,
    /// Corresponding column types for generating type-matched bindings.
    pub param_types: Vec<String>,
    /// Whether this prepared statement returns rows (`SELECT`/`PRAGMA`).
    pub is_query: bool,
    /// Whether query order is deterministic (`ORDER BY` on PK / unique key).
    pub ordered_query: bool,
}

#[derive(Debug, Clone)]
struct ShadowSnapshot {
    tables: BTreeMap<String, ShadowTable>,
    indexes: BTreeMap<String, ShadowIndex>,
    views: BTreeMap<String, ShadowView>,
    triggers: BTreeMap<String, String>,
    analyzed: bool,
    user_version: i32,
    application_id: i32,
}

/// Deterministic shadow database & transaction state used by [`crate::generator`].
///
/// Uses `BTreeMap` exclusively for cross-OS determinism and snapshots state upon
/// entering `BEGIN` / `WithTransactionBatch` so `ROLLBACK` restores the exact pre-tx schema.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)]
pub struct ShadowState {
    /// Live tables keyed by lowercased name.
    pub tables: BTreeMap<String, ShadowTable>,
    /// Live explicit indexes keyed by lowercased name.
    pub indexes: BTreeMap<String, ShadowIndex>,
    /// Live views keyed by lowercased name.
    pub views: BTreeMap<String, ShadowView>,
    /// Live triggers keyed by lowercased trigger name, mapped to owning table name.
    pub triggers: BTreeMap<String, String>,
    /// Prepared statement slots keyed by logical slot index.
    pub prepared: BTreeMap<usize, ShadowPrepared>,
    /// Whether an explicit transaction (`BEGIN` or auto-savepoint) is currently open.
    pub in_tx: bool,
    /// Whether `in_tx` was auto-started by `SAVEPOINT` outside an explicit `BEGIN`.
    pub savepoint_started_tx: bool,
    /// Whether `PRAGMA foreign_keys = ON` is currently active.
    pub foreign_keys_enabled: bool,
    /// Whether `ANALYZE` has populated `sqlite_stat1`.
    pub analyzed: bool,
    /// Tracked `user_version` header field.
    pub user_version: i32,
    /// Tracked `application_id` header field.
    pub application_id: i32,
    /// Monotonic identifier counter for generating fresh object names.
    pub next_ident_id: u64,
    /// Whether `ReopenMainHandle` has been emitted (resets `last_insert_rowid`/`changes` on Rust only).
    pub reopened_once: bool,
    /// Whether `VACUUM` ran since the last `INSERT` (SQLite C `VACUUM` overwrites
    /// `last_insert_rowid()` with its internal `sqlite_schema` copy row count).
    pub vacuumed_since_dml: bool,
    checkpoint: Option<ShadowSnapshot>,
    savepoints: Vec<(String, ShadowSnapshot)>,
}

impl Default for ShadowState {
    fn default() -> Self {
        Self::new()
    }
}

impl ShadowState {
    /// Creates an empty initial [`ShadowState`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            tables: BTreeMap::new(),
            indexes: BTreeMap::new(),
            views: BTreeMap::new(),
            triggers: BTreeMap::new(),
            prepared: BTreeMap::new(),
            in_tx: false,
            savepoint_started_tx: false,
            foreign_keys_enabled: false,
            analyzed: false,
            user_version: 0,
            application_id: 0,
            next_ident_id: 1,
            reopened_once: false,
            vacuumed_since_dml: false,
            checkpoint: None,
            savepoints: Vec::new(),
        }
    }

    /// Allocates the next unique table/index/column suffix cleanly.
    pub fn alloc_id(&mut self) -> u64 {
        let id = self.next_ident_id;
        self.next_ident_id = self.next_ident_id.saturating_add(1);
        id
    }

    fn take_snapshot(&self) -> ShadowSnapshot {
        ShadowSnapshot {
            tables: self.tables.clone(),
            indexes: self.indexes.clone(),
            views: self.views.clone(),
            triggers: self.triggers.clone(),
            analyzed: self.analyzed,
            user_version: self.user_version,
            application_id: self.application_id,
        }
    }

    fn restore_snapshot(&mut self, snap: ShadowSnapshot) {
        self.tables = snap.tables;
        self.indexes = snap.indexes;
        self.views = snap.views;
        self.triggers = snap.triggers;
        self.analyzed = snap.analyzed;
        self.user_version = snap.user_version;
        self.application_id = snap.application_id;
    }

    /// Enters a transaction checkpoint (called on `Begin` or `WithTransactionBatch`).
    pub fn enter_tx(&mut self) {
        self.checkpoint = Some(self.take_snapshot());
        self.in_tx = true;
        self.savepoint_started_tx = false;
        self.savepoints.clear();
    }

    /// Commits the active transaction checkpoint cleanly.
    pub fn commit_tx(&mut self) {
        self.checkpoint = None;
        self.in_tx = false;
        self.savepoint_started_tx = false;
        self.savepoints.clear();
    }

    /// Restores schema and sample state to the pre-transaction snapshot (`ROLLBACK` / aborted batch).
    pub fn rollback_tx(&mut self) {
        if let Some(snap) = self.checkpoint.take() {
            self.restore_snapshot(snap);
        }
        self.in_tx = false;
        self.savepoint_started_tx = false;
        self.savepoints.clear();
    }

    /// Returns the number of active savepoints on the stack.
    #[must_use]
    pub fn savepoint_count(&self) -> usize {
        self.savepoints.len()
    }

    /// Returns the name of the active savepoint at `idx`.
    #[must_use]
    pub fn savepoint_name(&self, idx: usize) -> Option<&str> {
        self.savepoints.get(idx).map(|(n, _)| n.as_str())
    }

    /// Pushes a savepoint onto the stack, auto-starting a deferred transaction if outside `BEGIN`.
    pub fn push_savepoint(&mut self, name: &str) {
        if !self.in_tx {
            self.enter_tx();
            self.savepoint_started_tx = true;
        }
        self.savepoints
            .push((name.to_owned(), self.take_snapshot()));
    }

    /// Releases the most recent matching savepoint (and any inner savepoints above it).
    pub fn release_savepoint(&mut self, name: &str) {
        if let Some(pos) = self
            .savepoints
            .iter()
            .rposition(|(n, _)| n.eq_ignore_ascii_case(name))
        {
            self.savepoints.truncate(pos);
            if self.savepoints.is_empty() && self.savepoint_started_tx {
                self.commit_tx();
            }
        }
    }

    /// Rolls back to the most recent matching savepoint, keeping that savepoint active.
    pub fn rollback_to_savepoint(&mut self, name: &str) {
        if let Some(pos) = self
            .savepoints
            .iter()
            .rposition(|(n, _)| n.eq_ignore_ascii_case(name))
        {
            let snap = self.savepoints[pos].1.clone();
            self.restore_snapshot(snap);
            self.savepoints.truncate(pos + 1);
        }
    }

    /// Inserts a newly created view into shadow state.
    pub fn create_view(&mut self, view: ShadowView) {
        self.views.insert(view.name.to_ascii_lowercase(), view);
    }

    /// Drops a view and any `INSTEAD OF` triggers attached to it from shadow state.
    pub fn drop_view(&mut self, name: &str) {
        self.views.remove(&name.to_ascii_lowercase());
        self.triggers
            .retain(|_, tbl| !tbl.eq_ignore_ascii_case(name));
    }

    /// Drops a column from `table_name` in shadow state.
    pub fn drop_column(&mut self, table_name: &str, col_name: &str) {
        if let Some(tbl) = self.tables.get_mut(&table_name.to_ascii_lowercase()) {
            tbl.columns
                .retain(|c| !c.name.eq_ignore_ascii_case(col_name));
        }
    }

    /// Inserts a newly created table into shadow state.
    pub fn create_table(&mut self, table: ShadowTable) {
        self.tables.insert(table.name.to_ascii_lowercase(), table);
    }

    /// Inserts a newly created trigger into shadow state.
    pub fn create_trigger(&mut self, name: &str, table: String) {
        self.triggers.insert(name.to_ascii_lowercase(), table);
    }

    /// Drops a trigger from shadow state.
    pub fn drop_trigger(&mut self, name: &str) {
        self.triggers.remove(&name.to_ascii_lowercase());
    }

    /// Drops a table and any owning indexes/triggers from shadow state.
    pub fn drop_table(&mut self, name: &str) {
        let key = name.to_ascii_lowercase();
        self.tables.remove(&key);
        self.indexes
            .retain(|_, idx| !idx.table.eq_ignore_ascii_case(name));
        self.triggers
            .retain(|_, tbl| !tbl.eq_ignore_ascii_case(name));
    }

    /// Inserts an explicit index into shadow state.
    pub fn create_index(&mut self, idx: ShadowIndex) {
        self.indexes.insert(idx.name.to_ascii_lowercase(), idx);
    }

    /// Drops an explicit index from shadow state.
    pub fn drop_index(&mut self, name: &str) {
        self.indexes.remove(&name.to_ascii_lowercase());
    }

    /// Renames a table and updates dependent shadow index/prepared references.
    pub fn rename_table(&mut self, old_name: &str, new_name: &str) {
        let old_key = old_name.to_ascii_lowercase();
        if let Some(mut tbl) = self.tables.remove(&old_key) {
            new_name.clone_into(&mut tbl.name);
            self.tables.insert(new_name.to_ascii_lowercase(), tbl);
        }
        for idx in self.indexes.values_mut() {
            if idx.table.eq_ignore_ascii_case(old_name) {
                new_name.clone_into(&mut idx.table);
            }
        }
        for tbl in self.triggers.values_mut() {
            if tbl.eq_ignore_ascii_case(old_name) {
                new_name.clone_into(tbl);
            }
        }
    }

    /// Renames a column in `table_name` and updates index column metadata.
    pub fn rename_column(&mut self, table_name: &str, old_col: &str, new_col: &str) {
        if let Some(tbl) = self.tables.get_mut(&table_name.to_ascii_lowercase()) {
            for col in &mut tbl.columns {
                if col.name.eq_ignore_ascii_case(old_col) {
                    new_col.clone_into(&mut col.name);
                }
            }
        }
        for idx in self.indexes.values_mut() {
            if idx.table.eq_ignore_ascii_case(table_name)
                && idx.column.eq_ignore_ascii_case(old_col)
            {
                new_col.clone_into(&mut idx.column);
            }
        }
    }

    /// Appends a column to `table_name`.
    pub fn add_column(&mut self, table_name: &str, col: ColumnSpec) {
        if let Some(tbl) = self.tables.get_mut(&table_name.to_ascii_lowercase()) {
            tbl.columns.push(col);
        }
    }
}
