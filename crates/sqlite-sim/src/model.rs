//! Stateful deterministic shadow model tracking tables, columns, indexes,
//! prepared statement templates, and transactional checkpoints (`ROLLBACK` restore).

use std::collections::BTreeMap;

use crate::op::ColumnSpec;

/// Shadow metadata for a live table.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    analyzed: bool,
    user_version: i32,
    application_id: i32,
}

/// Deterministic shadow database & transaction state used by [`crate::generator`].
///
/// Uses `BTreeMap` exclusively for cross-OS determinism and snapshots state upon
/// entering `BEGIN` / `WithTransactionBatch` so `ROLLBACK` restores the exact pre-tx schema.
#[derive(Debug, Clone)]
pub struct ShadowState {
    /// Live tables keyed by lowercased name.
    pub tables: BTreeMap<String, ShadowTable>,
    /// Live explicit indexes keyed by lowercased name.
    pub indexes: BTreeMap<String, ShadowIndex>,
    /// Prepared statement slots keyed by logical slot index.
    pub prepared: BTreeMap<usize, ShadowPrepared>,
    /// Whether an explicit transaction (`BEGIN`) is currently open.
    pub in_tx: bool,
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
    checkpoint: Option<ShadowSnapshot>,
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
            prepared: BTreeMap::new(),
            in_tx: false,
            analyzed: false,
            user_version: 0,
            application_id: 0,
            next_ident_id: 1,
            reopened_once: false,
            checkpoint: None,
        }
    }

    /// Allocates the next unique table/index/column suffix cleanly.
    pub fn alloc_id(&mut self) -> u64 {
        let id = self.next_ident_id;
        self.next_ident_id = self.next_ident_id.saturating_add(1);
        id
    }

    /// Enters a transaction checkpoint (called on `Begin` or `WithTransactionBatch`).
    pub fn enter_tx(&mut self) {
        self.checkpoint = Some(ShadowSnapshot {
            tables: self.tables.clone(),
            indexes: self.indexes.clone(),
            analyzed: self.analyzed,
            user_version: self.user_version,
            application_id: self.application_id,
        });
        self.in_tx = true;
    }

    /// Commits the active transaction checkpoint cleanly.
    pub fn commit_tx(&mut self) {
        self.checkpoint = None;
        self.in_tx = false;
    }

    /// Restores schema and sample state to the pre-transaction snapshot (`ROLLBACK` / aborted batch).
    pub fn rollback_tx(&mut self) {
        if let Some(snap) = self.checkpoint.take() {
            self.tables = snap.tables;
            self.indexes = snap.indexes;
            self.analyzed = snap.analyzed;
            self.user_version = snap.user_version;
            self.application_id = snap.application_id;
        }
        self.in_tx = false;
    }

    /// Inserts a newly created table into shadow state.
    pub fn create_table(&mut self, table: ShadowTable) {
        self.tables.insert(table.name.to_ascii_lowercase(), table);
    }

    /// Drops a table and any owning indexes from shadow state.
    pub fn drop_table(&mut self, name: &str) {
        let key = name.to_ascii_lowercase();
        self.tables.remove(&key);
        self.indexes
            .retain(|_, idx| !idx.table.eq_ignore_ascii_case(name));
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
