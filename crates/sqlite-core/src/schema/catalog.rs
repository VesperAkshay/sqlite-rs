//! In-memory table and index catalog loaded from and persisted to `sqlite_schema`.

use sqlite_journal::JournalStore;
use sqlite_pager::{BtreeMutation, Pager};
use sqlite_storage::{LockableStore, PageId, PageStore, WritablePageStore};
use sqlite_types::{TableLeafCell, Value};

use crate::schema::table::{
    parse_autoindex_ordinal, rewrite_add_column_sql, rewrite_fk_parent_table_in_table_sql,
    rewrite_rename_column_in_index_sql, rewrite_rename_column_in_table_sql,
    rewrite_rename_column_in_view_sql, rewrite_rename_table_in_index_sql,
    rewrite_rename_table_in_table_sql, rewrite_rename_table_in_view_sql, validate_trigger_def,
};
use crate::schema::{
    ColumnSchema, DatabaseStats, IndexSchema, SQLITE_STAT1_SQL, SQLITE_STAT1_TABLE, SchemaError,
    TableSchema, TriggerSchema, ViewSchema,
};
use crate::sql::{
    AlterTableAction, ColumnDef, IndexColumnDef, QueryExpr, TableConstraint, parse_statement,
};
use crate::transaction::{TransactionManager, WriteTransaction};

const SQLITE_SCHEMA_ROOT_PAGE: u32 = 1;

type RenameColumnOps = (
    Vec<BtreeMutation>,
    Vec<(usize, String)>,
    Vec<(usize, String)>,
);

/// Catalog of user tables and indexes stored in `sqlite_schema` (rooted at page 1).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Catalog {
    pub(crate) inputs: Vec<crate::execution::tvf::InputRows>,
    tables: Vec<TableSchema>,
    indexes: Vec<IndexSchema>,
    views: Vec<ViewSchema>,
    triggers: Vec<TriggerSchema>,
    pub(crate) connection_triggers: Vec<TriggerSchema>,
    pub(crate) pending_actions: std::cell::RefCell<Vec<crate::sql::Statement>>,
    next_schema_rowid: i64,
    version: u64,
}

impl Catalog {
    /// Builds a [`Catalog`] from raw `sqlite_schema` leaf cells.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if a `table` or `index` row in `sqlite_schema` has invalid
    /// metadata or malformed DDL SQL.
    #[allow(clippy::too_many_lines)]
    pub fn load_from_cells(cells: &[TableLeafCell]) -> Result<Self, SchemaError> {
        let mut tables = Vec::new();
        let mut views = Vec::new();
        let mut triggers = Vec::new();
        let mut deferred_indexes: Vec<(PageId, String, String)> = Vec::new();
        let mut deferred_autoindexes: Vec<(PageId, String, String)> = Vec::new();
        let mut max_rowid = 0i64;

        for cell in cells {
            if cell.rowid > max_rowid {
                max_rowid = cell.rowid;
            }
            if cell.values.len() < 5 {
                return Err(SchemaError::InvalidCatalogRow(format!(
                    "expected 5 columns in sqlite_schema row {}, found {}",
                    cell.rowid,
                    cell.values.len()
                )));
            }

            let obj_type = match &cell.values[0] {
                Value::Text(text) => text.as_str(),
                other => {
                    return Err(SchemaError::InvalidCatalogRow(format!(
                        "sqlite_schema.type must be TEXT, found {other:?}"
                    )));
                }
            };

            if obj_type.eq_ignore_ascii_case("view") {
                if let Value::Text(sql) = &cell.values[4] {
                    views.push(ViewSchema::from_sql(sql)?);
                }
                continue;
            }
            if obj_type.eq_ignore_ascii_case("trigger") {
                if let Value::Text(sql) = &cell.values[4] {
                    triggers.push(TriggerSchema::from_sql(sql)?);
                }
                continue;
            }

            let root_page = match cell.values[3] {
                Value::Integer(raw) if raw >= 2 => {
                    let raw_u32 = u32::try_from(raw).map_err(|_| {
                        SchemaError::InvalidCatalogRow(format!(
                            "sqlite_schema.rootpage out of u32 range: {raw}"
                        ))
                    })?;
                    PageId::new(raw_u32)?
                }
                Value::Null => continue,
                ref other => {
                    return Err(SchemaError::InvalidCatalogRow(format!(
                        "invalid sqlite_schema.rootpage value: {other:?}"
                    )));
                }
            };

            match &cell.values[4] {
                Value::Text(sql) => {
                    if obj_type.eq_ignore_ascii_case("table") {
                        tables.push(TableSchema::from_sql(root_page, sql)?);
                    } else if obj_type.eq_ignore_ascii_case("index") {
                        let tbl_name = match &cell.values[2] {
                            Value::Text(text) => text.clone(),
                            other => {
                                return Err(SchemaError::InvalidCatalogRow(format!(
                                    "sqlite_schema.tbl_name must be TEXT, found {other:?}"
                                )));
                            }
                        };
                        deferred_indexes.push((root_page, tbl_name, sql.to_owned()));
                    }
                }
                Value::Null => {
                    if obj_type.eq_ignore_ascii_case("index") {
                        let obj_name = match &cell.values[1] {
                            Value::Text(text) => text.clone(),
                            _ => continue,
                        };
                        let tbl_name = match &cell.values[2] {
                            Value::Text(text) => text.clone(),
                            _ => continue,
                        };
                        deferred_autoindexes.push((root_page, obj_name, tbl_name));
                    }
                }
                other => {
                    return Err(SchemaError::InvalidCatalogRow(format!(
                        "sqlite_schema.sql must be TEXT or NULL, found {other:?}"
                    )));
                }
            }
        }

        let mut indexes = Vec::with_capacity(deferred_indexes.len() + deferred_autoindexes.len());
        for (root_page, tbl_name, sql) in deferred_indexes {
            let table = tables
                .iter()
                .find(|t| t.name.eq_ignore_ascii_case(&tbl_name))
                .ok_or_else(|| SchemaError::TableNotFound(tbl_name.clone()))?;
            indexes.push(IndexSchema::from_sql(root_page, table, &sql)?);
        }
        for (root_page, name, tbl_name) in deferred_autoindexes {
            let table = tables
                .iter()
                .find(|t| t.name.eq_ignore_ascii_case(&tbl_name))
                .ok_or_else(|| SchemaError::TableNotFound(tbl_name.clone()))?;
            let defs = table.autoindex_definitions()?;
            let ord = parse_autoindex_ordinal(&name).ok_or_else(|| {
                SchemaError::InvalidCatalogRow(format!("invalid autoindex name '{name}'"))
            })?;
            let cols = defs.get(ord - 1).cloned().ok_or_else(|| {
                SchemaError::InvalidCatalogRow(format!(
                    "autoindex '{name}' ordinal out of range for table '{}'",
                    table.name
                ))
            })?;
            indexes.push(IndexSchema {
                name,
                table_name: table.name.clone(),
                root_page,
                unique: true,
                columns: cols,
                where_clause: None,
                raw_sql: String::new(),
                is_autoindex: true,
            });
        }

        // Guard against legacy sqlite-rs <= 0.8.0 databases where column-level
        // `INTEGER PRIMARY KEY DESC` was treated as a rowid alias (storing NULL
        // in the record slot and omitting its backing `sqlite_autoindex_*`).
        for table in &tables {
            if table.without_rowid {
                continue;
            }
            let pk_desc_cols = table.column_level_integer_pk_desc_indices()?;
            if pk_desc_cols.is_empty() {
                continue;
            }
            let expected_defs = table.autoindex_definitions()?;
            let actual_auto_count = indexes
                .iter()
                .filter(|idx| idx.is_autoindex && idx.table_name.eq_ignore_ascii_case(&table.name))
                .count();
            let missing_desc_autoindex = pk_desc_cols.iter().any(|&col_idx| {
                !indexes.iter().any(|idx| {
                    idx.is_autoindex
                        && idx.table_name.eq_ignore_ascii_case(&table.name)
                        && idx.columns.len() == 1
                        && idx.columns[0].column_index == Some(col_idx)
                        && idx.columns[0].descending
                })
            });
            if actual_auto_count < expected_defs.len() || missing_desc_autoindex {
                let col_name = &table.columns[pk_desc_cols[0]].name;
                return Err(SchemaError::InvalidCatalogRow(format!(
                    "legacy sqlite-rs <= 0.8.0 format mismatch on table '{}': column '{}' uses \
                     column-level INTEGER PRIMARY KEY DESC without its backing sqlite_autoindex \
                     entry (legacy engine stored NULL in the '{}' record slot and put the key in \
                     rowid). Refusing to open to avoid silent NULL readback; export via a SQL \
                     dump selecting rowid AS {} and reload into a new database.",
                    table.name, col_name, col_name, col_name
                )));
            }
        }

        let next_schema_rowid = max_rowid.checked_add(1).ok_or_else(|| {
            SchemaError::InvalidCatalogRow("sqlite_schema rowid overflow".to_owned())
        })?;

        Ok(Self {
            inputs: Vec::new(),
            tables,
            indexes,
            views,
            triggers,
            connection_triggers: Vec::new(),
            pending_actions: std::cell::RefCell::default(),
            next_schema_rowid,
            version: 0,
        })
    }

    /// Monotonic catalog mutation version within the lifetime of this [`Catalog`] instance.
    ///
    /// Incremented on DDL mutations so transaction-scoped statement caches invalidate
    /// immediately on `CREATE TABLE` or `CREATE INDEX`.
    #[must_use]
    pub const fn version(&self) -> u64 {
        self.version
    }

    fn allocate_schema_rowid<S: LockableStore + WritablePageStore, J: JournalStore>(
        &self,
        tx: &mut WriteTransaction<'_, S, J>,
    ) -> Result<i64, SchemaError> {
        let on_disk_next = tx
            .max_table_rowid(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?)?
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| {
                SchemaError::InvalidCatalogRow("sqlite_schema rowid overflow".to_owned())
            })?;
        Ok(self.next_schema_rowid.max(on_disk_next))
    }

    /// Loads the catalog by reading `sqlite_schema` through `tx_mgr`.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if page 1 cannot be read or decoded.
    pub fn load<S: LockableStore + WritablePageStore, J: JournalStore>(
        tx_mgr: &mut TransactionManager<S, J>,
    ) -> Result<Self, SchemaError> {
        if tx_mgr.pager().page_count() == 0 {
            return Ok(Self::default());
        }
        let cells = tx_mgr.read_table(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?)?;
        Self::load_from_cells(&cells)
    }

    /// Loads the catalog from an already lock-validated [`Pager`].
    ///
    /// # Errors
    /// Returns [`SchemaError`] if page 1 cannot be read or decoded.
    pub fn load_from_pager<S: PageStore>(pager: &Pager<S>) -> Result<Self, SchemaError> {
        if pager.page_count() == 0 {
            return Ok(Self::default());
        }
        let cells = pager
            .read_table(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?)
            .map_err(crate::transaction::TransactionError::from)?;
        Self::load_from_cells(&cells)
    }

    /// Loads the catalog from the uncommitted view of an active [`WriteTransaction`].
    ///
    /// # Errors
    /// Returns [`SchemaError`] if page 1 cannot be read or decoded.
    pub fn load_in_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
        tx: &WriteTransaction<'_, S, J>,
    ) -> Result<Self, SchemaError> {
        if tx.page_count() == 0 {
            return Ok(Self::default());
        }
        let cells = tx.read_table(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?)?;
        Self::load_from_cells(&cells)
    }

    /// Looks up a table schema by name (case-insensitive).
    #[must_use]
    pub fn get_table(&self, name: &str) -> Option<&TableSchema> {
        self.tables
            .iter()
            .find(|table| table.name.eq_ignore_ascii_case(name))
    }

    /// Looks up a view schema by name (case-insensitive).
    #[must_use]
    pub fn get_view(&self, name: &str) -> Option<&ViewSchema> {
        self.views
            .iter()
            .find(|view| view.name.eq_ignore_ascii_case(name))
    }

    /// Returns all registered views in catalog order.
    #[must_use]
    pub fn views(&self) -> &[ViewSchema] {
        &self.views
    }

    /// Looks up an index schema by name (case-insensitive).
    #[must_use]
    pub fn get_index(&self, name: &str) -> Option<&IndexSchema> {
        self.indexes
            .iter()
            .find(|index| index.name.eq_ignore_ascii_case(name))
    }

    /// Returns all indexes attached to `table_name` (case-insensitive).
    #[must_use]
    pub fn indexes_for_table(&self, table_name: &str) -> Vec<IndexSchema> {
        self.indexes
            .iter()
            .filter(|idx| idx.table_name.eq_ignore_ascii_case(table_name))
            .cloned()
            .collect()
    }

    /// Returns all registered tables in catalog order.
    #[must_use]
    pub fn tables(&self) -> &[TableSchema] {
        &self.tables
    }

    /// Returns all registered indexes in catalog order.
    #[must_use]
    pub fn indexes(&self) -> &[IndexSchema] {
        &self.indexes
    }

    /// Allocates a new root page, registers the table in `sqlite_schema`, and updates the catalog.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if the name is reserved, already exists, fails validation, or
    /// writing to `sqlite_schema` fails.
    pub fn create_table<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: String,
        columns: Vec<ColumnDef>,
        constraints: Vec<TableConstraint>,
        strict: bool,
        raw_sql: String,
    ) -> Result<&TableSchema, SchemaError> {
        self.create_table_with_options(tx, name, columns, constraints, strict, false, raw_sql)
    }

    /// Creates a new table with explicit `strict` and `without_rowid` options.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if the table name is reserved, already exists, or definition is invalid.
    #[allow(clippy::too_many_arguments)]
    pub fn create_table_with_options<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: String,
        columns: Vec<ColumnDef>,
        constraints: Vec<TableConstraint>,
        strict: bool,
        without_rowid: bool,
        raw_sql: String,
    ) -> Result<&TableSchema, SchemaError> {
        if name.to_ascii_lowercase().starts_with("sqlite_") {
            return Err(SchemaError::ReservedTableName(name));
        }
        let pos = self.tables.len();
        let autoincrement = self
            .create_table_inner(
                tx,
                name,
                columns,
                constraints,
                strict,
                without_rowid,
                raw_sql,
                true,
            )?
            .has_autoincrement();
        // SQLite creates the sequence table with the first AUTOINCREMENT table.
        // It must be visible to later statements in this very transaction.
        if autoincrement && self.get_table("sqlite_sequence").is_none() {
            let sql = "CREATE TABLE sqlite_sequence(name,seq)";
            let crate::sql::Statement::CreateTable { name, columns, .. } =
                crate::sql::parse_statement(sql)?
            else {
                unreachable!()
            };
            self.create_table_inner(tx, name, columns, vec![], false, false, sql.into(), true)?;
        }
        Ok(&self.tables[pos])
    }

    /// Creates a table inside a shadow `VACUUM` rebuild database, preserving `sqlite_*`
    /// system tables (like `sqlite_stat1`) and SQLite constraint-backed `UNIQUE` columns.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_table_for_vacuum<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: String,
        columns: Vec<ColumnDef>,
        constraints: Vec<TableConstraint>,
        strict: bool,
        without_rowid: bool,
        raw_sql: String,
    ) -> Result<&TableSchema, SchemaError> {
        self.create_table_inner(
            tx,
            name,
            columns,
            constraints,
            strict,
            without_rowid,
            raw_sql,
            false,
        )
    }

    /// Reconstructs an existing `sql IS NULL` constraint auto-index into a shadow `VACUUM`
    /// database with freshly allocated B-tree storage and `sqlite_schema` registration.
    pub(crate) fn create_autoindex_for_vacuum<
        S: LockableStore + WritablePageStore,
        J: JournalStore,
    >(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: String,
        table_name: String,
        specs: &[sqlite_types::IndexColumnSpec],
        entries: Vec<Vec<Value>>,
    ) -> Result<(), SchemaError> {
        let root_page = tx.allocate_index_leaf_page()?;
        let mut ops = Vec::with_capacity(entries.len() + 1);
        for entry in entries {
            ops.push(BtreeMutation::IndexInsert {
                root_page,
                specs: specs.to_vec(),
                unique: true,
                entry,
            });
        }
        let schema_rowid = self.allocate_schema_rowid(tx)?;
        ops.push(BtreeMutation::TableInsert {
            root_page: PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?,
            rowid: schema_rowid,
            values: vec![
                Value::Text("index".to_owned()),
                Value::Text(name),
                Value::Text(table_name),
                Value::Integer(i64::from(root_page.get())),
                Value::Null,
            ],
        });
        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();
        self.next_schema_rowid = schema_rowid.checked_add(1).ok_or_else(|| {
            SchemaError::InvalidCatalogRow("sqlite_schema rowid overflow".to_owned())
        })?;
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn create_table_inner<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: String,
        columns: Vec<ColumnDef>,
        constraints: Vec<TableConstraint>,
        strict: bool,
        without_rowid: bool,
        raw_sql: String,
        materialize_autoindexes: bool,
    ) -> Result<&TableSchema, SchemaError> {
        if self.get_table(&name).is_some() {
            return Err(SchemaError::TableAlreadyExists(name));
        }
        if self.get_view(&name).is_some() {
            return Err(SchemaError::ViewAlreadyExists(name));
        }
        if self.get_index(&name).is_some() {
            return Err(SchemaError::IndexAlreadyExists(name));
        }

        let root_page = if without_rowid {
            tx.allocate_index_leaf_page()?
        } else {
            tx.allocate_table_leaf_page()?
        };
        let schema = TableSchema::from_create_table_with_options(
            root_page,
            name,
            columns,
            constraints,
            strict,
            without_rowid,
            raw_sql,
        )?;

        let mut rowid = self.allocate_schema_rowid(tx)?;
        let schema_row = [
            Value::Text("table".to_owned()),
            Value::Text(schema.name.clone()),
            Value::Text(schema.name.clone()),
            Value::Integer(i64::from(root_page.get())),
            Value::Text(schema.raw_sql.clone()),
        ];

        tx.insert_table_row(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?, rowid, &schema_row)?;
        rowid = rowid.checked_add(1).ok_or_else(|| {
            SchemaError::InvalidCatalogRow("sqlite_schema rowid overflow".to_owned())
        })?;

        if materialize_autoindexes {
            let auto_defs = schema.autoindex_definitions()?;
            for (i, cols) in auto_defs.into_iter().enumerate() {
                let idx_root = tx.allocate_index_leaf_page()?;
                let auto_name = format!("sqlite_autoindex_{}_{}", schema.name, i + 1);
                let auto_row = [
                    Value::Text("index".to_owned()),
                    Value::Text(auto_name.clone()),
                    Value::Text(schema.name.clone()),
                    Value::Integer(i64::from(idx_root.get())),
                    Value::Null,
                ];
                tx.insert_table_row(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?, rowid, &auto_row)?;
                rowid = rowid.checked_add(1).ok_or_else(|| {
                    SchemaError::InvalidCatalogRow("sqlite_schema rowid overflow".to_owned())
                })?;
                self.indexes.push(IndexSchema {
                    name: auto_name,
                    table_name: schema.name.clone(),
                    root_page: idx_root,
                    unique: true,
                    columns: cols,
                    where_clause: None,
                    raw_sql: String::new(),
                    is_autoindex: true,
                });
            }
        }

        tx.mark_schema_modified();
        self.next_schema_rowid = rowid;
        self.tables.push(schema);
        self.version = self.version.wrapping_add(1);

        Ok(&self.tables[self.tables.len() - 1])
    }

    /// Allocates an index B-tree page, populates all existing rows of `table_name`,
    /// registers the index in `sqlite_schema`, and updates the catalog atomically.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if the name is reserved/duplicate, `table_name` is missing,
    /// columns are invalid, existing data violates `UNIQUE`, or storage fails.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub fn create_index<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: String,
        table_name: &str,
        unique: bool,
        columns: Vec<IndexColumnDef>,
        where_clause: Option<crate::sql::Expr>,
        raw_sql: String,
    ) -> Result<&IndexSchema, SchemaError> {
        if name.to_ascii_lowercase().starts_with("sqlite_") {
            return Err(SchemaError::ReservedTableName(name));
        }
        if self.get_index(&name).is_some() {
            return Err(SchemaError::IndexAlreadyExists(name));
        }
        if self.get_table(&name).is_some() {
            return Err(SchemaError::TableAlreadyExists(name));
        }

        let table = self
            .get_table(table_name)
            .cloned()
            .ok_or_else(|| SchemaError::TableNotFound(table_name.to_owned()))?;

        // Build candidate schema and entries before allocating page 1 / index root page.
        let placeholder_root = PageId::new(2)?;
        let preview_schema = IndexSchema::from_create_index(
            placeholder_root,
            &table,
            unique,
            name.clone(),
            columns,
            where_clause,
            raw_sql,
        )?;
        let specs = preview_schema.specs();
        let plain_cols: Vec<Option<usize>> = preview_schema
            .columns
            .iter()
            .map(|c| c.column_index)
            .collect();
        let wr_suffix = if table.without_rowid {
            crate::schema::without_rowid::without_rowid_secondary_index_suffix(&table, &plain_cols)
        } else {
            Vec::new()
        };

        let mut entries = Vec::new();
        let build_entry_for_row = |full_row: Vec<Value>,
                                   rowid_opt: Option<i64>|
         -> Result<Option<Vec<Value>>, SchemaError> {
            if let Some(ref pred) = preview_schema.where_clause {
                let val = crate::execution::datetime::schema_eval(|| {
                    crate::execution::expression::eval_expr_with_params(
                        pred,
                        &table.columns,
                        &full_row,
                        &[],
                        &[],
                    )
                })
                .map_err(|e| SchemaError::InvalidIndexDefinition(e.to_string()))?;
                if !crate::execution::expression::is_truthy(&val) {
                    return Ok(None);
                }
            }
            let mut entry = Vec::with_capacity(
                preview_schema.columns.len()
                    + if table.without_rowid {
                        wr_suffix.len()
                    } else {
                        1
                    },
            );
            for col_schema in &preview_schema.columns {
                if let Some(col_idx) = col_schema.column_index {
                    entry.push(full_row.get(col_idx).cloned().unwrap_or(Value::Null));
                } else if let Some(ref expr) = col_schema.expr {
                    let val = crate::execution::datetime::schema_eval(|| {
                        crate::execution::expression::eval_expr_with_params(
                            expr,
                            &table.columns,
                            &full_row,
                            &[],
                            &[],
                        )
                    })
                    .map_err(|e| SchemaError::InvalidIndexDefinition(e.to_string()))?;
                    entry.push(val);
                } else {
                    entry.push(Value::Null);
                }
            }
            if table.without_rowid {
                for &pk_col in &wr_suffix {
                    entry.push(full_row.get(pk_col).cloned().unwrap_or(Value::Null));
                }
            } else if let Some(rowid) = rowid_opt {
                entry.push(Value::Integer(rowid));
            }
            Ok(Some(entry))
        };

        if table.without_rowid {
            let raw_entries = tx.read_index(table.root_page)?;
            entries.reserve(raw_entries.len());
            for raw_entry in raw_entries {
                let full_row =
                    crate::schema::without_rowid::decode_without_rowid_record(&table, &raw_entry)
                        .map_err(|e| SchemaError::InvalidIndexDefinition(e.to_string()))?;
                if let Some(entry) = build_entry_for_row(full_row, None)? {
                    entries.push(entry);
                }
            }
        } else {
            let existing_rows = tx.read_table(table.root_page)?;
            entries.reserve(existing_rows.len());
            for cell in existing_rows {
                let full_row = crate::execution::scan::materialize_row(&table, &cell);
                if let Some(entry) = build_entry_for_row(full_row, Some(cell.rowid))? {
                    entries.push(entry);
                }
            }
        }

        if unique {
            let k = specs.len();
            let mut non_null_keys: Vec<&[Value]> = entries
                .iter()
                .map(|e| &e[..k])
                .filter(|key| !key.iter().any(|v| matches!(v, Value::Null)))
                .collect();
            non_null_keys.sort_by(|a, b| sqlite_types::compare_index_keys(a, b, &specs));
            for pair in non_null_keys.windows(2) {
                if sqlite_types::compare_index_keys(pair[0], pair[1], &specs)
                    == std::cmp::Ordering::Equal
                {
                    return Err(SchemaError::InvalidIndexDefinition(format!(
                        "UNIQUE constraint failed creating index '{name}'"
                    )));
                }
            }
        }

        let root_page = tx.allocate_index_leaf_page()?;
        let index_schema = IndexSchema {
            root_page,
            ..preview_schema
        };

        let mut ops = Vec::with_capacity(entries.len() + 1);
        for entry in entries {
            ops.push(BtreeMutation::IndexInsert {
                root_page,
                specs: specs.clone(),
                unique,
                entry,
            });
        }

        let schema_rowid = self.allocate_schema_rowid(tx)?;
        ops.push(BtreeMutation::TableInsert {
            root_page: PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?,
            rowid: schema_rowid,
            values: vec![
                Value::Text("index".to_owned()),
                Value::Text(index_schema.name.clone()),
                Value::Text(index_schema.table_name.clone()),
                Value::Integer(i64::from(root_page.get())),
                Value::Text(index_schema.raw_sql.clone()),
            ],
        });

        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();
        self.next_schema_rowid = schema_rowid.checked_add(1).ok_or_else(|| {
            SchemaError::InvalidCatalogRow("sqlite_schema rowid overflow".to_owned())
        })?;
        self.indexes.push(index_schema);
        self.version = self.version.wrapping_add(1);

        Ok(&self.indexes[self.indexes.len() - 1])
    }

    /// Loads persisted [`DatabaseStats`] from `sqlite_stat1` if present in `sqlite_schema`.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `sqlite_stat1` cannot be read.
    pub fn load_stats<S: LockableStore + WritablePageStore, J: JournalStore>(
        &self,
        tx_mgr: &mut TransactionManager<S, J>,
    ) -> Result<DatabaseStats, SchemaError> {
        let Some(stat1) = self.get_table(SQLITE_STAT1_TABLE) else {
            return Ok(DatabaseStats::default());
        };
        let cells = tx_mgr.read_table(stat1.root_page)?;
        let rows: Vec<Vec<Value>> = cells.into_iter().map(|c| c.values).collect();
        Ok(DatabaseStats::from_stat1_rows(
            &rows,
            self,
            tx_mgr.usable_size(),
        ))
    }

    /// Loads persisted [`DatabaseStats`] from `sqlite_stat1` using a lock-validated [`Pager`].
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `sqlite_stat1` cannot be read.
    pub fn load_stats_from_pager<S: PageStore>(
        &self,
        pager: &Pager<S>,
    ) -> Result<DatabaseStats, SchemaError> {
        let Some(stat1) = self.get_table(SQLITE_STAT1_TABLE) else {
            return Ok(DatabaseStats::default());
        };
        let cells = pager
            .read_table(stat1.root_page)
            .map_err(crate::transaction::TransactionError::from)?;
        let rows: Vec<Vec<Value>> = cells.into_iter().map(|c| c.values).collect();
        Ok(DatabaseStats::from_stat1_rows(
            &rows,
            self,
            pager.store().usable_size(),
        ))
    }

    /// Loads persisted [`DatabaseStats`] inside an active [`WriteTransaction`].
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `sqlite_stat1` cannot be read.
    pub fn load_stats_in_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
        &self,
        tx: &WriteTransaction<'_, S, J>,
    ) -> Result<DatabaseStats, SchemaError> {
        let Some(stat1) = self.get_table(SQLITE_STAT1_TABLE) else {
            return Ok(DatabaseStats::default());
        };
        let cells = tx.read_table(stat1.root_page)?;
        let rows: Vec<Vec<Value>> = cells.into_iter().map(|c| c.values).collect();
        Ok(DatabaseStats::from_stat1_rows(
            &rows,
            self,
            tx.usable_size(),
        ))
    }

    /// Collects and persists SQLite-compatible `sqlite_stat1` statistics for the whole
    /// database (`target = None`) or a specific table or index (`target = Some(name)`).
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `target` does not exist or reading/updating `sqlite_stat1` fails.
    pub fn analyze<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        target: Option<&str>,
    ) -> Result<DatabaseStats, SchemaError> {
        let targets = self.resolve_analyze_targets(target)?;
        let stat1_root = self.ensure_stat1_table(tx)?;

        let existing_cells = tx.read_table(stat1_root)?;
        let mut next_rowid = existing_cells
            .iter()
            .map(|c| c.rowid)
            .max()
            .unwrap_or(0)
            .saturating_add(1);

        let mut ops = Vec::new();
        for cell in &existing_cells {
            let Some(Value::Text(row_tbl)) = cell.values.first() else {
                continue;
            };
            let row_idx = match cell.values.get(1) {
                Some(Value::Text(s)) => Some(s.as_str()),
                _ => None,
            };
            let matches_target = targets.iter().any(|(tbl, only_idx)| {
                tbl.name.eq_ignore_ascii_case(row_tbl)
                    && match only_idx {
                        None => true,
                        Some(idx_schema) => {
                            row_idx.is_some_and(|n| n.eq_ignore_ascii_case(&idx_schema.name))
                        }
                    }
            });
            if matches_target {
                ops.push(BtreeMutation::TableDelete {
                    root_page: stat1_root,
                    rowid: cell.rowid,
                });
            }
        }

        for (table, only_idx) in &targets {
            let table_rows = tx.read_table(table.root_page)?;
            let row_count = u64::try_from(table_rows.len()).unwrap_or(u64::MAX);
            if row_count == 0 {
                continue;
            }

            let indexes = match only_idx {
                Some(idx) => vec![idx.clone()],
                None => self.indexes_for_table(&table.name),
            };

            if indexes.is_empty() && only_idx.is_none() {
                ops.push(BtreeMutation::TableInsert {
                    root_page: stat1_root,
                    rowid: next_rowid,
                    values: vec![
                        Value::Text(table.name.clone()),
                        Value::Null,
                        Value::Text(row_count.to_string()),
                    ],
                });
                next_rowid = next_rowid.saturating_add(1);
                continue;
            }

            for index in &indexes {
                let entries = tx.read_index(index.root_page)?;
                let stat_str = compute_index_stat1(index, &entries);
                ops.push(BtreeMutation::TableInsert {
                    root_page: stat1_root,
                    rowid: next_rowid,
                    values: vec![
                        Value::Text(table.name.clone()),
                        Value::Text(index.name.clone()),
                        Value::Text(stat_str),
                    ],
                });
                next_rowid = next_rowid.saturating_add(1);
            }
        }

        if !ops.is_empty() {
            tx.execute_mutations(&ops)?;
            tx.mark_schema_modified();
        }

        self.load_stats_in_tx(tx)
    }

    fn ensure_stat1_table<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
    ) -> Result<PageId, SchemaError> {
        if let Some(existing) = self.get_table(SQLITE_STAT1_TABLE) {
            return Ok(existing.root_page);
        }
        let crate::sql::Statement::CreateTable {
            name,
            columns,
            constraints,
            strict,
            without_rowid: _,
            raw_sql,
            ..
        } = parse_statement(SQLITE_STAT1_SQL)?
        else {
            return Err(SchemaError::InvalidCatalogRow(
                "invalid internal sqlite_stat1 DDL".to_owned(),
            ));
        };
        let created = self.create_table_inner(
            tx,
            name,
            columns,
            constraints,
            strict,
            false,
            raw_sql,
            false,
        )?;
        Ok(created.root_page)
    }

    /// Drops a named explicit (non-auto) index from `sqlite_schema`, frees its B-tree pages,
    /// and removes it from the in-memory catalog.
    ///
    /// # Errors
    /// Returns [`SchemaError::AutoIndexCannotBeDropped`] for auto-indexes (`sql IS NULL`),
    /// [`SchemaError::IndexNotFound`] when the index does not exist and `if_exists` is `false`,
    /// or a storage/transaction error if the mutation fails.
    pub fn drop_index<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: &str,
        if_exists: bool,
    ) -> Result<(), SchemaError> {
        // Scan sqlite_schema live to detect auto-indexes (`sql IS NULL`).
        let schema_cells = tx.read_table(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?)?;
        for cell in &schema_cells {
            if cell.values.len() < 5 {
                continue;
            }
            let obj_type = match &cell.values[0] {
                Value::Text(t) => t.as_str(),
                _ => continue,
            };
            if !obj_type.eq_ignore_ascii_case("index") {
                continue;
            }
            let cell_name = match &cell.values[1] {
                Value::Text(t) => t.as_str(),
                _ => continue,
            };
            if !cell_name.eq_ignore_ascii_case(name) {
                continue;
            }
            // sql column IS NULL => auto-index
            if matches!(cell.values[4], Value::Null) {
                return Err(SchemaError::AutoIndexCannotBeDropped(name.to_owned()));
            }
        }

        // Find the index in-memory.
        let index_pos = self
            .indexes
            .iter()
            .position(|i| i.name.eq_ignore_ascii_case(name));

        let Some(idx_pos) = index_pos else {
            if if_exists {
                return Ok(());
            }
            if name.to_ascii_lowercase().starts_with("sqlite_autoindex_") {
                return Err(SchemaError::AutoIndexCannotBeDropped(name.to_owned()));
            }
            return Err(SchemaError::IndexNotFound(name.to_owned()));
        };

        let index = self.indexes[idx_pos].clone();

        // Collect sqlite_schema rowids for this index.
        let schema_rowids: Vec<i64> = schema_cells
            .iter()
            .filter(|cell| {
                if cell.values.len() < 2 {
                    return false;
                }
                let obj_type = match &cell.values[0] {
                    Value::Text(t) => t.as_str(),
                    _ => return false,
                };
                let cell_name = match &cell.values[1] {
                    Value::Text(t) => t.as_str(),
                    _ => return false,
                };
                obj_type.eq_ignore_ascii_case("index") && cell_name.eq_ignore_ascii_case(name)
            })
            .map(|c| c.rowid)
            .collect();

        // Collect sqlite_stat1 rowids for this index.
        let stat1_rowids: Vec<i64> = if let Some(stat1) = self.get_table(SQLITE_STAT1_TABLE) {
            let stat1_cells = tx.read_table(stat1.root_page)?;
            stat1_cells
                .iter()
                .filter(|cell| {
                    // stat1 columns: tbl, idx, stat
                    if cell.values.len() < 2 {
                        return false;
                    }
                    match &cell.values[1] {
                        Value::Text(idx_name) => idx_name.eq_ignore_ascii_case(name),
                        _ => false,
                    }
                })
                .map(|c| c.rowid)
                .collect()
        } else {
            Vec::new()
        };
        let stat1_root = self.get_table(SQLITE_STAT1_TABLE).map(|t| t.root_page);

        // Build mutation batch.
        let mut ops: Vec<BtreeMutation> = Vec::new();

        // Free the index B-tree (skip page 1, skip rootpage == 0).
        if index.root_page.get() > 1 {
            ops.push(BtreeMutation::FreeTree {
                root_page: index.root_page,
            });
        }

        // Delete sqlite_schema rows.
        for rowid in schema_rowids {
            ops.push(BtreeMutation::TableDelete {
                root_page: PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?,
                rowid,
            });
        }

        // Delete sqlite_stat1 rows.
        if let Some(stat1_root_page) = stat1_root {
            for rowid in stat1_rowids {
                ops.push(BtreeMutation::TableDelete {
                    root_page: stat1_root_page,
                    rowid,
                });
            }
        }

        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();
        self.indexes.remove(idx_pos);
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    /// Drops a named table from `sqlite_schema`, frees its B-tree pages (and all dependent
    /// indexes), and removes everything from the in-memory catalog.
    ///
    /// `sqlite_stat1` may be dropped via this path (clears optimizer statistics).
    ///
    /// # Errors
    /// Returns [`SchemaError::ReservedTableName`] for protected `sqlite_*` names (except
    /// `sqlite_stat1`), [`SchemaError::TableNotFound`] when the table is absent and
    /// `if_exists` is `false`, or a storage/transaction error if the mutation fails.
    #[allow(clippy::too_many_lines)]
    pub fn drop_table<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: &str,
        if_exists: bool,
    ) -> Result<(), SchemaError> {
        let name_lower = name.to_ascii_lowercase();

        // sqlite_stat1 is the one sqlite_* table that SQLite explicitly allows dropping.
        if name_lower == SQLITE_STAT1_TABLE {
            return self.drop_stat1(tx, name, if_exists);
        }

        // All other sqlite_* names are reserved.
        if name_lower.starts_with("sqlite_") {
            return Err(SchemaError::ReservedTableName(name.to_owned()));
        }

        // Find table in-memory.
        let tbl_pos = self
            .tables
            .iter()
            .position(|t| t.name.eq_ignore_ascii_case(name));

        let Some(tbl_pos) = tbl_pos else {
            if self.get_view(name).is_some() {
                return Err(SchemaError::InvalidCatalogRow(format!(
                    "use DROP VIEW to delete view {name}"
                )));
            }
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::TableNotFound(name.to_owned()));
        };

        let table = self.tables[tbl_pos].clone();

        // Scan sqlite_schema live to collect all rowids for this table and its indexes
        // (including auto-indexes whose sql IS NULL).
        let schema_cells = tx.read_table(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?)?;

        // Rowids for the table row itself.
        let table_schema_rowids: Vec<i64> = schema_cells
            .iter()
            .filter(|cell| {
                if cell.values.len() < 2 {
                    return false;
                }
                let obj_type = match &cell.values[0] {
                    Value::Text(t) => t.as_str(),
                    _ => return false,
                };
                let cell_name = match &cell.values[1] {
                    Value::Text(t) => t.as_str(),
                    _ => return false,
                };
                obj_type.eq_ignore_ascii_case("table") && cell_name.eq_ignore_ascii_case(name)
            })
            .map(|c| c.rowid)
            .collect();

        // All index rows (explicit + auto) for this table, with their root pages.
        let mut dep_index_pages: Vec<PageId> = Vec::new();
        let mut dep_index_schema_rowids: Vec<i64> = Vec::new();
        let mut dep_index_names: Vec<String> = Vec::new();

        for cell in &schema_cells {
            if cell.values.len() < 5 {
                continue;
            }
            let obj_type = match &cell.values[0] {
                Value::Text(t) => t.as_str(),
                _ => continue,
            };
            if !obj_type.eq_ignore_ascii_case("index") {
                continue;
            }
            let tbl_name = match &cell.values[2] {
                Value::Text(t) => t.as_str(),
                _ => continue,
            };
            if !tbl_name.eq_ignore_ascii_case(name) {
                continue;
            }
            let Value::Integer(root_raw) = cell.values[3] else {
                continue;
            };
            let idx_name = match &cell.values[1] {
                Value::Text(t) => t.clone(),
                _ => continue,
            };
            // skip rootpage <= 1 (page 1 is sqlite_schema; 0 means invalid)
            if root_raw >= 2
                && let Ok(raw_u32) = u32::try_from(root_raw)
                && let Ok(pid) = PageId::new(raw_u32)
            {
                dep_index_pages.push(pid);
            }
            dep_index_schema_rowids.push(cell.rowid);
            dep_index_names.push(idx_name);
        }

        // Collect sqlite_stat1 rowids for this table and its indexes.
        let stat1_root = self.get_table(SQLITE_STAT1_TABLE).map(|t| t.root_page);
        let stat1_rowids: Vec<i64> = if let Some(stat1_root_page) = stat1_root {
            let stat1_cells = tx.read_table(stat1_root_page)?;
            stat1_cells
                .iter()
                .filter(|cell| {
                    if cell.values.is_empty() {
                        return false;
                    }
                    match &cell.values[0] {
                        Value::Text(tbl) => tbl.eq_ignore_ascii_case(name),
                        _ => false,
                    }
                })
                .map(|c| c.rowid)
                .collect()
        } else {
            Vec::new()
        };

        // Build mutation batch.
        let mut ops: Vec<BtreeMutation> = Vec::new();

        // Free table B-tree (skip page 1).
        if table.root_page.get() > 1 {
            ops.push(BtreeMutation::FreeTree {
                root_page: table.root_page,
            });
        }

        // Free dependent index B-trees.
        for pid in &dep_index_pages {
            if pid.get() > 1 {
                ops.push(BtreeMutation::FreeTree { root_page: *pid });
            }
        }

        // Delete table sqlite_schema row(s).
        for rowid in &table_schema_rowids {
            ops.push(BtreeMutation::TableDelete {
                root_page: PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?,
                rowid: *rowid,
            });
        }

        // Delete dependent index sqlite_schema rows.
        for rowid in &dep_index_schema_rowids {
            ops.push(BtreeMutation::TableDelete {
                root_page: PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?,
                rowid: *rowid,
            });
        }

        // Delete dependent trigger sqlite_schema rows (SQLite drops triggers with their table).
        for cell in &schema_cells {
            if cell.values.len() >= 3
                && let Value::Text(obj_type) = &cell.values[0]
                && obj_type.eq_ignore_ascii_case("trigger")
                && let Value::Text(tbl_name) = &cell.values[2]
                && tbl_name.eq_ignore_ascii_case(name)
            {
                ops.push(BtreeMutation::TableDelete {
                    root_page: PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?,
                    rowid: cell.rowid,
                });
            }
        }

        // Delete sqlite_stat1 rows.
        if let Some(stat1_root_page) = stat1_root {
            for rowid in &stat1_rowids {
                ops.push(BtreeMutation::TableDelete {
                    root_page: stat1_root_page,
                    rowid: *rowid,
                });
            }
        }

        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();

        // Update in-memory catalog: remove table and all its indexes (by name).
        self.tables.remove(tbl_pos);
        let dep_names_lower: Vec<String> = dep_index_names
            .iter()
            .map(|n| n.to_ascii_lowercase())
            .collect();
        self.indexes
            .retain(|i| !dep_names_lower.contains(&i.name.to_ascii_lowercase()));
        self.triggers
            .retain(|tr| !tr.def.table.eq_ignore_ascii_case(name));
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    /// Drops `sqlite_stat1` specifically (the one reserved table SQLite allows dropping).
    fn drop_stat1<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: &str,
        if_exists: bool,
    ) -> Result<(), SchemaError> {
        let Some(stat1) = self.get_table(SQLITE_STAT1_TABLE).cloned() else {
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::TableNotFound(name.to_owned()));
        };

        // Collect sqlite_schema rowid for stat1.
        let schema_cells = tx.read_table(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?)?;
        let schema_rowids: Vec<i64> = schema_cells
            .iter()
            .filter(|cell| {
                if cell.values.len() < 2 {
                    return false;
                }
                let obj_type = match &cell.values[0] {
                    Value::Text(t) => t.as_str(),
                    _ => return false,
                };
                let cell_name = match &cell.values[1] {
                    Value::Text(t) => t.as_str(),
                    _ => return false,
                };
                obj_type.eq_ignore_ascii_case("table")
                    && cell_name.eq_ignore_ascii_case(SQLITE_STAT1_TABLE)
            })
            .map(|c| c.rowid)
            .collect();

        let mut ops: Vec<BtreeMutation> = Vec::new();

        // Free stat1 B-tree pages.
        if stat1.root_page.get() > 1 {
            ops.push(BtreeMutation::FreeTree {
                root_page: stat1.root_page,
            });
        }

        // Delete sqlite_schema row.
        for rowid in schema_rowids {
            ops.push(BtreeMutation::TableDelete {
                root_page: PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?,
                rowid,
            });
        }

        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();

        // Remove stat1 from in-memory catalog.
        self.tables
            .retain(|t| !t.name.eq_ignore_ascii_case(SQLITE_STAT1_TABLE));
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    /// Applies an `ALTER TABLE` schema mutation atomically in `sqlite_schema` (and `sqlite_stat1`
    /// when applicable), validating rewritten DDL statements before mutating storage or catalog.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if the table is missing or reserved, constraints/collisions fail,
    /// rewritten DDL fails round-trip parsing, or the underlying transaction fails.
    pub fn alter_table<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        table_name: &str,
        action: AlterTableAction,
    ) -> Result<(), SchemaError> {
        if table_name.to_ascii_lowercase().starts_with("sqlite_") {
            return Err(SchemaError::ReservedTableName(table_name.to_owned()));
        }

        let Some(tbl_pos) = self
            .tables
            .iter()
            .position(|t| t.name.eq_ignore_ascii_case(table_name))
        else {
            return Err(SchemaError::TableNotFound(table_name.to_owned()));
        };

        match action {
            AlterTableAction::RenameTable { new_name } => {
                self.alter_rename_table(tx, tbl_pos, new_name)
            }
            AlterTableAction::RenameColumn { old_name, new_name } => {
                self.alter_rename_column(tx, tbl_pos, old_name, new_name)
            }
            AlterTableAction::AddColumn {
                column,
                raw_col_def,
            } => self.alter_add_column(tx, tbl_pos, column, &raw_col_def),
            AlterTableAction::DropColumn { name } => self.alter_drop_column(tx, tbl_pos, &name),
        }
    }

    #[allow(clippy::too_many_lines)]
    fn alter_rename_table<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        tbl_pos: usize,
        new_name: String,
    ) -> Result<(), SchemaError> {
        if new_name.to_ascii_lowercase().starts_with("sqlite_") {
            return Err(SchemaError::ReservedTableName(new_name));
        }
        if self.get_table(&new_name).is_some()
            || self.get_view(&new_name).is_some()
            || self.get_index(&new_name).is_some()
        {
            return Err(SchemaError::InvalidAlterTable(format!(
                "there is already another table, view, or index with this name: {new_name}"
            )));
        }

        let old_table = self.tables[tbl_pos].clone();
        let schema_root = PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?;
        let schema_cells = tx.read_table(schema_root)?;

        let mut new_table_sql = rewrite_rename_table_in_table_sql(&old_table.raw_sql, &new_name)?;
        if let Some(rewritten_self_fk) =
            rewrite_fk_parent_table_in_table_sql(&new_table_sql, &old_table.name, &new_name)?
        {
            new_table_sql = rewritten_self_fk;
        }
        let mut ops: Vec<BtreeMutation> = Vec::new();
        let mut rewritten_indexes: Vec<(usize, String)> = Vec::new();
        let mut rewritten_autoindexes: Vec<(usize, String)> = Vec::new();
        let mut rewritten_fk_tables: Vec<(usize, String)> = Vec::new();
        let mut rewritten_views: Vec<(usize, String)> = Vec::new();

        for cell in &schema_cells {
            if cell.values.len() < 5 {
                continue;
            }
            let Some(Value::Text(obj_type)) = cell.values.first() else {
                continue;
            };
            let Some(Value::Text(obj_name)) = cell.values.get(1) else {
                continue;
            };
            let Some(Value::Text(tbl_name)) = cell.values.get(2) else {
                continue;
            };

            if obj_type.eq_ignore_ascii_case("table")
                && obj_name.eq_ignore_ascii_case(&old_table.name)
            {
                let mut updated_row = cell.values.clone();
                updated_row[1] = Value::Text(new_name.clone());
                updated_row[2] = Value::Text(new_name.clone());
                updated_row[4] = Value::Text(new_table_sql.clone());
                ops.push(BtreeMutation::TableUpdate {
                    root_page: schema_root,
                    old_rowid: cell.rowid,
                    new_rowid: cell.rowid,
                    values: updated_row,
                });
            } else if obj_type.eq_ignore_ascii_case("table")
                && let Value::Text(child_sql) = &cell.values[4]
                && let Some(rewritten_child_sql) =
                    rewrite_fk_parent_table_in_table_sql(child_sql, &old_table.name, &new_name)?
            {
                let mut updated_row = cell.values.clone();
                updated_row[4] = Value::Text(rewritten_child_sql.clone());
                ops.push(BtreeMutation::TableUpdate {
                    root_page: schema_root,
                    old_rowid: cell.rowid,
                    new_rowid: cell.rowid,
                    values: updated_row,
                });
                if let Some(pos) = self
                    .tables
                    .iter()
                    .position(|t| t.name.eq_ignore_ascii_case(obj_name))
                {
                    rewritten_fk_tables.push((pos, rewritten_child_sql));
                }
            } else if obj_type.eq_ignore_ascii_case("index")
                && tbl_name.eq_ignore_ascii_case(&old_table.name)
            {
                let mut updated_row = cell.values.clone();
                updated_row[2] = Value::Text(new_name.clone());
                match &cell.values[4] {
                    Value::Null => {
                        let new_auto = rename_autoindex_name(obj_name, &old_table.name, &new_name);
                        updated_row[1] = Value::Text(new_auto.clone());
                        if let Some(pos) = self
                            .indexes
                            .iter()
                            .position(|i| i.name.eq_ignore_ascii_case(obj_name))
                        {
                            rewritten_autoindexes.push((pos, new_auto));
                        }
                    }
                    Value::Text(idx_sql) => {
                        let rewritten_idx_sql =
                            rewrite_rename_table_in_index_sql(idx_sql, &new_name)?;
                        updated_row[4] = Value::Text(rewritten_idx_sql.clone());
                        if let Some(pos) = self
                            .indexes
                            .iter()
                            .position(|i| i.name.eq_ignore_ascii_case(obj_name))
                        {
                            rewritten_indexes.push((pos, rewritten_idx_sql));
                        }
                    }
                    _ => continue,
                }
                ops.push(BtreeMutation::TableUpdate {
                    root_page: schema_root,
                    old_rowid: cell.rowid,
                    new_rowid: cell.rowid,
                    values: updated_row,
                });
            } else if obj_type.eq_ignore_ascii_case("trigger")
                && let Some(Value::Text(tr_sql)) = cell.values.get(4)
            {
                let on_renamed_table = tbl_name.eq_ignore_ascii_case(&old_table.name);
                let rewritten =
                    rewrite_rename_table_in_trigger_sql(tr_sql, &old_table.name, &new_name);
                if on_renamed_table || rewritten != *tr_sql {
                    let mut updated_row = cell.values.clone();
                    if on_renamed_table {
                        updated_row[2] = Value::Text(new_name.clone());
                    }
                    updated_row[4] = Value::Text(rewritten);
                    ops.push(BtreeMutation::TableUpdate {
                        root_page: schema_root,
                        old_rowid: cell.rowid,
                        new_rowid: cell.rowid,
                        values: updated_row,
                    });
                }
            } else if obj_type.eq_ignore_ascii_case("view")
                && let Value::Text(view_sql) = &cell.values[4]
                && let Some(rewritten_view_sql) =
                    rewrite_rename_table_in_view_sql(view_sql, &old_table.name, &new_name)?
            {
                let mut updated_row = cell.values.clone();
                updated_row[4] = Value::Text(rewritten_view_sql.clone());
                ops.push(BtreeMutation::TableUpdate {
                    root_page: schema_root,
                    old_rowid: cell.rowid,
                    new_rowid: cell.rowid,
                    values: updated_row,
                });
                if let Some(pos) = self
                    .views
                    .iter()
                    .position(|v| v.name.eq_ignore_ascii_case(obj_name))
                {
                    rewritten_views.push((pos, rewritten_view_sql));
                }
            }
        }

        if let Some(stat1) = self.get_table(SQLITE_STAT1_TABLE) {
            let stat1_cells = tx.read_table(stat1.root_page)?;
            for cell in &stat1_cells {
                let Some(Value::Text(tbl)) = cell.values.first() else {
                    continue;
                };
                if !tbl.eq_ignore_ascii_case(&old_table.name) {
                    continue;
                }
                let mut updated = cell.values.clone();
                updated[0] = Value::Text(new_name.clone());
                if let Some(Value::Text(idx_name)) = cell.values.get(1)
                    && idx_name
                        .to_ascii_lowercase()
                        .starts_with("sqlite_autoindex_")
                {
                    updated[1] =
                        Value::Text(rename_autoindex_name(idx_name, &old_table.name, &new_name));
                }
                ops.push(BtreeMutation::TableUpdate {
                    root_page: stat1.root_page,
                    old_rowid: cell.rowid,
                    new_rowid: cell.rowid,
                    values: updated,
                });
            }
        }

        let mut candidate = self.clone();
        candidate.tables[tbl_pos].name.clone_from(&new_name);
        candidate.tables[tbl_pos].raw_sql.clone_from(&new_table_sql);
        candidate.tables[tbl_pos].foreign_keys =
            TableSchema::from_sql(candidate.tables[tbl_pos].root_page, &new_table_sql)?
                .foreign_keys;
        for (pos, child_sql) in &rewritten_fk_tables {
            candidate.tables[*pos].foreign_keys =
                TableSchema::from_sql(candidate.tables[*pos].root_page, child_sql)?.foreign_keys;
            candidate.tables[*pos].raw_sql.clone_from(child_sql);
        }
        for (pos, idx_sql) in &rewritten_indexes {
            candidate.indexes[*pos].table_name.clone_from(&new_name);
            candidate.indexes[*pos].raw_sql.clone_from(idx_sql);
        }
        for (pos, new_auto) in &rewritten_autoindexes {
            candidate.indexes[*pos].table_name.clone_from(&new_name);
            candidate.indexes[*pos].name.clone_from(new_auto);
        }
        for (pos, view_sql) in &rewritten_views {
            candidate.views[*pos] = ViewSchema::from_sql(view_sql)?;
        }
        for tr in &mut candidate.triggers {
            let rewritten =
                rewrite_rename_table_in_trigger_sql(&tr.def.raw_sql, &old_table.name, &new_name);
            let on_renamed_table = tr.def.table.eq_ignore_ascii_case(&old_table.name);
            if on_renamed_table || rewritten != tr.def.raw_sql {
                if let Ok(reparsed_tr) = TriggerSchema::from_sql(&rewritten) {
                    *tr = reparsed_tr;
                } else {
                    if on_renamed_table {
                        tr.def.table.clone_from(&new_name);
                    }
                    tr.def.raw_sql = rewritten;
                }
            }
        }
        for view in &candidate.views {
            let built = crate::planner::PlanBuilder::build(
                crate::sql::Statement::Select(Box::new(view.query.clone())),
                &candidate,
            )
            .map_err(|err| {
                SchemaError::InvalidAlterTable(format!("error in view {}: {err}", view.name))
            })?;
            let view_cols = extract_view_cols(&built);
            validate_view_triggers_columns(&candidate.triggers, &view.name, &view_cols)?;
        }
        validate_table_triggers_columns(&candidate.triggers, &candidate.tables)?;

        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();

        *self = candidate;
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    fn alter_rename_column<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        tbl_pos: usize,
        old_name: String,
        new_name: String,
    ) -> Result<(), SchemaError> {
        let table = self.tables[tbl_pos].clone();
        if is_implicit_rowid_name(&old_name) {
            return Err(SchemaError::InvalidAlterTable(format!(
                "cannot rename rowid alias: {old_name}"
            )));
        }
        if is_implicit_rowid_name(&new_name) {
            return Err(SchemaError::InvalidAlterTable(format!(
                "cannot rename to rowid alias: {new_name}"
            )));
        }
        let Some(old_idx) = table.column_index(&old_name) else {
            return Err(SchemaError::ColumnNotFound {
                table: table.name,
                column: old_name,
            });
        };
        if self.tables[tbl_pos]
            .columns
            .iter()
            .enumerate()
            .any(|(idx, c)| idx != old_idx && c.name.eq_ignore_ascii_case(&new_name))
        {
            return Err(SchemaError::DuplicateColumn {
                table: table.name,
                column: new_name,
            });
        }

        let new_table_sql =
            rewrite_rename_column_in_table_sql(&table.raw_sql, &old_name, &new_name).map_err(
                |err| match err {
                    SchemaError::ColumnNotFound { column, .. } => SchemaError::ColumnNotFound {
                        table: table.name.clone(),
                        column,
                    },
                    other => other,
                },
            )?;

        let schema_cells = tx.read_table(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?)?;
        let (ops, rewritten_indexes, rewritten_views) = self.build_rename_column_ops(
            &schema_cells,
            &table.name,
            &old_name,
            &new_name,
            &new_table_sql,
        )?;

        let mut candidate = self.clone();
        let reparsed = TableSchema::from_sql(candidate.tables[tbl_pos].root_page, &new_table_sql)?;
        candidate.tables[tbl_pos].columns = reparsed.columns;
        candidate.tables[tbl_pos].gen_eval_order = reparsed.gen_eval_order;
        candidate.tables[tbl_pos].checks = reparsed.checks;
        candidate.tables[tbl_pos].foreign_keys = reparsed.foreign_keys;
        candidate.tables[tbl_pos].raw_sql = new_table_sql;
        for (pos, idx_sql) in rewritten_indexes {
            for col in &mut candidate.indexes[pos].columns {
                if col.column_index == Some(old_idx) {
                    col.column_name.clone_from(&new_name);
                }
            }
            if let Ok(crate::sql::Statement::CreateIndex {
                columns: idx_cols,
                where_clause,
                ..
            }) = parse_statement(&idx_sql)
            {
                for (i, col_schema) in candidate.indexes[pos].columns.iter_mut().enumerate() {
                    if col_schema.expr.is_some()
                        && let Some(def) = idx_cols.get(i)
                        && def.expr.is_some()
                    {
                        col_schema.expr.clone_from(&def.expr);
                    }
                }
                candidate.indexes[pos].where_clause = where_clause;
            }
            candidate.indexes[pos].raw_sql = idx_sql;
        }
        for tr in &mut candidate.triggers {
            if tr.def.table.eq_ignore_ascii_case(&table.name) {
                let rewritten =
                    rewrite_rename_column_in_trigger_sql(&tr.def.raw_sql, &old_name, &new_name);
                if let Ok(reparsed_tr) = TriggerSchema::from_sql(&rewritten) {
                    *tr = reparsed_tr;
                }
            }
        }
        for (pos, view_sql) in rewritten_views {
            candidate.views[pos] = ViewSchema::from_sql(&view_sql)?;
        }
        for view in &candidate.views {
            let built = crate::planner::PlanBuilder::build(
                crate::sql::Statement::Select(Box::new(view.query.clone())),
                &candidate,
            )
            .map_err(|err| {
                SchemaError::InvalidAlterTable(format!("error in view {}: {err}", view.name))
            })?;
            let view_cols = extract_view_cols(&built);
            validate_view_triggers_columns(&candidate.triggers, &view.name, &view_cols)?;
        }
        validate_table_triggers_columns(&candidate.triggers, &candidate.tables)?;

        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();

        *self = candidate;
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    fn build_rename_column_ops(
        &self,
        schema_cells: &[TableLeafCell],
        table_name: &str,
        old_name: &str,
        new_name: &str,
        new_table_sql: &str,
    ) -> Result<RenameColumnOps, SchemaError> {
        let schema_root = PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?;
        let mut ops: Vec<BtreeMutation> = Vec::new();
        let mut rewritten_indexes: Vec<(usize, String)> = Vec::new();
        let mut rewritten_views: Vec<(usize, String)> = Vec::new();

        for cell in schema_cells {
            if cell.values.len() < 5 {
                continue;
            }
            let Some(Value::Text(obj_type)) = cell.values.first() else {
                continue;
            };
            let Some(Value::Text(obj_name)) = cell.values.get(1) else {
                continue;
            };
            let Some(Value::Text(tbl_name)) = cell.values.get(2) else {
                continue;
            };

            if obj_type.eq_ignore_ascii_case("table") && obj_name.eq_ignore_ascii_case(table_name) {
                let mut updated = cell.values.clone();
                updated[4] = Value::Text(new_table_sql.to_owned());
                ops.push(BtreeMutation::TableUpdate {
                    root_page: schema_root,
                    old_rowid: cell.rowid,
                    new_rowid: cell.rowid,
                    values: updated,
                });
            } else if obj_type.eq_ignore_ascii_case("index")
                && tbl_name.eq_ignore_ascii_case(table_name)
                && let Value::Text(idx_sql) = &cell.values[4]
            {
                let (rewritten_idx_sql, changed) =
                    rewrite_rename_column_in_index_sql(idx_sql, old_name, new_name)?;
                if changed {
                    let mut updated = cell.values.clone();
                    updated[4] = Value::Text(rewritten_idx_sql.clone());
                    ops.push(BtreeMutation::TableUpdate {
                        root_page: schema_root,
                        old_rowid: cell.rowid,
                        new_rowid: cell.rowid,
                        values: updated,
                    });
                    if let Some(pos) = self
                        .indexes
                        .iter()
                        .position(|i| i.name.eq_ignore_ascii_case(obj_name))
                    {
                        rewritten_indexes.push((pos, rewritten_idx_sql));
                    }
                }
            } else if obj_type.eq_ignore_ascii_case("view")
                && let Value::Text(view_sql) = &cell.values[4]
                && let Some(rewritten_view_sql) =
                    rewrite_rename_column_in_view_sql(view_sql, table_name, old_name, new_name)?
            {
                let mut updated = cell.values.clone();
                updated[4] = Value::Text(rewritten_view_sql.clone());
                ops.push(BtreeMutation::TableUpdate {
                    root_page: schema_root,
                    old_rowid: cell.rowid,
                    new_rowid: cell.rowid,
                    values: updated,
                });
                if let Some(pos) = self
                    .views
                    .iter()
                    .position(|v| v.name.eq_ignore_ascii_case(obj_name))
                {
                    rewritten_views.push((pos, rewritten_view_sql));
                }
            } else if obj_type.eq_ignore_ascii_case("trigger")
                && tbl_name.eq_ignore_ascii_case(table_name)
                && let Value::Text(tr_sql) = &cell.values[4]
            {
                let rewritten_tr = rewrite_rename_column_in_trigger_sql(tr_sql, old_name, new_name);
                if rewritten_tr != *tr_sql {
                    let mut updated = cell.values.clone();
                    updated[4] = Value::Text(rewritten_tr);
                    ops.push(BtreeMutation::TableUpdate {
                        root_page: schema_root,
                        old_rowid: cell.rowid,
                        new_rowid: cell.rowid,
                        values: updated,
                    });
                }
            }
        }

        Ok((ops, rewritten_indexes, rewritten_views))
    }

    fn alter_add_column<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        tbl_pos: usize,
        column: ColumnDef,
        raw_col_def: &str,
    ) -> Result<(), SchemaError> {
        let table_name = self.tables[tbl_pos].name.clone();
        if column.primary_key {
            return Err(SchemaError::InvalidAlterTable(
                "Cannot add a PRIMARY KEY column".to_owned(),
            ));
        }
        if column.unique {
            return Err(SchemaError::InvalidAlterTable(
                "Cannot add a UNIQUE column".to_owned(),
            ));
        }
        if is_implicit_rowid_name(&column.name) {
            return Err(SchemaError::InvalidAlterTable(format!(
                "cannot add rowid alias: {}",
                column.name
            )));
        }
        if self.tables[tbl_pos].column_index(&column.name).is_some() {
            return Err(SchemaError::DuplicateColumn {
                table: table_name,
                column: column.name,
            });
        }

        let col_schema = ColumnSchema::from_def(column);
        if col_schema.is_stored_generated() {
            return Err(SchemaError::InvalidAlterTable(
                "cannot add a STORED column".to_owned(),
            ));
        }
        if self.tables[tbl_pos].strict {
            crate::schema::table::validate_strict_column_type(
                &col_schema.name,
                &col_schema.data_type,
            )?;
        }
        let null_default = col_schema.not_null
            && !col_schema.is_generated()
            && col_schema.default_expr.is_none()
            && matches!(col_schema.default_value, Value::Null);
        if null_default || col_schema.default_expr.is_some() {
            let table = &self.tables[tbl_pos];
            let populated = if table.without_rowid {
                !tx.read_index(table.root_page)?.is_empty()
            } else {
                tx.max_table_rowid(table.root_page)?.is_some()
            };
            if populated {
                let message = if null_default {
                    "Cannot add a NOT NULL column with default value NULL"
                } else {
                    "Cannot add a column with non-constant default"
                };
                return Err(SchemaError::InvalidAlterTable(message.to_owned()));
            }
        }

        let new_table_sql = rewrite_add_column_sql(&self.tables[tbl_pos].raw_sql, raw_col_def)?;
        let schema_root = PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?;
        let schema_cells = tx.read_table(schema_root)?;
        let mut ops = Vec::new();
        for cell in &schema_cells {
            if cell.values.len() < 5 {
                continue;
            }
            let Some(Value::Text(obj_type)) = cell.values.first() else {
                continue;
            };
            let Some(Value::Text(obj_name)) = cell.values.get(1) else {
                continue;
            };
            if obj_type.eq_ignore_ascii_case("table") && obj_name.eq_ignore_ascii_case(&table_name)
            {
                let mut updated = cell.values.clone();
                updated[4] = Value::Text(new_table_sql.clone());
                ops.push(BtreeMutation::TableUpdate {
                    root_page: schema_root,
                    old_rowid: cell.rowid,
                    new_rowid: cell.rowid,
                    values: updated,
                });
            }
        }

        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();

        let parsed_updated = TableSchema::from_sql(self.tables[tbl_pos].root_page, &new_table_sql)?;
        self.tables[tbl_pos].columns.push(col_schema);
        self.tables[tbl_pos].checks = parsed_updated.checks;
        self.tables[tbl_pos].foreign_keys = parsed_updated.foreign_keys;
        self.tables[tbl_pos].without_rowid_layout = parsed_updated.without_rowid_layout;
        self.tables[tbl_pos].gen_eval_order = parsed_updated.gen_eval_order;
        self.tables[tbl_pos].raw_sql = new_table_sql;
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    fn alter_drop_column<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        tbl_pos: usize,
        column_name: &str,
    ) -> Result<(), SchemaError> {
        let table = self.tables[tbl_pos].clone();
        let plan = crate::schema::drop_column::plan_drop_column(self, &table, column_name)?;
        let schema_root = PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?;
        let schema_cells = tx.read_table(schema_root)?;
        let mut ops = Vec::new();
        for cell in &schema_cells {
            if cell.values.len() < 5 {
                continue;
            }
            let Some(Value::Text(obj_type)) = cell.values.first() else {
                continue;
            };
            let Some(Value::Text(obj_name)) = cell.values.get(1) else {
                continue;
            };
            if obj_type.eq_ignore_ascii_case("table") && obj_name.eq_ignore_ascii_case(&table.name)
            {
                let mut updated = cell.values.clone();
                updated[4] = Value::Text(plan.rewritten_sql.clone());
                ops.push(BtreeMutation::TableUpdate {
                    root_page: schema_root,
                    old_rowid: cell.rowid,
                    new_rowid: cell.rowid,
                    values: updated,
                });
            }
        }

        if let Some(layout) = table.without_rowid_layout() {
            if let Some(col_idx) = table.column_index(column_name)
                && let Some(slot) = layout.table_to_record_slot[col_idx]
            {
                let specs = layout.index_specs();
                let raw_entries = tx.read_index(table.root_page)?;
                for raw_entry in raw_entries {
                    if slot < raw_entry.len() {
                        let mut updated = raw_entry.clone();
                        updated.remove(slot);
                        ops.push(BtreeMutation::IndexDelete {
                            root_page: table.root_page,
                            specs: specs.clone(),
                            entry: raw_entry,
                        });
                        ops.push(BtreeMutation::IndexInsert {
                            root_page: table.root_page,
                            specs: specs.clone(),
                            unique: true,
                            entry: updated,
                        });
                    }
                }
            }
        } else if let Some(phys_idx) = plan.physical_record_index {
            let cells = tx.read_table(table.root_page)?;
            for cell in cells {
                let mut values = cell.values;
                if phys_idx < values.len() {
                    values.remove(phys_idx);
                    ops.push(BtreeMutation::TableUpdate {
                        root_page: table.root_page,
                        old_rowid: cell.rowid,
                        new_rowid: cell.rowid,
                        values,
                    });
                }
            }
        }

        let mut candidate = self.clone();
        let dropped_col_idx = table.column_index(column_name);
        let updated_table = TableSchema::from_sql(table.root_page, &plan.rewritten_sql)?;
        candidate.tables[tbl_pos] = updated_table;
        if let Some(dropped_idx) = dropped_col_idx {
            for idx in &mut candidate.indexes {
                if !idx
                    .table_name
                    .eq_ignore_ascii_case(&candidate.tables[tbl_pos].name)
                {
                    continue;
                }
                if !idx.raw_sql.is_empty()
                    && let Ok(rebuilt) = IndexSchema::from_sql(
                        idx.root_page,
                        &candidate.tables[tbl_pos],
                        &idx.raw_sql,
                    )
                {
                    *idx = rebuilt;
                } else {
                    for col in &mut idx.columns {
                        if let Some(c_idx) = col.column_index
                            && c_idx > dropped_idx
                        {
                            col.column_index = Some(c_idx - 1);
                        }
                    }
                }
            }
        }
        for view in &candidate.views {
            let built = crate::planner::PlanBuilder::build(
                crate::sql::Statement::Select(Box::new(view.query.clone())),
                &candidate,
            )
            .map_err(|err| {
                SchemaError::InvalidAlterTable(format!("error in view {}: {err}", view.name))
            })?;
            let view_cols = extract_view_cols(&built);
            validate_view_triggers_columns(&candidate.triggers, &view.name, &view_cols)?;
        }
        validate_table_triggers_columns(&candidate.triggers, &candidate.tables)?;

        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();

        *self = candidate;
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    /// Registers a `CREATE VIEW` in `sqlite_schema` (`rootpage = 0`) and updates the catalog.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if the name is reserved, already exists, or writing fails.
    pub fn create_view<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        if_not_exists: bool,
        name: String,
        columns: Option<Vec<String>>,
        query: QueryExpr,
        raw_sql: String,
    ) -> Result<(), SchemaError> {
        let lower = name.to_ascii_lowercase();
        if lower.starts_with("sqlite_") {
            return Err(SchemaError::ReservedTableName(name));
        }
        if self.get_table(&name).is_some() {
            return Err(SchemaError::TableAlreadyExists(name));
        }
        if self.get_index(&name).is_some() {
            return Err(SchemaError::IndexAlreadyExists(name));
        }
        if self.get_view(&name).is_some() {
            if if_not_exists {
                return Ok(());
            }
            return Err(SchemaError::ViewAlreadyExists(name));
        }

        let schema_rowid = self.allocate_schema_rowid(tx)?;
        let row = [
            Value::Text("view".to_owned()),
            Value::Text(name.clone()),
            Value::Text(name.clone()),
            Value::Integer(0),
            Value::Text(raw_sql.clone()),
        ];
        tx.insert_table_row(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?, schema_rowid, &row)?;
        tx.mark_schema_modified();
        self.next_schema_rowid = schema_rowid.checked_add(1).ok_or_else(|| {
            SchemaError::InvalidCatalogRow("sqlite_schema rowid overflow".to_owned())
        })?;
        self.views.push(ViewSchema {
            name,
            columns,
            query,
            raw_sql,
        });
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    /// Drops a named view from `sqlite_schema` and removes it from the in-memory catalog.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `name` is a table, missing (without `IF EXISTS`), or writing fails.
    pub fn drop_view<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: &str,
        if_exists: bool,
    ) -> Result<(), SchemaError> {
        if self.get_table(name).is_some() {
            return Err(SchemaError::InvalidCatalogRow(format!(
                "use DROP TABLE to delete table {name}"
            )));
        }
        let Some(pos) = self
            .views
            .iter()
            .position(|v| v.name.eq_ignore_ascii_case(name))
        else {
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::ViewNotFound(name.to_owned()));
        };

        let view_name = self.views[pos].name.clone();
        let schema_root = PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?;
        let schema_cells = tx.read_table(schema_root)?;
        let mut ops = Vec::new();
        for cell in &schema_cells {
            if cell.values.len() < 5 {
                continue;
            }
            let Some(Value::Text(obj_type)) = cell.values.first() else {
                continue;
            };
            let Some(Value::Text(obj_name)) = cell.values.get(1) else {
                continue;
            };
            if obj_type.eq_ignore_ascii_case("view") && obj_name.eq_ignore_ascii_case(&view_name) {
                ops.push(BtreeMutation::TableDelete {
                    root_page: schema_root,
                    rowid: cell.rowid,
                });
            } else if obj_type.eq_ignore_ascii_case("trigger")
                && let Some(Value::Text(tbl_name)) = cell.values.get(2)
                && tbl_name.eq_ignore_ascii_case(&view_name)
            {
                ops.push(BtreeMutation::TableDelete {
                    root_page: schema_root,
                    rowid: cell.rowid,
                });
            }
        }
        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();
        self.views.remove(pos);
        self.triggers
            .retain(|t| !t.def.table.eq_ignore_ascii_case(&view_name));
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    /// Returns all triggers loaded from `sqlite_schema`.
    #[must_use]
    pub fn triggers(&self) -> &[TriggerSchema] {
        &self.triggers
    }

    /// Looks up a trigger by name (case-insensitive).
    #[must_use]
    pub fn get_trigger(&self, name: &str) -> Option<&TriggerSchema> {
        self.triggers
            .iter()
            .find(|t| t.def.name.eq_ignore_ascii_case(name))
    }

    /// Returns triggers attached to `table` for `timing` in **reverse creation order (LIFO)**,
    /// matching SQLite's exact firing order.
    #[must_use]
    pub fn triggers_for_table(
        &self,
        table: &str,
        timing: crate::sql::TriggerTiming,
    ) -> Vec<&TriggerSchema> {
        self.triggers
            .iter()
            .chain(&self.connection_triggers)
            .rev()
            .filter(|t| t.def.table.eq_ignore_ascii_case(table) && t.def.timing == timing)
            .collect()
    }

    /// Returns `true` if `table` has any trigger attached to it.
    #[must_use]
    pub fn has_triggers_on_table(&self, table: &str) -> bool {
        self.triggers
            .iter()
            .chain(&self.connection_triggers)
            .any(|t| t.def.table.eq_ignore_ascii_case(table))
    }

    /// Registers a `CREATE TRIGGER` in `sqlite_schema` (`rootpage = 0`) and updates the catalog.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if the name is reserved/duplicate, target table is missing or a
    /// view, `OLD.*`/`NEW.*`/`UPDATE OF` validation fails, or writing fails.
    pub fn create_trigger<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        mut def: crate::sql::TriggerDef,
    ) -> Result<(), SchemaError> {
        let lower = def.name.to_ascii_lowercase();
        if lower.starts_with("sqlite_") {
            return Err(SchemaError::ReservedTableName(def.name));
        }
        if self.get_trigger(&def.name).is_some() {
            if def.if_not_exists {
                return Ok(());
            }
            return Err(SchemaError::InvalidTableDefinition(format!(
                "trigger {} already exists",
                def.name
            )));
        }
        let target_table = self.get_table(&def.table).cloned();
        let target_view = if target_table.is_none() {
            self.get_view(&def.table).cloned()
        } else {
            None
        };
        if target_table.is_none() && target_view.is_none() {
            return Err(SchemaError::TableNotFound(def.table));
        }
        let target_is_view = target_view.is_some();
        crate::execution::executor::view_trigger::validate_trigger_target(
            &def.table,
            def.timing,
            target_is_view,
        )
        .map_err(|e| SchemaError::InvalidTableDefinition(e.to_string()))?;
        if def.timing != crate::sql::TriggerTiming::InsteadOf {
            crate::execution::executor::view_trigger::validate_trigger_event_refs(&def)
                .map_err(|e| SchemaError::InvalidTableDefinition(e.to_string()))?;
        }
        if let Some(table) = &target_table {
            validate_trigger_def(&def, table)?;
            def.table.clone_from(&table.name);
        } else if let Some(view) = &target_view {
            def.table.clone_from(&view.name);
        }

        let schema_rowid = self.allocate_schema_rowid(tx)?;
        let row = [
            Value::Text("trigger".to_owned()),
            Value::Text(def.name.clone()),
            Value::Text(def.table.clone()),
            Value::Integer(0),
            Value::Text(def.raw_sql.clone()),
        ];
        tx.insert_table_row(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?, schema_rowid, &row)?;
        tx.mark_schema_modified();
        self.next_schema_rowid = schema_rowid.checked_add(1).ok_or_else(|| {
            SchemaError::InvalidCatalogRow("sqlite_schema rowid overflow".to_owned())
        })?;
        self.triggers.push(TriggerSchema { def });
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    /// Drops a named trigger from `sqlite_schema` and removes it from the in-memory catalog.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `name` is missing (without `IF EXISTS`) or writing fails.
    pub fn drop_trigger<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: &str,
        if_exists: bool,
    ) -> Result<(), SchemaError> {
        let Some(pos) = self
            .triggers
            .iter()
            .position(|t| t.def.name.eq_ignore_ascii_case(name))
        else {
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::InvalidTableDefinition(format!(
                "no such trigger: {name}"
            )));
        };

        let trigger_name = self.triggers[pos].def.name.clone();
        let schema_root = PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?;
        let schema_cells = tx.read_table(schema_root)?;
        let mut ops = Vec::new();
        for cell in &schema_cells {
            if cell.values.len() < 5 {
                continue;
            }
            let Some(Value::Text(obj_type)) = cell.values.first() else {
                continue;
            };
            let Some(Value::Text(obj_name)) = cell.values.get(1) else {
                continue;
            };
            if obj_type.eq_ignore_ascii_case("trigger")
                && obj_name.eq_ignore_ascii_case(&trigger_name)
            {
                ops.push(BtreeMutation::TableDelete {
                    root_page: schema_root,
                    rowid: cell.rowid,
                });
            }
        }
        tx.execute_mutations(&ops)?;
        tx.mark_schema_modified();
        self.triggers.remove(pos);
        self.version = self.version.wrapping_add(1);
        Ok(())
    }

    fn resolve_analyze_targets(
        &self,
        target: Option<&str>,
    ) -> Result<Vec<(TableSchema, Option<IndexSchema>)>, SchemaError> {
        match target {
            None => Ok(self
                .tables
                .iter()
                .filter(|t| !t.name.to_ascii_lowercase().starts_with("sqlite_"))
                .cloned()
                .map(|t| (t, None))
                .collect()),
            Some(name) => {
                if name.to_ascii_lowercase().starts_with("sqlite_") {
                    return Err(SchemaError::ReservedTableName(name.to_owned()));
                }
                if let Some(table) = self.get_table(name) {
                    return Ok(vec![(table.clone(), None)]);
                }
                if let Some(index) = self.get_index(name) {
                    let table = self
                        .get_table(&index.table_name)
                        .ok_or_else(|| SchemaError::TableNotFound(index.table_name.clone()))?;
                    return Ok(vec![(table.clone(), Some(index.clone()))]);
                }
                Err(SchemaError::TableNotFound(name.to_owned()))
            }
        }
    }
}

fn compute_index_stat1(index: &IndexSchema, sorted_entries: &[Vec<Value>]) -> String {
    let total = u64::try_from(sorted_entries.len()).unwrap_or(u64::MAX);
    let key_cols = index.columns.len();
    if total == 0 || key_cols == 0 {
        return total.to_string();
    }

    let specs = index.specs();
    let mut distinct = vec![1u64; key_cols];
    for pair in sorted_entries.windows(2) {
        let mut first_diff = key_cols;
        for (col_pos, spec) in specs.iter().enumerate() {
            let va = pair[0].get(col_pos).unwrap_or(&Value::Null);
            let vb = pair[1].get(col_pos).unwrap_or(&Value::Null);
            if va.sqlite_cmp_collation(vb, spec.collation) != std::cmp::Ordering::Equal {
                first_diff = col_pos;
                break;
            }
        }
        for count in distinct.iter_mut().skip(first_diff) {
            *count += 1;
        }
    }

    let prefix_averages: Vec<u64> = distinct
        .into_iter()
        .map(|d| total.div_ceil(d).max(1))
        .collect();
    crate::schema::IndexStats::format_stat1(total, &prefix_averages)
}

fn is_implicit_rowid_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("rowid")
        || name.eq_ignore_ascii_case("_rowid_")
        || name.eq_ignore_ascii_case("oid")
}

fn rename_autoindex_name(current_name: &str, old_table: &str, new_table: &str) -> String {
    let prefix_len = "sqlite_autoindex_".len() + old_table.len();
    let lower = current_name.to_ascii_lowercase();
    let expected_prefix = format!("sqlite_autoindex_{}", old_table.to_ascii_lowercase());
    if lower.starts_with(&expected_prefix) && current_name.len() >= prefix_len {
        format!(
            "sqlite_autoindex_{new_table}{}",
            &current_name[prefix_len..]
        )
    } else {
        current_name.to_owned()
    }
}

fn extract_view_cols(plan: &crate::planner::LogicalPlan) -> Vec<String> {
    match plan {
        crate::planner::LogicalPlan::Select(sel) => {
            sel.projections.iter().map(|p| p.name.clone()).collect()
        }
        crate::planner::LogicalPlan::ConstantSelect(cs) => {
            cs.projections.iter().map(|p| p.name.clone()).collect()
        }
        crate::planner::LogicalPlan::CompoundSelect(comp) => extract_view_cols(&comp.left),
        crate::planner::LogicalPlan::WithQuery(wq) => extract_view_cols(&wq.body),
        _ => Vec::new(),
    }
}

#[allow(clippy::too_many_lines)]
fn validate_trigger_columns(
    tr: &TriggerSchema,
    has_col: &dyn Fn(&str) -> bool,
) -> Result<(), SchemaError> {
    fn check_expr(
        expr: &crate::sql::Expr,
        tr_name: &str,
        has_col: &dyn Fn(&str) -> bool,
    ) -> Result<(), SchemaError> {
        crate::sql::try_visit_expr(expr, &mut |e| {
            match e {
                crate::sql::Expr::Column {
                    table: Some(qual),
                    name,
                } if (qual.eq_ignore_ascii_case("new") || qual.eq_ignore_ascii_case("old"))
                    && !is_implicit_rowid_name(name)
                    && !has_col(name) =>
                {
                    return Err(SchemaError::InvalidAlterTable(format!(
                        "error in trigger {tr_name} after rename: no such column: {qual}.{name}"
                    )));
                }
                crate::sql::Expr::Exists { query, .. }
                | crate::sql::Expr::ScalarSubquery(query)
                | crate::sql::Expr::InSubquery { query, .. } => {
                    check_query_expr(query, tr_name, has_col)?;
                }
                _ => {}
            }
            Ok(true)
        })
    }

    fn check_select_items(
        items: &[crate::sql::SelectItem],
        tr_name: &str,
        has_col: &dyn Fn(&str) -> bool,
    ) -> Result<(), SchemaError> {
        for item in items {
            if let crate::sql::SelectItem::Expr { expr, .. } = item {
                check_expr(expr, tr_name, has_col)?;
            }
        }
        Ok(())
    }

    fn check_table_ref(
        tbl: &crate::sql::TableRef,
        tr_name: &str,
        has_col: &dyn Fn(&str) -> bool,
    ) -> Result<(), SchemaError> {
        if let crate::sql::TableRef::Subquery { query, .. } = tbl {
            check_query_expr(query, tr_name, has_col)?;
        }
        Ok(())
    }

    fn check_with_clause(
        with: &crate::sql::WithClause,
        tr_name: &str,
        has_col: &dyn Fn(&str) -> bool,
    ) -> Result<(), SchemaError> {
        for cte in &with.ctes {
            check_query_expr(&cte.query, tr_name, has_col)?;
        }
        Ok(())
    }

    fn check_select_stmt(
        sel: &crate::sql::SelectStatement,
        tr_name: &str,
        has_col: &dyn Fn(&str) -> bool,
    ) -> Result<(), SchemaError> {
        check_select_items(&sel.columns, tr_name, has_col)?;
        if let Some(ref from) = sel.from {
            check_table_ref(from, tr_name, has_col)?;
        }
        for join in &sel.joins {
            check_table_ref(&join.table, tr_name, has_col)?;
            if let Some(ref on) = join.on {
                check_expr(on, tr_name, has_col)?;
            }
        }
        if let Some(ref filter) = sel.filter {
            check_expr(filter, tr_name, has_col)?;
        }
        for expr in &sel.group_by {
            check_expr(expr, tr_name, has_col)?;
        }
        if let Some(ref having) = sel.having {
            check_expr(having, tr_name, has_col)?;
        }
        for item in &sel.order_by {
            check_expr(&item.expr, tr_name, has_col)?;
        }
        if let Some(ref limit) = sel.limit {
            check_expr(limit, tr_name, has_col)?;
        }
        if let Some(ref offset) = sel.offset {
            check_expr(offset, tr_name, has_col)?;
        }
        Ok(())
    }

    fn check_query_body(
        body: &crate::sql::QueryBody,
        tr_name: &str,
        has_col: &dyn Fn(&str) -> bool,
    ) -> Result<(), SchemaError> {
        match body {
            crate::sql::QueryBody::Select(sel) => check_select_stmt(sel, tr_name, has_col),
            crate::sql::QueryBody::Compound { left, right, .. } => {
                check_query_body(left, tr_name, has_col)?;
                check_select_stmt(right, tr_name, has_col)
            }
        }
    }

    fn check_query_expr(
        query: &crate::sql::QueryExpr,
        tr_name: &str,
        has_col: &dyn Fn(&str) -> bool,
    ) -> Result<(), SchemaError> {
        if let Some(ref with) = query.with {
            check_with_clause(with, tr_name, has_col)?;
        }
        check_query_body(&query.body, tr_name, has_col)?;
        for item in &query.order_by {
            check_expr(&item.expr, tr_name, has_col)?;
        }
        if let Some(ref limit) = query.limit {
            check_expr(limit, tr_name, has_col)?;
        }
        if let Some(ref offset) = query.offset {
            check_expr(offset, tr_name, has_col)?;
        }
        Ok(())
    }

    if let Some(ref when_expr) = tr.def.when {
        check_expr(when_expr, &tr.def.name, has_col)?;
    }
    for stmt in &tr.def.body {
        match stmt {
            crate::sql::Statement::Insert {
                with,
                source,
                on_conflict,
                returning,
                ..
            } => {
                if let Some(w) = with {
                    check_with_clause(w, &tr.def.name, has_col)?;
                }
                match source {
                    crate::sql::InsertSource::Values(rows) => {
                        for row in rows {
                            for e in row {
                                check_expr(e, &tr.def.name, has_col)?;
                            }
                        }
                    }
                    crate::sql::InsertSource::Select(query) => {
                        check_query_expr(query, &tr.def.name, has_col)?;
                    }
                    crate::sql::InsertSource::DefaultValues => {}
                }
                for uc in on_conflict {
                    if let Some(ref target) = uc.target
                        && let Some(ref wc) = target.where_clause
                    {
                        check_expr(wc, &tr.def.name, has_col)?;
                    }
                    if let crate::sql::UpsertAction::DoUpdate {
                        assignments,
                        where_clause,
                    } = &uc.action
                    {
                        for (_, e) in assignments {
                            check_expr(e, &tr.def.name, has_col)?;
                        }
                        if let Some(wc) = where_clause {
                            check_expr(wc, &tr.def.name, has_col)?;
                        }
                    }
                }
                check_select_items(returning, &tr.def.name, has_col)?;
            }
            crate::sql::Statement::Update {
                with,
                assignments,
                from,
                joins,
                filter,
                returning,
                ..
            } => {
                if let Some(w) = with {
                    check_with_clause(w, &tr.def.name, has_col)?;
                }
                for (_, e) in assignments {
                    check_expr(e, &tr.def.name, has_col)?;
                }
                if let Some(tbl) = from {
                    check_table_ref(tbl, &tr.def.name, has_col)?;
                }
                for join in joins {
                    check_table_ref(&join.table, &tr.def.name, has_col)?;
                    if let Some(ref on) = join.on {
                        check_expr(on, &tr.def.name, has_col)?;
                    }
                }
                if let Some(e) = filter {
                    check_expr(e, &tr.def.name, has_col)?;
                }
                check_select_items(returning, &tr.def.name, has_col)?;
            }
            crate::sql::Statement::Delete {
                with,
                filter,
                returning,
                ..
            } => {
                if let Some(w) = with {
                    check_with_clause(w, &tr.def.name, has_col)?;
                }
                if let Some(e) = filter {
                    check_expr(e, &tr.def.name, has_col)?;
                }
                check_select_items(returning, &tr.def.name, has_col)?;
            }
            crate::sql::Statement::Select(query) => {
                check_query_expr(query, &tr.def.name, has_col)?;
            }
            _ => {}
        }
    }
    Ok(())
}

fn validate_view_triggers_columns(
    triggers: &[TriggerSchema],
    view_name: &str,
    view_cols: &[String],
) -> Result<(), SchemaError> {
    for tr in triggers {
        if tr.def.timing != crate::sql::TriggerTiming::InsteadOf
            || !tr.def.table.eq_ignore_ascii_case(view_name)
        {
            continue;
        }
        validate_trigger_columns(tr, &|name| {
            view_cols.iter().any(|c| c.eq_ignore_ascii_case(name))
        })?;
    }
    Ok(())
}

fn validate_table_triggers_columns(
    triggers: &[TriggerSchema],
    tables: &[TableSchema],
) -> Result<(), SchemaError> {
    for tr in triggers {
        if tr.def.timing == crate::sql::TriggerTiming::InsteadOf {
            continue;
        }
        let Some(table) = tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(&tr.def.table))
        else {
            continue;
        };
        validate_trigger_columns(tr, &|name| table.column_index(name).is_some())?;
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn rewrite_rename_table_in_trigger_sql(sql: &str, old_table: &str, new_table: &str) -> String {
    // Token-aware identifier rewrite for `CREATE TRIGGER ... ON <old_table>` and
    // table references (`INTO`, `UPDATE`, `FROM`, `JOIN`, `<old_table>.col`) inside
    // `WHEN` / `BEGIN ... END` trigger bodies.
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + new_table.len());
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_body = false;
    let mut prev_word = String::new();
    let mut after_dot = false;
    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            out.push(b as char);
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end] != b'"' {
                end += 1;
            }
            let ident = &sql[start..end];
            let is_target_pos = !after_dot
                && (prev_word.eq_ignore_ascii_case("on")
                    || (in_body
                        && (prev_word.eq_ignore_ascii_case("into")
                            || prev_word.eq_ignore_ascii_case("update")
                            || prev_word.eq_ignore_ascii_case("from")
                            || prev_word.eq_ignore_ascii_case("join")
                            || bytes.get(end + 1) == Some(&b'.'))));
            out.push('"');
            if is_target_pos && ident.eq_ignore_ascii_case(old_table) {
                out.push_str(new_table);
            } else {
                out.push_str(ident);
            }
            if end < bytes.len() {
                out.push('"');
                i = end + 1;
            } else {
                i = end;
            }
            in_double = false;
            prev_word.clear();
            after_dot = false;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            out.push('\'');
            i += 1;
            after_dot = false;
            continue;
        }
        if b == b'"' {
            in_double = true;
            continue;
        }
        if b == b'.' {
            out.push('.');
            after_dot = true;
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            let mut next_ws = i;
            while next_ws < bytes.len() && bytes[next_ws].is_ascii_whitespace() {
                next_ws += 1;
            }
            let next_non_ws = bytes.get(next_ws).copied();
            let is_func = next_non_ws == Some(b'(');
            let is_qual_dot = bytes.get(i).copied() == Some(b'.');
            let is_table_kw = prev_word.eq_ignore_ascii_case("on")
                || (in_body
                    && (prev_word.eq_ignore_ascii_case("into")
                        || prev_word.eq_ignore_ascii_case("update")
                        || prev_word.eq_ignore_ascii_case("from")
                        || prev_word.eq_ignore_ascii_case("join")));
            let is_target_pos = !after_dot && (is_table_kw || (in_body && is_qual_dot && !is_func));
            if is_target_pos && word.eq_ignore_ascii_case(old_table) {
                out.push_str(new_table);
            } else {
                out.push_str(word);
            }
            if word.eq_ignore_ascii_case("when") || word.eq_ignore_ascii_case("begin") {
                in_body = true;
            }
            word.clone_into(&mut prev_word);
            after_dot = false;
            continue;
        }
        out.push(b as char);
        if !b.is_ascii_whitespace() {
            prev_word.clear();
            after_dot = false;
        }
        i += 1;
    }
    out
}

fn rewrite_rename_column_in_trigger_sql(sql: &str, old_col: &str, new_col: &str) -> String {
    // Token-aware identifier rewrite for `UPDATE OF <old_col>`, `NEW.<old_col>`, `OLD.<old_col>`
    // inside a trigger's SQL while leaving string literals and function names untouched.
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut after_dot = false;
    let mut in_update_of_list = false;
    let mut prev_word = String::new();
    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            out.push(b as char);
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            out.push(b as char);
            if b == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            after_dot = false;
            out.push('\'');
            i += 1;
            continue;
        }
        if b == b'"' {
            in_double = true;
            after_dot = false;
            out.push('"');
            i += 1;
            continue;
        }
        if b == b'.' {
            after_dot = true;
            out.push('.');
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if in_update_of_list && word.eq_ignore_ascii_case("on") {
                in_update_of_list = false;
                out.push_str(word);
            } else if (in_update_of_list
                || (after_dot
                    && (prev_word.eq_ignore_ascii_case("new")
                        || prev_word.eq_ignore_ascii_case("old"))))
                && word.eq_ignore_ascii_case(old_col)
            {
                out.push_str(new_col);
            } else {
                out.push_str(word);
            }
            if word.eq_ignore_ascii_case("of") && prev_word.eq_ignore_ascii_case("update") {
                in_update_of_list = true;
            }
            prev_word.clear();
            prev_word.push_str(word);
            after_dot = false;
            continue;
        }
        if !b.is_ascii_whitespace() && b != b',' {
            after_dot = false;
        }
        out.push(b as char);
        i += 1;
    }
    out
}
