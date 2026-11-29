//! In-memory table and index catalog loaded from and persisted to `sqlite_schema`.

use sqlite_journal::JournalStore;
use sqlite_pager::{BtreeMutation, Pager};
use sqlite_storage::{LockableStore, PageId, PageStore, WritablePageStore};
use sqlite_types::{TableLeafCell, Value};

use crate::schema::{
    DatabaseStats, IndexSchema, SQLITE_STAT1_SQL, SQLITE_STAT1_TABLE, SchemaError, TableSchema,
};
use crate::sql::{ColumnDef, IndexColumnDef, parse_statement};
use crate::transaction::{TransactionManager, WriteTransaction};

const SQLITE_SCHEMA_ROOT_PAGE: u32 = 1;

/// Catalog of user tables and indexes stored in `sqlite_schema` (rooted at page 1).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Catalog {
    tables: Vec<TableSchema>,
    indexes: Vec<IndexSchema>,
    next_schema_rowid: i64,
    version: u64,
}

impl Catalog {
    /// Builds a [`Catalog`] from raw `sqlite_schema` leaf cells.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if a `table` or `index` row in `sqlite_schema` has invalid
    /// metadata or malformed DDL SQL.
    pub fn load_from_cells(cells: &[TableLeafCell]) -> Result<Self, SchemaError> {
        let mut tables = Vec::new();
        let mut deferred_indexes: Vec<(PageId, String, String)> = Vec::new();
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

            let sql = match &cell.values[4] {
                Value::Text(text) => text.as_str(),
                Value::Null => continue,
                other => {
                    return Err(SchemaError::InvalidCatalogRow(format!(
                        "sqlite_schema.sql must be TEXT or NULL, found {other:?}"
                    )));
                }
            };

            let root_page = match cell.values[3] {
                Value::Integer(raw) if raw >= 2 => {
                    let raw_u32 = u32::try_from(raw).map_err(|_| {
                        SchemaError::InvalidCatalogRow(format!(
                            "sqlite_schema.rootpage out of u32 range: {raw}"
                        ))
                    })?;
                    PageId::new(raw_u32)?
                }
                ref other => {
                    return Err(SchemaError::InvalidCatalogRow(format!(
                        "invalid sqlite_schema.rootpage value: {other:?}"
                    )));
                }
            };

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

        let mut indexes = Vec::with_capacity(deferred_indexes.len());
        for (root_page, tbl_name, sql) in deferred_indexes {
            let table = tables
                .iter()
                .find(|t| t.name.eq_ignore_ascii_case(&tbl_name))
                .ok_or_else(|| SchemaError::TableNotFound(tbl_name.clone()))?;
            indexes.push(IndexSchema::from_sql(root_page, table, &sql)?);
        }

        let next_schema_rowid = max_rowid.checked_add(1).ok_or_else(|| {
            SchemaError::InvalidCatalogRow("sqlite_schema rowid overflow".to_owned())
        })?;

        Ok(Self {
            tables,
            indexes,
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

    /// Loads the catalog by reading `sqlite_schema` through `tx_mgr`.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if page 1 cannot be read or decoded.
    pub fn load<S: LockableStore + WritablePageStore, J: JournalStore>(
        tx_mgr: &mut TransactionManager<S, J>,
    ) -> Result<Self, SchemaError> {
        let cells = tx_mgr.read_table(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?)?;
        Self::load_from_cells(&cells)
    }

    /// Loads the catalog from an already lock-validated [`Pager`].
    ///
    /// # Errors
    /// Returns [`SchemaError`] if page 1 cannot be read or decoded.
    pub fn load_from_pager<S: PageStore>(pager: &Pager<S>) -> Result<Self, SchemaError> {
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
        raw_sql: String,
    ) -> Result<&TableSchema, SchemaError> {
        if name.to_ascii_lowercase().starts_with("sqlite_") {
            return Err(SchemaError::ReservedTableName(name));
        }
        self.create_table_inner(tx, name, columns, raw_sql)
    }

    fn create_table_inner<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: String,
        columns: Vec<ColumnDef>,
        raw_sql: String,
    ) -> Result<&TableSchema, SchemaError> {
        if self.get_table(&name).is_some() {
            return Err(SchemaError::TableAlreadyExists(name));
        }
        if self.get_index(&name).is_some() {
            return Err(SchemaError::IndexAlreadyExists(name));
        }

        let root_page = tx.allocate_table_leaf_page()?;
        let schema = TableSchema::from_create_table(root_page, name, columns, raw_sql)?;

        let rowid = self.next_schema_rowid;
        let schema_row = [
            Value::Text("table".to_owned()),
            Value::Text(schema.name.clone()),
            Value::Text(schema.name.clone()),
            Value::Integer(i64::from(root_page.get())),
            Value::Text(schema.raw_sql.clone()),
        ];

        tx.insert_table_row(PageId::new(SQLITE_SCHEMA_ROOT_PAGE)?, rowid, &schema_row)?;
        tx.mark_schema_modified();
        self.next_schema_rowid = rowid.checked_add(1).ok_or_else(|| {
            SchemaError::InvalidCatalogRow("sqlite_schema rowid overflow".to_owned())
        })?;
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
    #[allow(clippy::too_many_arguments)]
    pub fn create_index<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        name: String,
        table_name: &str,
        unique: bool,
        columns: Vec<IndexColumnDef>,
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
            raw_sql,
        )?;
        let specs = preview_schema.specs();
        let existing_rows = tx.read_table(table.root_page)?;
        let rowid_alias_idx = table.rowid_alias_index();
        let mut entries = Vec::with_capacity(existing_rows.len());

        for cell in existing_rows {
            let mut full_row = Vec::with_capacity(table.columns.len());
            for (idx, _) in table.columns.iter().enumerate() {
                if Some(idx) == rowid_alias_idx {
                    full_row.push(Value::Integer(cell.rowid));
                } else {
                    full_row.push(cell.values.get(idx).cloned().unwrap_or(Value::Null));
                }
            }
            entries.push(preview_schema.build_entry(&full_row, cell.rowid));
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

        let schema_rowid = self.next_schema_rowid;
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
            raw_sql,
        } = parse_statement(SQLITE_STAT1_SQL)?
        else {
            return Err(SchemaError::InvalidCatalogRow(
                "invalid internal sqlite_stat1 DDL".to_owned(),
            ));
        };
        let created = self.create_table_inner(tx, name, columns, raw_sql)?;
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
