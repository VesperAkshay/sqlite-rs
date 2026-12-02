//! Logical execution plans derived from parsed SQL statements.

use std::collections::HashMap;
use std::sync::Arc;

use sqlite_storage::PageId;
use sqlite_types::{Affinity, IndexColumnSpec};

use crate::planner::PlanError;
use crate::schema::{BoundColumn, Catalog, ColumnSchema, IndexSchema, TableSchema};
use crate::sql::{
    AlterTableAction, ColumnDef, Expr, IndexColumnDef, JoinType, OrderByItem, PragmaArg,
    SelectItem, SelectStatement, Statement,
};

/// Logical plan for a single SQL statement.
#[derive(Debug, Clone, PartialEq)]
pub enum LogicalPlan {
    /// Create a new table and register it in `sqlite_schema`.
    CreateTable {
        /// Target table name.
        name: String,
        /// Declared column definitions.
        columns: Vec<ColumnDef>,
        /// Original `CREATE TABLE` SQL text.
        raw_sql: String,
    },
    /// Create a new index over an existing table and register it in `sqlite_schema`.
    CreateIndex {
        /// Index name.
        name: String,
        /// Indexed table name.
        table: String,
        /// Whether `UNIQUE` enforcement is enabled.
        unique: bool,
        /// Indexed column definitions.
        columns: Vec<IndexColumnDef>,
        /// Original `CREATE [UNIQUE] INDEX` SQL text.
        raw_sql: String,
    },
    /// Drop an existing table and all dependent indexes, reclaiming all pages onto the freelist.
    DropTable {
        /// Target table name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
    },
    /// Drop an existing explicit index, reclaiming all its pages onto the freelist.
    DropIndex {
        /// Target index name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
    },
    /// Alter an existing table (`RENAME TO`, `RENAME COLUMN`, `ADD COLUMN`).
    AlterTable {
        /// Target table name.
        table: String,
        /// Alteration action.
        action: AlterTableAction,
    },
    /// Insert one or more rows into an existing table.
    Insert(InsertPlan),
    /// Update matching rows in an existing table.
    Update(UpdatePlan),
    /// Delete matching rows from an existing table.
    Delete(DeletePlan),
    /// Scan, filter, sort, project, and slice rows from one or more tables.
    Select(Box<SelectPlan>),
    /// Evaluate a tableless `SELECT <expr>, ...` query over a single constant row.
    ConstantSelect(ConstantSelectPlan),
    /// Start an explicit write transaction.
    Begin,
    /// Commit the active write transaction.
    Commit,
    /// Roll back the active write transaction.
    Rollback,
    /// Inspect physical query plan (`EXPLAIN QUERY PLAN`).
    ExplainQueryPlan(Box<LogicalPlan>),
    /// Collect and persist table and index statistics (`ANALYZE [target]`).
    Analyze {
        /// Optional table or index name (`None` = all user tables and indexes).
        target: Option<String>,
    },
    /// Inspect or update SQLite database metadata/settings (`PRAGMA ...`).
    Pragma {
        /// Optional schema qualifier (`main`, etc.).
        schema: Option<String>,
        /// PRAGMA directive name.
        name: String,
        /// Optional argument passed with `= ...` or `(...)`.
        arg: Option<PragmaArg>,
    },
    /// Rebuild and compact the database file (`VACUUM [schema]`).
    Vacuum {
        /// Optional schema qualifier (`main`).
        schema: Option<String>,
    },
}

/// Pre-resolved secondary index schema and cached [`IndexColumnSpec`] ordering metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedIndexTarget {
    /// Index definition from [`Catalog`].
    pub schema: IndexSchema,
    /// Pre-computed B-tree key ordering specifications (`schema.specs()`).
    pub specs: Vec<IndexColumnSpec>,
}

/// Shared resolved metadata for repeated `INSERT INTO <table>` statements with a fixed column list.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedInsertTarget {
    /// Resolved schema of the destination table.
    pub schema: TableSchema,
    /// Pre-computed `INTEGER PRIMARY KEY` column ordinal, if present.
    pub rowid_alias_idx: Option<usize>,
    /// Ordered mapping from SQL `VALUES` tuple slots into `schema.columns`.
    pub column_mapping: Vec<usize>,
    /// Secondary indexes maintained on the destination table with pre-computed [`IndexColumnSpec`]s.
    pub indexes: Vec<CachedIndexTarget>,
}

impl ResolvedInsertTarget {
    /// Resolves and validates the destination table, column mapping, and index metadata
    /// against `catalog`.
    ///
    /// # Errors
    /// Returns [`PlanError`] if the table is read-only (`sqlite_schema`), missing, or
    /// `target_columns` contains unknown or duplicate column names.
    pub fn resolve(
        table: &str,
        target_columns: Option<&[String]>,
        catalog: &Catalog,
    ) -> Result<Self, PlanError> {
        if is_system_schema_name(table) {
            return Err(PlanError::ReadOnlyTable(table.to_owned()));
        }
        let schema = catalog
            .get_table(table)
            .cloned()
            .ok_or_else(|| PlanError::TableNotFound(table.to_owned()))?;
        let rowid_alias_idx = schema.rowid_alias_index();
        let column_mapping = resolve_insert_mapping(&schema, target_columns)?;
        let indexes = catalog
            .indexes_for_table(&schema.name)
            .into_iter()
            .map(|idx| {
                let specs = idx.specs();
                CachedIndexTarget { schema: idx, specs }
            })
            .collect();

        Ok(Self {
            schema,
            rowid_alias_idx,
            column_mapping,
            indexes,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct InsertCacheKey {
    table_lower: String,
    columns_lower: Option<Vec<String>>,
}

impl InsertCacheKey {
    fn from_raw(table: &str, columns: Option<&[String]>) -> Self {
        Self {
            table_lower: table.to_ascii_lowercase(),
            columns_lower: columns
                .map(|cols| cols.iter().map(|c| c.to_ascii_lowercase()).collect()),
        }
    }

    fn matches(&self, table: &str, columns: Option<&[String]>) -> bool {
        if !self.table_lower.eq_ignore_ascii_case(table) {
            return false;
        }
        match (&self.columns_lower, columns) {
            (None, None) => true,
            (Some(a), Some(b)) => {
                a.len() == b.len()
                    && a.iter()
                        .zip(b.iter())
                        .all(|(x, y)| x.eq_ignore_ascii_case(y))
            }
            _ => false,
        }
    }
}

/// Transaction-scoped cache of [`ResolvedInsertTarget`] entries invalidated automatically when
/// `catalog.version()` advances due to DDL (`CREATE TABLE` / `CREATE INDEX`).
#[derive(Debug, Default)]
pub struct InsertPlanCache {
    catalog_version: u64,
    mru: Option<(InsertCacheKey, Arc<ResolvedInsertTarget>)>,
    entries: HashMap<InsertCacheKey, Arc<ResolvedInsertTarget>>,
}

impl InsertPlanCache {
    /// Creates an empty [`InsertPlanCache`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Clears all cached `INSERT` metadata.
    pub fn clear(&mut self) {
        self.mru = None;
        self.entries.clear();
    }

    /// Resolves `table` and `target_columns` against `catalog`, reusing a shared
    /// [`Arc<ResolvedInsertTarget>`] whenever `catalog.version()` matches.
    ///
    /// # Errors
    /// Returns [`PlanError`] if table or column validation fails.
    pub fn get_or_resolve(
        &mut self,
        table: &str,
        target_columns: Option<&[String]>,
        catalog: &Catalog,
    ) -> Result<Arc<ResolvedInsertTarget>, PlanError> {
        let current_version = catalog.version();
        if self.catalog_version != current_version {
            self.clear();
            self.catalog_version = current_version;
        }

        if let Some((ref key, ref target)) = self.mru
            && key.matches(table, target_columns)
        {
            return Ok(Arc::clone(target));
        }

        let key = InsertCacheKey::from_raw(table, target_columns);
        if let Some(existing) = self.entries.get(&key) {
            let cloned = Arc::clone(existing);
            self.mru = Some((key, Arc::clone(&cloned)));
            return Ok(cloned);
        }

        let resolved = Arc::new(ResolvedInsertTarget::resolve(
            table,
            target_columns,
            catalog,
        )?);
        self.entries.insert(key.clone(), Arc::clone(&resolved));
        self.mru = Some((key, Arc::clone(&resolved)));
        Ok(resolved)
    }

    /// Builds a validated [`InsertPlan`] using the cached [`ResolvedInsertTarget`].
    ///
    /// # Errors
    /// Returns [`PlanError`] if target resolution or row expression validation fails.
    pub fn build_insert_plan(
        &mut self,
        table: &str,
        target_columns: Option<&[String]>,
        values: Vec<Vec<Expr>>,
        catalog: &Catalog,
    ) -> Result<InsertPlan, PlanError> {
        let target = self.get_or_resolve(table, target_columns, catalog)?;
        let rows = build_insert_rows(&target, values)?;
        Ok(InsertPlan { target, rows })
    }
}

/// Validates constant `VALUES` row expressions against `target` without allocating mapped row slots.
///
/// # Errors
/// Returns [`PlanError`] if column counts mismatch or any `VALUES` expression references a column
/// or disallowed aggregate function.
pub fn validate_insert_values(
    target: &ResolvedInsertTarget,
    rows: &[Vec<Expr>],
) -> Result<(), PlanError> {
    let expected = target.column_mapping.len();
    for row_exprs in rows {
        if row_exprs.len() != expected {
            return Err(PlanError::ColumnCountMismatch {
                expected,
                actual: row_exprs.len(),
            });
        }
        for expr in row_exprs {
            ensure_no_column_refs(expr)?;
        }
    }
    Ok(())
}

/// Validated logical plan for an `INSERT INTO` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct InsertPlan {
    /// Shared resolved destination table, column mapping, and index metadata.
    pub target: Arc<ResolvedInsertTarget>,
    /// One entry per inserted row, ordered to match `target.schema.columns` (`None` = omitted / `NULL`).
    pub rows: Vec<Vec<Option<Expr>>>,
}

/// Validated logical plan for an `UPDATE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdatePlan {
    /// Resolved schema of the target table.
    pub schema: TableSchema,
    /// Secondary indexes maintained on the target table.
    pub indexes: Vec<IndexSchema>,
    /// Ordered `(column_index, assigned_expr)` pairs.
    pub assignments: Vec<(usize, Expr)>,
    /// Optional `WHERE` predicate expression.
    pub filter: Option<Expr>,
}

/// Validated logical plan for a `DELETE FROM` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct DeletePlan {
    /// Resolved schema of the target table.
    pub schema: TableSchema,
    /// Secondary indexes maintained on the target table.
    pub indexes: Vec<IndexSchema>,
    /// Optional `WHERE` predicate expression.
    pub filter: Option<Expr>,
}

/// Output column specification in a [`SelectPlan`].
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectedColumn {
    /// Output header name shown in `QueryResult.columns`.
    pub name: String,
    /// Expression evaluated against each scanned row.
    pub expr: Expr,
}

/// Resolved table instance in a `FROM` or `JOIN` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct TableBinding {
    /// Underlying table schema.
    pub schema: TableSchema,
    /// Available secondary indexes on the table.
    pub indexes: Vec<IndexSchema>,
    /// Active qualifier (alias if given, else base table name).
    pub qualifier: String,
}

/// Resolved join clause inside a [`SelectPlan`].
#[derive(Debug, Clone, PartialEq)]
pub struct LogicalJoin {
    /// Join flavor (`Inner` or `Left`).
    pub join_type: JoinType,
    /// Joined inner/right table binding.
    pub table: TableBinding,
    /// Optional `ON` join predicate.
    pub on: Option<Expr>,
}

/// Validated logical plan for a `SELECT` query.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectPlan {
    /// Primary `FROM` table schema.
    pub schema: TableSchema,
    /// Available secondary indexes on the primary `FROM` table.
    pub indexes: Vec<IndexSchema>,
    /// Effective qualifier for the primary `FROM` table.
    pub from_qualifier: String,
    /// Joined tables in original SQL `FROM` order.
    pub joins: Vec<LogicalJoin>,
    /// Ordered bound columns across all `FROM` and `JOIN` tables.
    pub output_columns: Vec<BoundColumn>,
    /// Whether `SELECT DISTINCT` duplicate elimination is active.
    pub distinct: bool,
    /// Ordered output projections.
    pub projections: Vec<ProjectedColumn>,
    /// Optional `WHERE` predicate expression.
    pub filter: Option<Expr>,
    /// Optional `GROUP BY` grouping expressions.
    pub group_by: Vec<Expr>,
    /// Optional `HAVING` post-aggregation predicate.
    pub having: Option<Expr>,
    /// Unique aggregate function calls referenced by projections, `HAVING`, or `ORDER BY`.
    pub aggregates: Vec<Expr>,
    /// Optional `ORDER BY` sort keys.
    pub order_by: Vec<OrderByItem>,
    /// Optional `LIMIT` row count expression.
    pub limit: Option<Expr>,
    /// Optional `OFFSET` row skip expression.
    pub offset: Option<Expr>,
}

/// Validated logical plan for a tableless `SELECT <expr>, ...` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct ConstantSelectPlan {
    /// Whether `SELECT DISTINCT` is active.
    pub distinct: bool,
    /// Ordered output projections.
    pub projections: Vec<ProjectedColumn>,
    /// Optional `WHERE` predicate expression.
    pub filter: Option<Expr>,
    /// Optional `ORDER BY` sort keys.
    pub order_by: Vec<OrderByItem>,
    /// Optional `LIMIT` row count expression.
    pub limit: Option<Expr>,
    /// Optional `OFFSET` row skip expression.
    pub offset: Option<Expr>,
}

/// Converts parsed AST statements into validated [`LogicalPlan`] nodes.
pub struct PlanBuilder;

impl PlanBuilder {
    /// Plans a single parsed [`Statement`] against the current [`Catalog`].
    ///
    /// # Errors
    /// Returns [`PlanError`] if a referenced table or column does not exist or an `INSERT`
    /// target list does not match the destination table schema.
    pub fn build(statement: Statement, catalog: &Catalog) -> Result<LogicalPlan, PlanError> {
        match statement {
            Statement::CreateTable {
                name,
                columns,
                raw_sql,
            } => Ok(LogicalPlan::CreateTable {
                name,
                columns,
                raw_sql,
            }),
            Statement::CreateIndex {
                name,
                table,
                unique,
                columns,
                raw_sql,
            } => Ok(LogicalPlan::CreateIndex {
                name,
                table,
                unique,
                columns,
                raw_sql,
            }),
            Statement::DropTable { name, if_exists } => {
                Ok(LogicalPlan::DropTable { name, if_exists })
            }
            Statement::DropIndex { name, if_exists } => {
                Ok(LogicalPlan::DropIndex { name, if_exists })
            }
            Statement::AlterTable { table, action } => {
                Ok(LogicalPlan::AlterTable { table, action })
            }
            Statement::Pragma { schema, name, arg } => {
                Ok(LogicalPlan::Pragma { schema, name, arg })
            }
            Statement::Vacuum { schema } => Ok(LogicalPlan::Vacuum { schema }),
            Statement::Insert {
                table,
                columns,
                values,
            } => Self::plan_insert(&table, columns.as_deref(), values, catalog)
                .map(LogicalPlan::Insert),
            Statement::Update {
                table,
                assignments,
                filter,
            } => Self::plan_update(&table, assignments, filter, catalog).map(LogicalPlan::Update),
            Statement::Delete { table, filter } => {
                Self::plan_delete(&table, filter, catalog).map(LogicalPlan::Delete)
            }
            Statement::Select(sel) => Self::plan_select(*sel, catalog),
            Statement::Begin => Ok(LogicalPlan::Begin),
            Statement::Commit => Ok(LogicalPlan::Commit),
            Statement::Rollback => Ok(LogicalPlan::Rollback),
            Statement::ExplainQueryPlan(inner) => Ok(LogicalPlan::ExplainQueryPlan(Box::new(
                Self::build(*inner, catalog)?,
            ))),
            Statement::Analyze { target } => Ok(LogicalPlan::Analyze { target }),
        }
    }

    fn plan_insert(
        table: &str,
        target_columns: Option<&[String]>,
        values: Vec<Vec<Expr>>,
        catalog: &Catalog,
    ) -> Result<InsertPlan, PlanError> {
        let target = Arc::new(ResolvedInsertTarget::resolve(
            table,
            target_columns,
            catalog,
        )?);
        let rows = build_insert_rows(&target, values)?;
        Ok(InsertPlan { target, rows })
    }

    fn plan_update(
        table: &str,
        assignments: Vec<(String, Expr)>,
        filter: Option<Expr>,
        catalog: &Catalog,
    ) -> Result<UpdatePlan, PlanError> {
        if is_system_schema_name(table) {
            return Err(PlanError::ReadOnlyTable(table.to_owned()));
        }
        let schema = catalog
            .get_table(table)
            .cloned()
            .ok_or_else(|| PlanError::TableNotFound(table.to_owned()))?;

        let mut resolved_assignments = Vec::with_capacity(assignments.len());
        let mut seen_cols = Vec::with_capacity(assignments.len());
        for (col_name, value_expr) in assignments {
            let idx = schema
                .column_index(&col_name)
                .ok_or_else(|| PlanError::UnknownColumn {
                    table: schema.name.clone(),
                    column: col_name.clone(),
                })?;
            if seen_cols.contains(&idx) {
                return Err(PlanError::DuplicateColumn {
                    table: schema.name.clone(),
                    column: col_name,
                });
            }
            seen_cols.push(idx);
            validate_expr_columns(&value_expr, &schema, &[])?;
            resolved_assignments.push((idx, value_expr));
        }

        if let Some(ref predicate) = filter {
            validate_expr_columns(predicate, &schema, &[])?;
        }

        Ok(UpdatePlan {
            indexes: catalog.indexes_for_table(&schema.name),
            schema,
            assignments: resolved_assignments,
            filter,
        })
    }

    fn plan_delete(
        table: &str,
        filter: Option<Expr>,
        catalog: &Catalog,
    ) -> Result<DeletePlan, PlanError> {
        if is_system_schema_name(table) {
            return Err(PlanError::ReadOnlyTable(table.to_owned()));
        }
        let schema = catalog
            .get_table(table)
            .cloned()
            .ok_or_else(|| PlanError::TableNotFound(table.to_owned()))?;

        if let Some(ref predicate) = filter {
            validate_expr_columns(predicate, &schema, &[])?;
        }

        Ok(DeletePlan {
            indexes: catalog.indexes_for_table(&schema.name),
            schema,
            filter,
        })
    }

    fn plan_select(stmt: SelectStatement, catalog: &Catalog) -> Result<LogicalPlan, PlanError> {
        let Some(from_ref) = stmt.from else {
            return Self::plan_constant_select(
                stmt.distinct,
                stmt.columns,
                stmt.filter,
                !stmt.group_by.is_empty(),
                stmt.having.is_some(),
                stmt.order_by,
                stmt.limit,
                stmt.offset,
            );
        };
        let from_schema = resolve_readable_table(&from_ref.name, catalog)?;
        let from_qualifier = from_ref.alias.unwrap_or_else(|| from_schema.name.clone());
        let from_indexes = catalog.indexes_for_table(&from_schema.name);

        let mut seen_qualifiers = vec![from_qualifier.clone()];
        let mut output_columns = BoundColumn::from_table(&from_qualifier, &from_schema);
        let mut joins = Vec::with_capacity(stmt.joins.len());
        let mut dummy_aggs = Vec::new();

        for join in stmt.joins {
            let join_schema = resolve_readable_table(&join.table.name, catalog)?;
            let qualifier = join.table.alias.unwrap_or_else(|| join_schema.name.clone());
            if seen_qualifiers
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&qualifier))
            {
                return Err(PlanError::DuplicateTableAlias(qualifier));
            }
            seen_qualifiers.push(qualifier.clone());
            output_columns.extend(BoundColumn::from_table(&qualifier, &join_schema));

            if let Some(ref on_expr) = join.on {
                validate_select_expr(on_expr, &output_columns, &[], false, &mut dummy_aggs)?;
            }

            joins.push(LogicalJoin {
                join_type: join.join_type,
                table: TableBinding {
                    indexes: catalog.indexes_for_table(&join_schema.name),
                    schema: join_schema,
                    qualifier,
                },
                on: join.on,
            });
        }

        let mut aggregates = Vec::new();
        let projections = expand_select_items(
            stmt.columns,
            &seen_qualifiers,
            &output_columns,
            &mut aggregates,
        )?;

        if let Some(ref predicate) = stmt.filter {
            validate_select_expr(predicate, &output_columns, &[], false, &mut dummy_aggs)?;
        }
        let mut group_by = stmt.group_by;
        for gb in &mut group_by {
            resolve_and_validate_group_by_expr(gb, &output_columns, &projections, &mut dummy_aggs)?;
        }

        let aliases: Vec<&str> = projections.iter().map(|p| p.name.as_str()).collect();
        if let Some(ref having_expr) = stmt.having {
            validate_select_expr(
                having_expr,
                &output_columns,
                &aliases,
                true,
                &mut aggregates,
            )?;
            if group_by.is_empty() && aggregates.is_empty() {
                return Err(PlanError::AggregateNotAllowed(
                    "HAVING clause on a non-aggregate query".to_owned(),
                ));
            }
        }
        for item in &stmt.order_by {
            validate_select_expr(&item.expr, &output_columns, &aliases, true, &mut aggregates)?;
        }
        if let Some(ref lim) = stmt.limit {
            ensure_no_column_refs(lim)?;
        }
        if let Some(ref off) = stmt.offset {
            ensure_no_column_refs(off)?;
        }

        Ok(LogicalPlan::Select(Box::new(SelectPlan {
            schema: from_schema,
            indexes: from_indexes,
            from_qualifier,
            joins,
            output_columns,
            distinct: stmt.distinct,
            projections,
            filter: stmt.filter,
            group_by,
            having: stmt.having,
            aggregates,
            order_by: stmt.order_by,
            limit: stmt.limit,
            offset: stmt.offset,
        })))
    }

    #[allow(clippy::too_many_arguments)]
    fn plan_constant_select(
        distinct: bool,
        columns: Vec<SelectItem>,
        filter: Option<Expr>,
        has_group_by: bool,
        has_having: bool,
        order_by: Vec<OrderByItem>,
        limit: Option<Expr>,
        offset: Option<Expr>,
    ) -> Result<LogicalPlan, PlanError> {
        let mut dummy_aggs = Vec::new();
        let mut projections = Vec::with_capacity(columns.len());
        for item in columns {
            match item {
                SelectItem::Wildcard { .. } => {
                    return Err(PlanError::TableNotFound("no tables specified".to_owned()));
                }
                SelectItem::Expr { expr, alias } => {
                    validate_select_expr(&expr, &[], &[], false, &mut dummy_aggs)?;
                    let name = alias.unwrap_or_else(|| infer_projection_name(&expr));
                    projections.push(ProjectedColumn { name, expr });
                }
            }
        }
        if let Some(ref pred) = filter {
            validate_select_expr(pred, &[], &[], false, &mut dummy_aggs)?;
        }
        if has_group_by || has_having {
            return Err(PlanError::AggregateNotAllowed(
                "GROUP BY/HAVING requires a FROM table".to_owned(),
            ));
        }
        let aliases: Vec<&str> = projections.iter().map(|p| p.name.as_str()).collect();
        for item in &order_by {
            validate_select_expr(&item.expr, &[], &aliases, false, &mut dummy_aggs)?;
        }
        if let Some(ref lim) = limit {
            ensure_no_column_refs(lim)?;
        }
        if let Some(ref off) = offset {
            ensure_no_column_refs(off)?;
        }
        Ok(LogicalPlan::ConstantSelect(ConstantSelectPlan {
            distinct,
            projections,
            filter,
            order_by,
            limit,
            offset,
        }))
    }
}

fn resolve_and_validate_group_by_expr(
    gb: &mut Expr,
    output_columns: &[BoundColumn],
    projections: &[ProjectedColumn],
    dummy_aggs: &mut Vec<Expr>,
) -> Result<(), PlanError> {
    if let Expr::Column { table: None, name } = gb {
        let in_tables = output_columns
            .iter()
            .any(|c| c.column.name.eq_ignore_ascii_case(name));
        if !in_tables
            && let Some(proj) = projections
                .iter()
                .find(|p| p.name.eq_ignore_ascii_case(name))
        {
            validate_select_expr(&proj.expr, output_columns, &[], false, dummy_aggs)?;
            *gb = proj.expr.clone();
            return Ok(());
        }
    }
    validate_select_expr(gb, output_columns, &[], false, dummy_aggs)
}

fn expand_select_items(
    items: Vec<SelectItem>,
    seen_qualifiers: &[String],
    output_columns: &[BoundColumn],
    aggregates: &mut Vec<Expr>,
) -> Result<Vec<ProjectedColumn>, PlanError> {
    let mut projections = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard { table } => {
                if let Some(ref qual) = table
                    && !seen_qualifiers.iter().any(|q| q.eq_ignore_ascii_case(qual))
                {
                    return Err(PlanError::UnknownTableQualifier {
                        qualifier: qual.clone(),
                        expected: seen_qualifiers.join(", "),
                    });
                }
                for col in output_columns {
                    if let Some(ref qual) = table
                        && !col.qualifier.eq_ignore_ascii_case(qual)
                    {
                        continue;
                    }
                    projections.push(ProjectedColumn {
                        name: col.column.name.clone(),
                        expr: Expr::Column {
                            table: Some(col.qualifier.clone()),
                            name: col.column.name.clone(),
                        },
                    });
                }
            }
            SelectItem::Expr { expr, alias } => {
                validate_select_expr(&expr, output_columns, &[], true, aggregates)?;
                let name = alias.unwrap_or_else(|| infer_projection_name(&expr));
                projections.push(ProjectedColumn { name, expr });
            }
        }
    }
    Ok(projections)
}

fn resolve_readable_table(name: &str, catalog: &Catalog) -> Result<TableSchema, PlanError> {
    if let Some(table) = catalog.get_table(name) {
        return Ok(table.clone());
    }
    if is_system_schema_name(name) {
        return Ok(sqlite_schema_virtual_table());
    }
    Err(PlanError::TableNotFound(name.to_owned()))
}

fn is_system_schema_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("sqlite_schema") || name.eq_ignore_ascii_case("sqlite_master")
}

fn sqlite_schema_virtual_table() -> TableSchema {
    let col = |name: &str, data_type: &str, affinity: Affinity| ColumnSchema {
        name: name.to_owned(),
        data_type: data_type.to_owned(),
        affinity,
        primary_key: false,
        pk_ordinal: 0,
        not_null: false,
        unique: false,
        is_rowid_alias: false,
        default_value: crate::Value::Null,
        default_sql: None,
        collation: sqlite_types::Collation::Binary,
    };
    TableSchema {
        name: "sqlite_schema".to_owned(),
        root_page: PageId::new(1).expect("page 1 is non-zero"),
        columns: vec![
            col("type", "TEXT", Affinity::Text),
            col("name", "TEXT", Affinity::Text),
            col("tbl_name", "TEXT", Affinity::Text),
            col("rootpage", "INTEGER", Affinity::Integer),
            col("sql", "TEXT", Affinity::Text),
        ],
        raw_sql: "CREATE TABLE sqlite_schema(type text,name text,tbl_name text,rootpage integer,sql text)"
            .to_owned(),
    }
}

fn build_insert_rows(
    target: &ResolvedInsertTarget,
    values: Vec<Vec<Expr>>,
) -> Result<Vec<Vec<Option<Expr>>>, PlanError> {
    let expected = target.column_mapping.len();
    let mut planned_rows = Vec::with_capacity(values.len());

    for row_exprs in values {
        if row_exprs.len() != expected {
            return Err(PlanError::ColumnCountMismatch {
                expected,
                actual: row_exprs.len(),
            });
        }
        let mut slot_exprs = vec![None; target.schema.columns.len()];
        for (&col_idx, expr) in target.column_mapping.iter().zip(row_exprs) {
            ensure_no_column_refs(&expr)?;
            slot_exprs[col_idx] = Some(expr);
        }
        planned_rows.push(slot_exprs);
    }

    Ok(planned_rows)
}

fn resolve_insert_mapping(
    schema: &TableSchema,
    target_columns: Option<&[String]>,
) -> Result<Vec<usize>, PlanError> {
    match target_columns {
        None => Ok((0..schema.columns.len()).collect()),
        Some(cols) => {
            let mut indices = Vec::with_capacity(cols.len());
            for name in cols {
                let idx = schema
                    .column_index(name)
                    .ok_or_else(|| PlanError::UnknownColumn {
                        table: schema.name.clone(),
                        column: name.clone(),
                    })?;
                if indices.contains(&idx) {
                    return Err(PlanError::DuplicateColumn {
                        table: schema.name.clone(),
                        column: name.clone(),
                    });
                }
                indices.push(idx);
            }
            Ok(indices)
        }
    }
}

fn ensure_no_column_refs(expr: &Expr) -> Result<(), PlanError> {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } => Ok(()),
        Expr::Column { table, name } => {
            let full = match table {
                Some(t) => format!("{t}.{name}"),
                None => name.clone(),
            };
            Err(PlanError::ColumnNotAllowedInValues(full))
        }
        Expr::Function { name, args, .. } => {
            for arg in args {
                ensure_no_column_refs(arg)?;
            }
            if matches!(
                name.to_ascii_uppercase().as_str(),
                "COUNT" | "SUM" | "AVG" | "MIN" | "MAX"
            ) {
                return Err(PlanError::AggregateNotAllowed(format!(
                    "aggregate function {name} is not allowed here"
                )));
            }
            Ok(())
        }
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } => ensure_no_column_refs(expr),
        Expr::Binary { left, right, .. } => {
            ensure_no_column_refs(left)?;
            ensure_no_column_refs(right)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            ensure_no_column_refs(expr)?;
            ensure_no_column_refs(low)?;
            ensure_no_column_refs(high)
        }
        Expr::InList { expr, list, .. } => {
            ensure_no_column_refs(expr)?;
            for item in list {
                ensure_no_column_refs(item)?;
            }
            Ok(())
        }
    }
}

fn validate_expr_columns(
    expr: &Expr,
    schema: &TableSchema,
    projection_aliases: &[&str],
) -> Result<(), PlanError> {
    let cols = BoundColumn::from_table(&schema.name, schema);
    let mut aggs = Vec::new();
    validate_select_expr(expr, &cols, projection_aliases, false, &mut aggs)
}

fn validate_select_expr(
    expr: &Expr,
    columns: &[BoundColumn],
    projection_aliases: &[&str],
    allow_aggregates: bool,
    aggregates: &mut Vec<Expr>,
) -> Result<(), PlanError> {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } => Ok(()),
        Expr::Column { table, name } => {
            validate_column_ref(table.as_deref(), name, columns, projection_aliases)
        }
        Expr::Function {
            name,
            args,
            wildcard,
            ..
        } => validate_function_expr(
            expr,
            name,
            args,
            *wildcard,
            columns,
            allow_aggregates,
            aggregates,
        ),
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } => validate_select_expr(
            expr,
            columns,
            projection_aliases,
            allow_aggregates,
            aggregates,
        ),
        Expr::Binary { left, right, .. } => {
            validate_select_expr(
                left,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
            )?;
            validate_select_expr(
                right,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
            )
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            validate_select_expr(
                expr,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
            )?;
            validate_select_expr(
                low,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
            )?;
            validate_select_expr(
                high,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
            )
        }
        Expr::InList { expr, list, .. } => {
            validate_select_expr(
                expr,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
            )?;
            for item in list {
                validate_select_expr(
                    item,
                    columns,
                    projection_aliases,
                    allow_aggregates,
                    aggregates,
                )?;
            }
            Ok(())
        }
    }
}

fn validate_column_ref(
    table: Option<&str>,
    name: &str,
    columns: &[BoundColumn],
    projection_aliases: &[&str],
) -> Result<(), PlanError> {
    if let Some(qualifier) = table {
        let qual_exists = columns
            .iter()
            .any(|c| c.qualifier.eq_ignore_ascii_case(qualifier));
        if !qual_exists {
            let expected: Vec<&str> = columns.iter().map(|c| c.qualifier.as_str()).collect();
            return Err(PlanError::UnknownTableQualifier {
                qualifier: qualifier.to_owned(),
                expected: expected.join(", "),
            });
        }
        let has_col = columns.iter().any(|c| {
            c.qualifier.eq_ignore_ascii_case(qualifier) && c.column.name.eq_ignore_ascii_case(name)
        });
        if has_col {
            Ok(())
        } else {
            Err(PlanError::UnknownColumn {
                table: qualifier.to_owned(),
                column: name.to_owned(),
            })
        }
    } else {
        let in_aliases = projection_aliases
            .iter()
            .any(|alias| alias.eq_ignore_ascii_case(name));
        let matches_count = columns
            .iter()
            .filter(|c| c.column.name.eq_ignore_ascii_case(name))
            .count();
        if matches_count > 1 && !in_aliases {
            return Err(PlanError::AmbiguousColumn(name.to_owned()));
        }
        if matches_count == 1 || in_aliases {
            Ok(())
        } else {
            let table_hint = columns
                .first()
                .map_or_else(String::new, |c| c.qualifier.clone());
            Err(PlanError::UnknownColumn {
                table: table_hint,
                column: name.to_owned(),
            })
        }
    }
}

fn validate_function_expr(
    full_expr: &Expr,
    name: &str,
    args: &[Expr],
    wildcard: bool,
    columns: &[BoundColumn],
    allow_aggregates: bool,
    aggregates: &mut Vec<Expr>,
) -> Result<(), PlanError> {
    let upper = name.to_ascii_uppercase();
    if !matches!(upper.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX") {
        return Err(PlanError::UnsupportedFunction(name.to_owned()));
    }
    if !allow_aggregates {
        return Err(PlanError::AggregateNotAllowed(format!(
            "{upper} is not allowed in this clause or nested inside an aggregate"
        )));
    }
    if wildcard {
        if upper != "COUNT" {
            return Err(PlanError::InvalidFunctionArgs {
                name: name.to_owned(),
                message: "'*' is only valid with COUNT(*)".to_owned(),
            });
        }
    } else if args.len() != 1 {
        return Err(PlanError::InvalidFunctionArgs {
            name: name.to_owned(),
            message: format!("expected 1 argument, found {}", args.len()),
        });
    }
    for arg in args {
        validate_select_expr(arg, columns, &[], false, aggregates)?;
    }
    if !aggregates.contains(full_expr) {
        aggregates.push(full_expr.clone());
    }
    Ok(())
}

fn infer_projection_name(expr: &Expr) -> String {
    match expr {
        Expr::Column { name, .. } => name.clone(),
        Expr::Function { name, wildcard, .. } => {
            if *wildcard {
                format!("{name}(*)")
            } else {
                name.clone()
            }
        }
        Expr::Parameter { name, index } => {
            name.clone().unwrap_or_else(|| format!("?{}", index + 1))
        }
        Expr::Literal(_)
        | Expr::Unary { .. }
        | Expr::Collate { .. }
        | Expr::Binary { .. }
        | Expr::Between { .. }
        | Expr::InList { .. } => "expr".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transaction::TransactionManager;
    use sqlite_journal::MemoryJournalStore;
    use sqlite_storage::{MemoryPageStore, PageSize};

    #[test]
    fn insert_plan_cache_reuses_case_folded_targets_and_invalidates_on_ddl() {
        let store = MemoryPageStore::new_empty(PageSize::new(4096).unwrap()).unwrap();
        let journal = MemoryJournalStore::new();
        let mut tm = TransactionManager::open(store, journal, 16).unwrap();
        let mut catalog = Catalog::load(&mut tm).unwrap();

        {
            let mut tx = tm.begin().unwrap();
            let crate::sql::Statement::CreateTable {
                name,
                columns,
                raw_sql,
            } = crate::sql::parse_statement(
                "CREATE TABLE Items (id INTEGER PRIMARY KEY, code TEXT NOT NULL);",
            )
            .unwrap()
            else {
                unreachable!();
            };
            catalog
                .create_table(&mut tx, name, columns, raw_sql)
                .unwrap();
            tx.commit().unwrap();
        }

        let mut cache = InsertPlanCache::new();
        let t1 = cache.get_or_resolve("Items", None, &catalog).unwrap();
        let t2 = cache.get_or_resolve("items", None, &catalog).unwrap();
        assert!(
            Arc::ptr_eq(&t1, &t2),
            "case-variant table names must share ResolvedInsertTarget Arc"
        );

        let cols_upper = vec!["CODE".to_owned(), "ID".to_owned()];
        let cols_lower = vec!["code".to_owned(), "id".to_owned()];
        let c1 = cache
            .get_or_resolve("ITEMS", Some(&cols_upper), &catalog)
            .unwrap();
        let c2 = cache
            .get_or_resolve("items", Some(&cols_lower), &catalog)
            .unwrap();
        assert!(
            Arc::ptr_eq(&c1, &c2),
            "case-variant column lists must share ResolvedInsertTarget Arc"
        );
        assert_eq!(c1.indexes.len(), 0);

        // Creating an index bumps catalog.version() and invalidates cached targets.
        {
            let mut tx = tm.begin().unwrap();
            let crate::sql::Statement::CreateIndex {
                name,
                table,
                unique,
                columns,
                raw_sql,
            } = crate::sql::parse_statement("CREATE UNIQUE INDEX idx_code ON items(code);")
                .unwrap()
            else {
                unreachable!();
            };
            catalog
                .create_index(&mut tx, name, &table, unique, columns, raw_sql)
                .unwrap();
            tx.commit().unwrap();
        }

        let t3 = cache.get_or_resolve("items", None, &catalog).unwrap();
        assert!(!Arc::ptr_eq(&t1, &t3), "DDL must invalidate old Arc");
        assert_eq!(t3.indexes.len(), 1);
        assert!(t3.indexes[0].schema.unique);
    }
}
