//! Logical execution plans derived from parsed SQL statements.

use std::collections::HashMap;
use std::sync::Arc;

use sqlite_storage::PageId;
use sqlite_types::{Affinity, Collation, IndexColumnSpec};

use crate::planner::PlanError;
use crate::schema::table::parse_collation_name;
use crate::schema::{BoundColumn, Catalog, ColumnSchema, IndexSchema, TableSchema};
use crate::sql::{
    AlterTableAction, BinaryOp, ColumnDef, CompoundOp, ConflictAction, Expr, IndexColumnDef,
    InsertSource, JoinType, Literal, NamedWindowDef, OrderByItem, PragmaArg, QueryBody, QueryExpr,
    SelectItem, SelectStatement, Statement, TableConstraint, TableRef, UnaryOp, UpsertAction,
    UpsertClause, WindowCall, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowRef,
    WindowSpec, WithClause, try_visit_expr, visit_expr,
};

/// Logical plan for a single SQL statement.
#[derive(Debug, Clone, PartialEq)]
pub enum LogicalPlan {
    /// Create a new table and register it in `sqlite_schema`.
    CreateTableAs {
        /// Table name.
        name: String,
        /// Stored schema SQL.
        ddl: String,
        /// Source query.
        query: Option<Box<LogicalPlan>>,
    },
    /// Create a table with explicit column definitions.
    CreateTable {
        /// Whether `IF NOT EXISTS` was specified.
        if_not_exists: bool,
        /// Target table name.
        name: String,
        /// Declared column definitions.
        columns: Vec<ColumnDef>,
        /// Table-level constraints in declaration order.
        constraints: Vec<TableConstraint>,
        /// Whether `STRICT` table mode is enabled.
        strict: bool,
        /// Whether `WITHOUT ROWID` clustered primary-key mode is enabled.
        without_rowid: bool,
        /// Original `CREATE TABLE` SQL text.
        raw_sql: String,
    },
    /// Create a new index over an existing table and register it in `sqlite_schema`.
    CreateIndex {
        /// Whether `IF NOT EXISTS` was specified.
        if_not_exists: bool,
        /// Index name.
        name: String,
        /// Indexed table name.
        table: String,
        /// Whether `UNIQUE` enforcement is enabled.
        unique: bool,
        /// Indexed column definitions.
        columns: Vec<IndexColumnDef>,
        /// Optional partial-index `WHERE` predicate.
        where_clause: Option<Expr>,
        /// Original `CREATE [UNIQUE] INDEX` SQL text.
        raw_sql: String,
    },
    /// Rebuild one or all secondary indexes (`REINDEX [<target>]`).
    Reindex {
        /// Optional target table or index name.
        target: Option<String>,
    },
    /// Create a new view and register it in `sqlite_schema`.
    CreateView {
        /// Whether `IF NOT EXISTS` was specified.
        if_not_exists: bool,
        /// View name.
        name: String,
        /// Optional explicit column name list.
        columns: Option<Vec<String>>,
        /// Underlying `SELECT` / compound query AST.
        query: Box<QueryExpr>,
        /// Original `CREATE VIEW` SQL text.
        raw_sql: String,
    },
    /// Create a new trigger and register it in `sqlite_schema`.
    CreateTrigger(Box<crate::sql::TriggerDef>),
    /// Drop an existing trigger by name.
    DropTrigger {
        /// Trigger name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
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
    /// Drop an existing view from `sqlite_schema`.
    DropView {
        /// Target view name.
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
    /// Compound `SELECT` (`UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`).
    CompoundSelect(Box<CompoundSelectPlan>),
    /// `WITH [RECURSIVE] ... <query>`.
    WithQuery(Box<WithQueryPlan>),
    /// Start an explicit write transaction.
    Begin,
    /// Commit the active write transaction.
    Commit,
    /// Roll back the active write transaction.
    Rollback,
    /// Create a named savepoint (`SAVEPOINT <name>`).
    Savepoint(String),
    /// Release a named savepoint (`RELEASE [SAVEPOINT] <name>`).
    Release(String),
    /// Roll back to a named savepoint (`ROLLBACK TO [SAVEPOINT] <name>`).
    RollbackTo(String),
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
#[derive(Debug, Clone, PartialEq)]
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
        Ok(InsertPlan {
            conflict_action: ConflictAction::Abort,
            target,
            alias: None,
            source: PlannedInsertSource::Values(rows),
            on_conflict: Vec::new(),
            subqueries: Vec::new(),
            source_overlaps_target: false,
            returning: Vec::new(),
        })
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

/// Planned row source for an `INSERT` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum PlannedInsertSource {
    /// One entry per inserted row, ordered to match `target.schema.columns` (`None` = omitted / `NULL`).
    Values(Vec<Vec<Option<Expr>>>),
    /// Materialized `SELECT` source mapped into `target.column_mapping`.
    Select(Box<LogicalPlan>),
}

/// Resolved conflict target for an `ON CONFLICT` clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpsertConflictTarget {
    /// Matches `INTEGER PRIMARY KEY` rowid conflicts.
    RowidAlias,
    /// Matches `target.indexes[index_pos]` (`UNIQUE` index or `sqlite_autoindex_*`).
    Index(usize),
}

/// Resolved `ON CONFLICT` action.
#[derive(Debug, Clone, PartialEq)]
pub enum PlannedUpsertAction {
    /// `DO NOTHING`
    DoNothing,
    /// `DO UPDATE SET col_idx = expr, ... [WHERE <expr>]`
    DoUpdate {
        /// Target column index + assigned expression pairs.
        assignments: Vec<(usize, Expr)>,
        /// Optional `WHERE` predicate.
        where_clause: Option<Expr>,
    },
}

/// Validated `ON CONFLICT` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedUpsertClause {
    /// Target constraint (`None` = catch any `UNIQUE` / `PRIMARY KEY` conflict).
    pub target: Option<UpsertConflictTarget>,
    /// Conflict resolution action.
    pub action: PlannedUpsertAction,
}

/// Validated logical plan for an `INSERT INTO` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct InsertPlan {
    /// Conflict resolution policy (`ABORT` by default).
    pub conflict_action: ConflictAction,
    /// Shared resolved destination table, column mapping, and index metadata.
    pub target: Arc<ResolvedInsertTarget>,
    /// Target table alias (used in `DO UPDATE` expressions).
    pub alias: Option<String>,
    /// Row source (`VALUES` or `SELECT`).
    pub source: PlannedInsertSource,
    /// Validated `ON CONFLICT` clauses in order.
    pub on_conflict: Vec<PlannedUpsertClause>,
    /// Planned subqueries appearing in `VALUES` expressions.
    pub subqueries: Vec<LogicalSubquery>,
    /// True if a `SELECT` source reads from the target table (Halloween protection).
    pub source_overlaps_target: bool,
    /// Resolved `RETURNING` projection columns.
    pub returning: Vec<ProjectedColumn>,
}

/// Validated `FROM` source plan for an `UPDATE ... FROM` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateFromPlan {
    /// Target table qualifier (alias if provided, otherwise target table name).
    pub target_qualifier: String,
    /// Logical `SELECT` plan producing the `FROM` + `JOIN` rows.
    pub from_query: Box<LogicalPlan>,
    /// Bound columns for the `FROM` + `JOIN` output.
    pub from_columns: Vec<BoundColumn>,
}

/// Validated logical plan for an `UPDATE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdatePlan {
    /// Conflict resolution policy (`ABORT` by default).
    pub conflict_action: ConflictAction,
    /// Resolved schema of the target table.
    pub schema: TableSchema,
    /// Optional target table alias.
    pub alias: Option<String>,
    /// Secondary indexes maintained on the target table.
    pub indexes: Vec<IndexSchema>,
    /// Ordered `(column_index, assigned_expr)` pairs.
    pub assignments: Vec<(usize, Expr)>,
    /// Optional `FROM` source plan for `UPDATE ... FROM`.
    pub from: Option<UpdateFromPlan>,
    /// Optional `WHERE` predicate expression.
    pub filter: Option<Expr>,
    /// Planned subqueries appearing in `SET` or `WHERE` expressions.
    pub subqueries: Vec<LogicalSubquery>,
    /// Resolved `RETURNING` projection columns.
    pub returning: Vec<ProjectedColumn>,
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
    /// Planned subqueries appearing in `WHERE` expressions.
    pub subqueries: Vec<LogicalSubquery>,
    /// Resolved `RETURNING` projection columns.
    pub returning: Vec<ProjectedColumn>,
}

/// Source kind for a [`TableBinding`] or [`SelectPlan`].
#[derive(Debug, Clone, PartialEq)]
pub enum TableSource {
    /// Parameterized table function or VALUES relation.
    Rows(crate::execution::tvf::Source),
    /// Catalog base table (or `sqlite_schema`).
    BaseTable,
    /// Derived table `(SELECT ...)`.
    Subquery(Box<LogicalPlan>),
    /// Reference to a CTE in the enclosing `WITH` clause.
    Cte(String),
}

/// Planned expression-level subquery (`ScalarSubquery`, `InSubquery`, or `Exists`).
#[derive(Debug, Clone, PartialEq)]
pub struct LogicalSubquery {
    /// AST node used to match this subquery at execution time.
    pub ast: QueryExpr,
    /// Validated logical plan of the subquery.
    pub plan: LogicalPlan,
    /// Whether the subquery references any column from an enclosing outer scope.
    pub is_correlated: bool,
    /// Output column affinity of the subquery (for `IN` comparisons).
    pub output_affinity: Affinity,
    /// Output column collation of the subquery.
    pub output_collation: Collation,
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
    /// Underlying table schema (synthesized for derived tables and CTEs).
    pub schema: TableSchema,
    /// Available secondary indexes on the table.
    pub indexes: Vec<IndexSchema>,
    /// Active qualifier (alias if given, else base table name).
    pub qualifier: String,
    /// Underlying source kind (`BaseTable`, `Subquery`, or `Cte`).
    pub source: TableSource,
}

/// Resolved join clause inside a [`SelectPlan`].
#[derive(Debug, Clone, PartialEq)]
pub struct LogicalJoin {
    /// Keep this join in syntactic order.
    pub ordered: bool,
    /// Join flavor.
    pub join_type: JoinType,
    /// Joined inner/right table binding.
    pub table: TableBinding,
    /// Optional `ON` join predicate.
    pub on: Option<Expr>,
}

/// Validated logical plan for a `SELECT` query.
/// Resolved window call paired with its fully expanded [`WindowSpec`].
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedWindow {
    /// Original [`Expr::Window`] AST node used as the expression-binding key.
    pub expr: Expr,
    /// Fully resolved window specification (named/chained windows expanded).
    pub spec: WindowSpec,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SelectPlan {
    /// Primary `FROM` table schema (synthesized for derived tables and CTEs).
    pub schema: TableSchema,
    /// Available secondary indexes on the primary `FROM` table.
    pub indexes: Vec<IndexSchema>,
    /// Effective qualifier for the primary `FROM` table.
    pub from_qualifier: String,
    /// Primary `FROM` source kind.
    pub from_source: TableSource,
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
    /// Unique resolved window function calls referenced by projections or `ORDER BY`.
    pub windows: Vec<PlannedWindow>,
    /// Optional `ORDER BY` sort keys.
    pub order_by: Vec<OrderByItem>,
    /// Optional `LIMIT` row count expression.
    pub limit: Option<Expr>,
    /// Optional `OFFSET` row skip expression.
    pub offset: Option<Expr>,
    /// Planned expression-level subqueries referenced by this `SELECT`.
    pub subqueries: Vec<LogicalSubquery>,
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
    /// Unique resolved window function calls referenced by projections or `ORDER BY`.
    pub windows: Vec<PlannedWindow>,
    /// Optional `ORDER BY` sort keys.
    pub order_by: Vec<OrderByItem>,
    /// Optional `LIMIT` row count expression.
    pub limit: Option<Expr>,
    /// Optional `OFFSET` row skip expression.
    pub offset: Option<Expr>,
    /// Planned expression-level subqueries referenced by this `SELECT`.
    pub subqueries: Vec<LogicalSubquery>,
}

/// Validated logical plan for a compound `SELECT` (`UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`).
#[derive(Debug, Clone, PartialEq)]
pub struct CompoundSelectPlan {
    /// Left arm logical plan.
    pub left: Box<LogicalPlan>,
    /// Compound set operator.
    pub op: CompoundOp,
    /// Right arm logical plan.
    pub right: Box<LogicalPlan>,
    /// Output columns derived from the leftmost `SELECT` arm.
    pub output_columns: Vec<ProjectedColumn>,
    /// Compound-level `ORDER BY` sort keys.
    pub order_by: Vec<OrderByItem>,
    /// Compound-level `LIMIT`.
    pub limit: Option<Expr>,
    /// Compound-level `OFFSET`.
    pub offset: Option<Expr>,
}

/// Single planned CTE in a [`WithQueryPlan`].
#[derive(Debug, Clone, PartialEq)]
pub struct LogicalCte {
    /// CTE name.
    pub name: String,
    /// Output column schemas (with any explicit rename list applied).
    pub columns: Vec<ColumnSchema>,
    /// Optional materialization hint.
    pub materialized: Option<bool>,
    /// Whether this CTE uses `WITH RECURSIVE` working-table iteration.
    pub recursive: bool,
    /// Planned CTE body query.
    pub query: Box<LogicalPlan>,
}

/// Validated logical plan for a `WITH [RECURSIVE]` query.
#[derive(Debug, Clone, PartialEq)]
pub struct WithQueryPlan {
    /// Ordered CTE definitions.
    pub ctes: Vec<LogicalCte>,
    /// Main query body referencing the CTEs.
    pub body: Box<LogicalPlan>,
}

/// Converts parsed AST statements into validated [`LogicalPlan`] nodes.
pub struct PlanBuilder;

// Persist a plain CREATE statement. The source query may contain parameters
// and may refer to tables that no longer exist when the file is reopened.
fn ctas_sql(name: &str, columns: Vec<ColumnSchema>) -> String {
    let quote = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let mut seen = std::collections::HashSet::new();
    let definitions = columns
        .into_iter()
        .map(|col| {
            let mut label = col.name.clone();
            let mut suffix = 0;
            while !seen.insert(label.to_ascii_lowercase()) {
                suffix += 1;
                label = format!("{}:{suffix}", col.name);
            }
            let ty = match col.affinity {
                Affinity::Blob => "",
                Affinity::Real => " REAL",
                Affinity::Integer => " INT",
                Affinity::Text => " TEXT",
                Affinity::Numeric => " NUM",
            };
            format!("{}{ty}", quote(&label))
        })
        .collect::<Vec<_>>()
        .join(",");
    format!("CREATE TABLE {}({definitions})", quote(name))
}

impl PlanBuilder {
    /// Plans a single parsed [`Statement`] against the current [`Catalog`].
    ///
    /// # Errors
    /// Returns [`PlanError`] if a referenced table or column does not exist or an `INSERT`
    /// target list does not match the destination table schema.
    #[allow(clippy::too_many_lines)]
    pub fn build(statement: Statement, catalog: &Catalog) -> Result<LogicalPlan, PlanError> {
        match statement {
            Statement::CreateTableAs {
                if_not_exists,
                name,
                query,
            } => {
                if if_not_exists
                    && (catalog.get_table(&name).is_some() || catalog.get_view(&name).is_some())
                {
                    return Ok(LogicalPlan::CreateTableAs {
                        name,
                        ddl: String::new(),
                        query: None,
                    });
                }
                let source = Self::build(Statement::Select(query), catalog)?;
                let ddl = ctas_sql(&name, logical_plan_output_columns(&source));
                Ok(LogicalPlan::CreateTableAs {
                    name,
                    ddl,
                    query: Some(Box::new(source)),
                })
            }
            Statement::CreateTable {
                if_not_exists,
                name,
                columns,
                constraints,
                strict,
                without_rowid,
                raw_sql,
            } => {
                validate_create_table_checks(&name, &columns, &constraints)?;
                Ok(LogicalPlan::CreateTable {
                    if_not_exists,
                    name,
                    columns,
                    constraints,
                    strict,
                    without_rowid,
                    raw_sql,
                })
            }
            Statement::CreateIndex {
                if_not_exists,
                name,
                table,
                unique,
                columns,
                where_clause,
                raw_sql,
            } => {
                if catalog.get_view(&table).is_some() {
                    return Err(PlanError::InvalidQuery(format!(
                        "views may not be indexed: {table}"
                    )));
                }
                Ok(LogicalPlan::CreateIndex {
                    if_not_exists,
                    name,
                    table,
                    unique,
                    columns,
                    where_clause,
                    raw_sql,
                })
            }
            Statement::Reindex { target } => Ok(LogicalPlan::Reindex { target }),
            Statement::CreateTrigger(def) => Ok(LogicalPlan::CreateTrigger(def)),
            Statement::DropTrigger { name, if_exists } => {
                Ok(LogicalPlan::DropTrigger { name, if_exists })
            }
            Statement::CreateView {
                if_not_exists,
                name,
                columns,
                query,
                raw_sql,
            } => {
                if query_contains_parameter(&query) {
                    return Err(PlanError::InvalidQuery(
                        "parameters are not allowed in views".to_owned(),
                    ));
                }
                Ok(LogicalPlan::CreateView {
                    if_not_exists,
                    name,
                    columns,
                    query,
                    raw_sql,
                })
            }
            Statement::DropTable { name, if_exists } => {
                Ok(LogicalPlan::DropTable { name, if_exists })
            }
            Statement::DropIndex { name, if_exists } => {
                Ok(LogicalPlan::DropIndex { name, if_exists })
            }
            Statement::DropView { name, if_exists } => {
                Ok(LogicalPlan::DropView { name, if_exists })
            }
            Statement::AlterTable { table, action } => {
                if let AlterTableAction::AddColumn { column, .. } = &action {
                    validate_add_column_checks(&table, column, catalog)?;
                }
                Ok(LogicalPlan::AlterTable { table, action })
            }
            Statement::Pragma { schema, name, arg } => {
                Ok(LogicalPlan::Pragma { schema, name, arg })
            }
            Statement::Vacuum { schema, .. } => Ok(LogicalPlan::Vacuum { schema }),
            Statement::Insert {
                with: _,
                conflict_action,
                table,
                alias,
                columns,
                source,
                on_conflict,
                returning,
            } => Self::plan_insert(
                conflict_action,
                &table,
                alias,
                columns.as_deref(),
                source,
                on_conflict,
                returning,
                catalog,
            )
            .map(LogicalPlan::Insert),
            Statement::Update {
                with,
                conflict_action,
                table,
                alias,
                assignments,
                from,
                joins,
                filter,
                returning,
            } => Self::plan_update(
                with,
                conflict_action,
                &table,
                alias,
                assignments,
                from,
                joins,
                filter,
                returning,
                catalog,
            )
            .map(LogicalPlan::Update),
            Statement::Delete {
                with: _,
                table,
                filter,
                returning,
            } => Self::plan_delete(&table, filter, returning, catalog).map(LogicalPlan::Delete),
            Statement::Select(query) => {
                let mut used_outer = false;
                Self::plan_query_expr(*query, catalog, &[], &[], &mut used_outer)
            }
            Statement::Begin(_) => Ok(LogicalPlan::Begin),
            Statement::Commit => Ok(LogicalPlan::Commit),
            Statement::Rollback => Ok(LogicalPlan::Rollback),
            Statement::Savepoint { name } => Ok(LogicalPlan::Savepoint(name)),
            Statement::Release { name } => Ok(LogicalPlan::Release(name)),
            Statement::RollbackTo { name } => Ok(LogicalPlan::RollbackTo(name)),
            Statement::ExplainQueryPlan(inner) => Ok(LogicalPlan::ExplainQueryPlan(Box::new(
                Self::build(*inner, catalog)?,
            ))),
            Statement::Analyze { target } => Ok(LogicalPlan::Analyze { target }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn plan_insert(
        conflict_action: ConflictAction,
        table: &str,
        alias: Option<String>,
        target_columns: Option<&[String]>,
        source: InsertSource,
        on_conflict: Vec<UpsertClause>,
        returning: Vec<SelectItem>,
        catalog: &Catalog,
    ) -> Result<InsertPlan, PlanError> {
        if catalog.get_view(table).is_some() {
            return Err(PlanError::InvalidQuery(format!(
                "cannot modify {table} because it is a view"
            )));
        }
        let target = Arc::new(ResolvedInsertTarget::resolve(
            table,
            target_columns,
            catalog,
        )?);
        let (planned_source, source_overlaps_target) = match source {
            InsertSource::Values(values) => (
                PlannedInsertSource::Values(build_insert_rows(&target, values)?),
                false,
            ),
            InsertSource::DefaultValues => {
                let row = vec![None; target.schema.columns.len()];
                (PlannedInsertSource::Values(vec![row]), false)
            }
            InsertSource::Select(query) => {
                let mut used_outer = false;
                let select_plan =
                    Self::plan_query_expr(*query, catalog, &[], &[], &mut used_outer)?;
                let output_cols = logical_plan_output_columns(&select_plan).len();
                if output_cols != target.column_mapping.len() {
                    return Err(PlanError::ColumnCountMismatch {
                        expected: target.column_mapping.len(),
                        actual: output_cols,
                    });
                }
                let overlaps = logical_plan_touches_table(&select_plan, target.schema.root_page);
                (PlannedInsertSource::Select(Box::new(select_plan)), overlaps)
            }
        };
        let planned_conflict = on_conflict
            .into_iter()
            .map(|clause| resolve_upsert_clause(&target, alias.as_deref(), clause))
            .collect::<Result<Vec<_>, _>>()?;
        let resolved_returning =
            resolve_returning_items(&target.schema, alias.as_deref(), returning, catalog)?;
        Ok(InsertPlan {
            conflict_action,
            target,
            alias,
            source: planned_source,
            on_conflict: planned_conflict,
            subqueries: Vec::new(),
            source_overlaps_target,
            returning: resolved_returning,
        })
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn plan_update(
        with: Option<WithClause>,
        conflict_action: ConflictAction,
        table: &str,
        alias: Option<String>,
        mut assignments: Vec<(String, Expr)>,
        from: Option<crate::sql::TableRef>,
        joins: Vec<crate::sql::ast::JoinClause>,
        mut filter: Option<Expr>,
        returning: Vec<SelectItem>,
        catalog: &Catalog,
    ) -> Result<UpdatePlan, PlanError> {
        if catalog.get_view(table).is_some() {
            return Err(PlanError::InvalidQuery(format!(
                "cannot modify {table} because it is a view"
            )));
        }
        if is_system_schema_name(table) {
            return Err(PlanError::ReadOnlyTable(table.to_owned()));
        }
        let schema = catalog
            .get_table(table)
            .cloned()
            .ok_or_else(|| PlanError::TableNotFound(table.to_owned()))?;

        let mut cte_scope = Vec::new();
        let mut planned_ctes = Vec::new();
        if let Some(w) = with {
            Self::plan_with_clause(w, catalog, &mut cte_scope, &mut planned_ctes)?;
        }

        let target_qualifier = alias.clone().unwrap_or_else(|| schema.name.clone());
        let mut combined_columns = BoundColumn::from_table(&target_qualifier, &schema);

        let update_from = if let Some(from_ref) = from {
            let mut seen_qualifiers = vec![target_qualifier.clone()];
            let (from_schema, _, from_qualifier, _) =
                resolve_table_ref(from_ref.clone(), 0, catalog, &cte_scope)?;
            if seen_qualifiers
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&from_qualifier))
            {
                return Err(PlanError::DuplicateTableAlias(from_qualifier));
            }
            seen_qualifiers.push(from_qualifier.clone());
            let mut from_columns = BoundColumn::from_table(&from_qualifier, &from_schema);

            let mut scope = joins
                .iter()
                .any(|j| j.columns.is_some())
                .then(super::join_columns::JoinScope::default);
            if let Some(scope) = &mut scope {
                scope.extend(&from_columns);
            }
            for (join_idx, join) in joins.iter().enumerate() {
                let (join_schema, _, qualifier, _) =
                    resolve_table_ref(join.table.clone(), join_idx + 1, catalog, &cte_scope)?;
                if seen_qualifiers
                    .iter()
                    .any(|existing| existing.eq_ignore_ascii_case(&qualifier))
                {
                    return Err(PlanError::DuplicateTableAlias(qualifier));
                }
                seen_qualifiers.push(qualifier.clone());
                let right = BoundColumn::from_table(&qualifier, &join_schema);
                if let Some(scope) = &mut scope {
                    if let Some(columns) = &join.columns {
                        scope.join(join.join_type, columns, &right)?;
                    } else {
                        scope.extend(&right);
                    }
                }
                from_columns.extend(right);
            }

            if let Some(mut scope) = scope {
                scope.extend(&combined_columns);
                for (_, expr) in &mut assignments {
                    scope.bind(expr);
                }
                if let Some(expr) = &mut filter {
                    scope.bind(expr);
                }
            }
            combined_columns.extend(from_columns.iter().cloned());

            let from_select = SelectStatement {
                distinct: false,
                // UPDATE evaluates expressions against both raw inputs, including
                // the duplicate key columns suppressed by an unqualified star.
                columns: seen_qualifiers
                    .into_iter()
                    .skip(1)
                    .map(|q| SelectItem::Wildcard { table: Some(q) })
                    .collect(),
                from: Some(from_ref),
                joins,
                filter: None,
                group_by: Vec::new(),
                having: None,
                windows: Vec::new(),
                order_by: Vec::new(),
                limit: None,
                offset: None,
            };
            let mut dummy_outer = false;
            let body_plan =
                Self::plan_select_arm(from_select, catalog, &cte_scope, &[], &mut dummy_outer)?;
            let from_query = if planned_ctes.is_empty() {
                body_plan
            } else {
                LogicalPlan::WithQuery(Box::new(WithQueryPlan {
                    ctes: planned_ctes,
                    body: Box::new(body_plan),
                }))
            };
            Some(UpdateFromPlan {
                target_qualifier,
                from_query: Box::new(from_query),
                from_columns,
            })
        } else {
            None
        };

        let mut resolved_assignments = Vec::with_capacity(assignments.len());
        let mut seen_cols = Vec::with_capacity(assignments.len());
        let mut subqueries = Vec::new();
        let mut dummy_aggs = Vec::new();
        let mut dummy_outer = false;
        let update_rowid_qualifiers = if schema.without_rowid {
            Vec::new()
        } else {
            vec![alias.as_deref().unwrap_or(&schema.name).to_owned()]
        };
        for (col_name, value_expr) in assignments {
            let idx = schema
                .column_index(&col_name)
                .ok_or_else(|| PlanError::UnknownColumn {
                    table: schema.name.clone(),
                    column: col_name.clone(),
                })?;
            if schema.columns[idx].is_generated() {
                return Err(PlanError::InvalidQuery(format!(
                    "cannot UPDATE generated column \"{}\"",
                    schema.columns[idx].name
                )));
            }
            if seen_cols.contains(&idx) {
                return Err(PlanError::DuplicateColumn {
                    table: schema.name.clone(),
                    column: col_name,
                });
            }
            seen_cols.push(idx);
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: &cte_scope,
                outer_scopes: Vec::new(),
                rowid_qualifiers: update_rowid_qualifiers.clone(),
                subqueries: &mut subqueries,
                used_outer: &mut dummy_outer,
            };
            validate_select_expr(
                &value_expr,
                &combined_columns,
                &[],
                false,
                &mut dummy_aggs,
                Some(&mut sq_ctx),
            )?;
            resolved_assignments.push((idx, value_expr));
        }

        if let Some(ref predicate) = filter {
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: &cte_scope,
                outer_scopes: Vec::new(),
                rowid_qualifiers: update_rowid_qualifiers,
                subqueries: &mut subqueries,
                used_outer: &mut dummy_outer,
            };
            validate_select_expr(
                predicate,
                &combined_columns,
                &[],
                false,
                &mut dummy_aggs,
                Some(&mut sq_ctx),
            )?;
        }
        let resolved_returning = resolve_returning_items(&schema, None, returning, catalog)?;

        Ok(UpdatePlan {
            conflict_action,
            indexes: catalog.indexes_for_table(&schema.name),
            schema,
            alias,
            assignments: resolved_assignments,
            from: update_from,
            filter,
            subqueries,
            returning: resolved_returning,
        })
    }

    fn plan_delete(
        table: &str,
        filter: Option<Expr>,
        returning: Vec<SelectItem>,
        catalog: &Catalog,
    ) -> Result<DeletePlan, PlanError> {
        if catalog.get_view(table).is_some() {
            return Err(PlanError::InvalidQuery(format!(
                "cannot modify {table} because it is a view"
            )));
        }
        if is_system_schema_name(table) {
            return Err(PlanError::ReadOnlyTable(table.to_owned()));
        }
        let schema = catalog
            .get_table(table)
            .cloned()
            .ok_or_else(|| PlanError::TableNotFound(table.to_owned()))?;

        let mut subqueries = Vec::new();
        if let Some(ref predicate) = filter {
            validate_expr_columns(predicate, &schema, &[], catalog, &mut subqueries)?;
        }
        let resolved_returning = resolve_returning_items(&schema, None, returning, catalog)?;

        Ok(DeletePlan {
            indexes: catalog.indexes_for_table(&schema.name),
            schema,
            filter,
            subqueries,
            returning: resolved_returning,
        })
    }

    fn plan_query_expr(
        query: QueryExpr,
        catalog: &Catalog,
        parent_ctes: &[CteScopeEntry],
        outer_scopes: &[&[BoundColumn]],
        used_outer: &mut bool,
    ) -> Result<LogicalPlan, PlanError> {
        let mut cte_scope: Vec<CteScopeEntry> = parent_ctes.to_vec();
        let mut planned_ctes = Vec::new();
        if let Some(with) = query.with {
            Self::plan_with_clause(with, catalog, &mut cte_scope, &mut planned_ctes)?;
        }

        let body_plan = match query.body {
            QueryBody::Select(sel) => {
                Self::plan_select_arm(*sel, catalog, &cte_scope, outer_scopes, used_outer)?
            }
            QueryBody::Compound { left, op, right } => Self::plan_compound_body(
                *left,
                op,
                *right,
                query.order_by,
                query.limit,
                query.offset,
                catalog,
                &cte_scope,
                outer_scopes,
                used_outer,
            )?,
        };

        if planned_ctes.is_empty() {
            Ok(body_plan)
        } else {
            Ok(LogicalPlan::WithQuery(Box::new(WithQueryPlan {
                ctes: planned_ctes,
                body: Box::new(body_plan),
            })))
        }
    }

    #[allow(clippy::too_many_lines)]
    fn plan_with_clause(
        with: WithClause,
        catalog: &Catalog,
        cte_scope: &mut Vec<CteScopeEntry>,
        planned_ctes: &mut Vec<LogicalCte>,
    ) -> Result<(), PlanError> {
        for cte in with.ctes {
            let cte_name = cte.name;
            let rename_cols = cte.columns;
            let materialized = cte.materialized;
            let cte_query = *cte.query;
            if with.recursive
                && cte_query.with.is_none()
                && let QueryBody::Compound {
                    left,
                    op: op @ (CompoundOp::Union | CompoundOp::UnionAll),
                    right,
                } = cte_query.body
            {
                let mut dummy_outer = false;
                let anchor_plan =
                    Self::plan_query_body(*left, catalog, cte_scope, &[], &mut dummy_outer)?;
                let mut cte_cols = logical_plan_output_columns(&anchor_plan);
                if let Some(ref names) = rename_cols {
                    if names.len() != cte_cols.len() {
                        return Err(PlanError::ColumnCountMismatch {
                            expected: names.len(),
                            actual: cte_cols.len(),
                        });
                    }
                    for (col, new_name) in cte_cols.iter_mut().zip(names.iter()) {
                        col.name.clone_from(new_name);
                    }
                }
                let self_refs = count_table_refs_in_select(&right, &cte_name);
                if self_refs > 1 {
                    return Err(PlanError::InvalidQuery(format!(
                        "recursive reference in CTE '{cte_name}' may not appear more than once"
                    )));
                }
                if self_refs == 1 {
                    if !right.group_by.is_empty() || right.having.is_some() {
                        return Err(PlanError::InvalidQuery(
                            "GROUP BY and HAVING are not allowed in recursive CTE term".to_owned(),
                        ));
                    }
                    let mut rec_scope = cte_scope.clone();
                    push_cte_scope_entry(
                        &mut rec_scope,
                        CteScopeEntry {
                            name: cte_name.clone(),
                            columns: cte_cols.clone(),
                        },
                    );
                    let right_plan =
                        Self::plan_select_arm(*right, catalog, &rec_scope, &[], &mut dummy_outer)?;
                    if plan_has_aggregates(&right_plan) {
                        return Err(PlanError::InvalidQuery(
                            "aggregate functions are not allowed in recursive CTE term".to_owned(),
                        ));
                    }
                    let right_cols = logical_plan_output_columns(&right_plan);
                    if right_cols.len() != cte_cols.len() {
                        return Err(PlanError::ColumnCountMismatch {
                            expected: cte_cols.len(),
                            actual: right_cols.len(),
                        });
                    }
                    let out_projs: Vec<ProjectedColumn> = cte_cols
                        .iter()
                        .map(|c| ProjectedColumn {
                            name: c.name.clone(),
                            expr: Expr::Column {
                                table: None,
                                name: c.name.clone(),
                            },
                        })
                        .collect();
                    validate_compound_order_by(&cte_query.order_by, &out_projs)?;
                    if let Some(ref lim) = cte_query.limit {
                        ensure_no_column_refs(lim)?;
                    }
                    if let Some(ref off) = cte_query.offset {
                        ensure_no_column_refs(off)?;
                    }
                    let compound = LogicalPlan::CompoundSelect(Box::new(CompoundSelectPlan {
                        left: Box::new(anchor_plan),
                        op,
                        right: Box::new(right_plan),
                        output_columns: out_projs,
                        order_by: cte_query.order_by,
                        limit: cte_query.limit,
                        offset: cte_query.offset,
                    }));
                    push_cte_scope_entry(
                        cte_scope,
                        CteScopeEntry {
                            name: cte_name.clone(),
                            columns: cte_cols.clone(),
                        },
                    );
                    planned_ctes.push(LogicalCte {
                        name: cte_name,
                        columns: cte_cols,
                        materialized,
                        recursive: true,
                        query: Box::new(compound),
                    });
                    continue;
                }
                let right_plan =
                    Self::plan_select_arm(*right, catalog, cte_scope, &[], &mut dummy_outer)?;
                let right_cols = logical_plan_output_columns(&right_plan);
                if right_cols.len() != cte_cols.len() {
                    return Err(PlanError::ColumnCountMismatch {
                        expected: cte_cols.len(),
                        actual: right_cols.len(),
                    });
                }
                let out_projs: Vec<ProjectedColumn> = cte_cols
                    .iter()
                    .map(|c| ProjectedColumn {
                        name: c.name.clone(),
                        expr: Expr::Column {
                            table: None,
                            name: c.name.clone(),
                        },
                    })
                    .collect();
                validate_compound_order_by(&cte_query.order_by, &out_projs)?;
                if let Some(ref lim) = cte_query.limit {
                    ensure_no_column_refs(lim)?;
                }
                if let Some(ref off) = cte_query.offset {
                    ensure_no_column_refs(off)?;
                }
                let compound = LogicalPlan::CompoundSelect(Box::new(CompoundSelectPlan {
                    left: Box::new(anchor_plan),
                    op,
                    right: Box::new(right_plan),
                    output_columns: out_projs,
                    order_by: cte_query.order_by,
                    limit: cte_query.limit,
                    offset: cte_query.offset,
                }));
                push_cte_scope_entry(
                    cte_scope,
                    CteScopeEntry {
                        name: cte_name.clone(),
                        columns: cte_cols.clone(),
                    },
                );
                planned_ctes.push(LogicalCte {
                    name: cte_name,
                    columns: cte_cols,
                    materialized,
                    recursive: false,
                    query: Box::new(compound),
                });
                continue;
            }

            let mut dummy_outer = false;
            let plan = Self::plan_query_expr(cte_query, catalog, cte_scope, &[], &mut dummy_outer)?;
            let mut cte_cols = logical_plan_output_columns(&plan);
            if let Some(ref names) = rename_cols {
                if names.len() != cte_cols.len() {
                    return Err(PlanError::ColumnCountMismatch {
                        expected: names.len(),
                        actual: cte_cols.len(),
                    });
                }
                for (col, new_name) in cte_cols.iter_mut().zip(names.iter()) {
                    col.name.clone_from(new_name);
                }
            }
            push_cte_scope_entry(
                cte_scope,
                CteScopeEntry {
                    name: cte_name.clone(),
                    columns: cte_cols.clone(),
                },
            );
            planned_ctes.push(LogicalCte {
                name: cte_name,
                columns: cte_cols,
                materialized,
                recursive: false,
                query: Box::new(plan),
            });
        }
        Ok(())
    }

    fn plan_query_body(
        body: QueryBody,
        catalog: &Catalog,
        cte_scope: &[CteScopeEntry],
        outer_scopes: &[&[BoundColumn]],
        used_outer: &mut bool,
    ) -> Result<LogicalPlan, PlanError> {
        match body {
            QueryBody::Select(sel) => {
                Self::plan_select_arm(*sel, catalog, cte_scope, outer_scopes, used_outer)
            }
            QueryBody::Compound { left, op, right } => Self::plan_compound_body(
                *left,
                op,
                *right,
                Vec::new(),
                None,
                None,
                catalog,
                cte_scope,
                outer_scopes,
                used_outer,
            ),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn plan_compound_body(
        left: QueryBody,
        op: CompoundOp,
        right: SelectStatement,
        order_by: Vec<OrderByItem>,
        limit: Option<Expr>,
        offset: Option<Expr>,
        catalog: &Catalog,
        cte_scope: &[CteScopeEntry],
        outer_scopes: &[&[BoundColumn]],
        used_outer: &mut bool,
    ) -> Result<LogicalPlan, PlanError> {
        let left_plan = Self::plan_query_body(left, catalog, cte_scope, outer_scopes, used_outer)?;
        let right_plan =
            Self::plan_select_arm(right, catalog, cte_scope, outer_scopes, used_outer)?;
        let left_cols = logical_plan_output_columns(&left_plan);
        let right_cols = logical_plan_output_columns(&right_plan);
        if left_cols.len() != right_cols.len() {
            return Err(PlanError::ColumnCountMismatch {
                expected: left_cols.len(),
                actual: right_cols.len(),
            });
        }
        let output_columns: Vec<ProjectedColumn> = left_cols
            .iter()
            .map(|c| ProjectedColumn {
                name: c.name.clone(),
                expr: Expr::Column {
                    table: None,
                    name: c.name.clone(),
                },
            })
            .collect();
        validate_compound_order_by(&order_by, &output_columns)?;
        if let Some(ref lim) = limit {
            ensure_no_column_refs(lim)?;
        }
        if let Some(ref off) = offset {
            ensure_no_column_refs(off)?;
        }
        Ok(LogicalPlan::CompoundSelect(Box::new(CompoundSelectPlan {
            left: Box::new(left_plan),
            op,
            right: Box::new(right_plan),
            output_columns,
            order_by,
            limit,
            offset,
        })))
    }

    #[allow(clippy::too_many_lines)]
    fn plan_select_arm(
        mut stmt: SelectStatement,
        catalog: &Catalog,
        cte_scope: &[CteScopeEntry],
        outer_scopes: &[&[BoundColumn]],
        used_outer: &mut bool,
    ) -> Result<LogicalPlan, PlanError> {
        let mut subqueries = Vec::new();
        let Some(from_ref) = stmt.from.take() else {
            return Self::plan_constant_select(
                stmt.distinct,
                stmt.columns,
                stmt.filter,
                !stmt.group_by.is_empty(),
                stmt.having.is_some(),
                &stmt.windows,
                stmt.order_by,
                stmt.limit,
                stmt.offset,
                catalog,
                cte_scope,
                outer_scopes,
                used_outer,
                subqueries,
            );
        };
        let (from_schema, from_indexes, from_qualifier, from_source) =
            resolve_table_ref(from_ref, 0, catalog, cte_scope)?;
        validate_row_source(&from_source, &[])?;

        let mut seen_qualifiers = vec![from_qualifier.clone()];
        let mut rowid_qualifiers =
            if matches!(from_source, TableSource::BaseTable) && !from_schema.without_rowid {
                vec![from_qualifier.clone()]
            } else {
                Vec::new()
            };
        let mut output_columns = source_columns(&from_qualifier, &from_schema, &from_source);
        let mut joins = Vec::with_capacity(stmt.joins.len());
        let mut dummy_aggs = Vec::new();

        let mut scope = stmt
            .joins
            .iter()
            .any(|j| j.columns.is_some())
            .then(super::join_columns::JoinScope::default);
        if let Some(scope) = &mut scope {
            scope.extend(&output_columns);
        }
        for (join_idx, mut join) in std::mem::take(&mut stmt.joins).into_iter().enumerate() {
            let (join_schema, join_indexes, qualifier, join_source) =
                resolve_table_ref(join.table, join_idx + 1, catalog, cte_scope)?;
            validate_row_source(&join_source, &output_columns)?;
            if seen_qualifiers
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&qualifier))
            {
                return Err(PlanError::DuplicateTableAlias(qualifier));
            }
            seen_qualifiers.push(qualifier.clone());
            if matches!(join_source, TableSource::BaseTable) && !join_schema.without_rowid {
                rowid_qualifiers.push(qualifier.clone());
            }
            let right = source_columns(&qualifier, &join_schema, &join_source);
            if let Some(scope) = &mut scope {
                if let Some(columns) = &join.columns {
                    join.on = scope.join(join.join_type, columns, &right)?;
                } else {
                    scope.extend(&right);
                    if let Some(on) = &mut join.on {
                        scope.bind(on);
                    }
                }
            }
            output_columns.extend(right);

            if let Some(ref on_expr) = join.on {
                let mut sq_ctx = SubqueryPlanCtx {
                    catalog,
                    ctes: cte_scope,
                    outer_scopes: outer_scopes.to_vec(),
                    rowid_qualifiers: rowid_qualifiers.clone(),
                    subqueries: &mut subqueries,
                    used_outer,
                };
                validate_select_expr(
                    on_expr,
                    &output_columns,
                    &[],
                    false,
                    &mut dummy_aggs,
                    Some(&mut sq_ctx),
                )?;
            }

            joins.push(LogicalJoin {
                ordered: join.cross || join.columns.is_some(),
                join_type: join.join_type,
                table: TableBinding {
                    indexes: join_indexes,
                    schema: join_schema,
                    qualifier,
                    source: join_source,
                },
                on: join.on,
            });
        }

        let mut aggregates = Vec::new();
        let mut window_exprs = Vec::new();
        if let Some(scope) = scope {
            scope.bind_select(&mut stmt);
        }
        let projections = {
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: cte_scope,
                outer_scopes: outer_scopes.to_vec(),
                rowid_qualifiers: rowid_qualifiers.clone(),
                subqueries: &mut subqueries,
                used_outer,
            };
            expand_select_items(
                stmt.columns,
                &seen_qualifiers,
                &output_columns,
                &mut aggregates,
                Some(&mut window_exprs),
                Some(&mut sq_ctx),
            )?
        };

        if let Some(ref predicate) = stmt.filter {
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: cte_scope,
                outer_scopes: outer_scopes.to_vec(),
                rowid_qualifiers: rowid_qualifiers.clone(),
                subqueries: &mut subqueries,
                used_outer,
            };
            validate_select_expr(
                predicate,
                &output_columns,
                &[],
                false,
                &mut dummy_aggs,
                Some(&mut sq_ctx),
            )?;
        }
        let mut group_by = stmt.group_by;
        for (idx, gb) in group_by.iter_mut().enumerate() {
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: cte_scope,
                outer_scopes: outer_scopes.to_vec(),
                rowid_qualifiers: rowid_qualifiers.clone(),
                subqueries: &mut subqueries,
                used_outer,
            };
            resolve_and_validate_group_by_expr(
                gb,
                idx + 1,
                &output_columns,
                &projections,
                &mut dummy_aggs,
                Some(&mut sq_ctx),
            )?;
        }

        let aliases: Vec<&str> = projections.iter().map(|p| p.name.as_str()).collect();
        if let Some(ref having_expr) = stmt.having {
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: cte_scope,
                outer_scopes: outer_scopes.to_vec(),
                rowid_qualifiers: rowid_qualifiers.clone(),
                subqueries: &mut subqueries,
                used_outer,
            };
            validate_select_expr(
                having_expr,
                &output_columns,
                &aliases,
                true,
                &mut aggregates,
                Some(&mut sq_ctx),
            )?;
            if group_by.is_empty() && aggregates.is_empty() {
                return Err(PlanError::AggregateNotAllowed(
                    "HAVING clause on a non-aggregate query".to_owned(),
                ));
            }
        }
        for item in &stmt.order_by {
            if matches!(
                &item.expr,
                Expr::Column { table: None, name }
                    if aliases.iter().any(|alias| alias.eq_ignore_ascii_case(name))
            ) {
                continue;
            }
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: cte_scope,
                outer_scopes: outer_scopes.to_vec(),
                rowid_qualifiers: rowid_qualifiers.clone(),
                subqueries: &mut subqueries,
                used_outer,
            };
            validate_select_expr_with_windows(
                &item.expr,
                &output_columns,
                &aliases,
                true,
                &mut aggregates,
                Some(&mut window_exprs),
                Some(&mut sq_ctx),
            )?;
        }
        let named_windows = {
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: cte_scope,
                outer_scopes: outer_scopes.to_vec(),
                rowid_qualifiers,
                subqueries: &mut subqueries,
                used_outer,
            };
            resolve_named_windows(
                &stmt.windows,
                &output_columns,
                true,
                &mut aggregates,
                Some(&mut sq_ctx),
            )?
        };
        let windows = resolve_planned_windows(window_exprs, &named_windows)?;
        if let Some(ref lim) = stmt.limit {
            ensure_no_column_refs(lim)?;
        }
        if let Some(ref off) = stmt.offset {
            ensure_no_column_refs(off)?;
        }

        let mut filter = stmt.filter;
        let mut order_by = stmt.order_by;
        let mut having = stmt.having;
        let mut rowid_alias_map: Vec<(String, String, [bool; 3])> = Vec::new();
        let pseudo_shadows = |schema: &TableSchema| {
            [
                schema.column_index("rowid").is_some(),
                schema.column_index("_rowid_").is_some(),
                schema.column_index("oid").is_some(),
            ]
        };
        if matches!(from_source, TableSource::BaseTable)
            && !from_schema.without_rowid
            && let Some(pk_idx) = from_schema.rowid_alias_index()
        {
            rowid_alias_map.push((
                from_qualifier.clone(),
                from_schema.columns[pk_idx].name.clone(),
                pseudo_shadows(&from_schema),
            ));
        }
        for j in &joins {
            if matches!(j.table.source, TableSource::BaseTable)
                && !j.table.schema.without_rowid
                && let Some(pk_idx) = j.table.schema.rowid_alias_index()
            {
                rowid_alias_map.push((
                    j.table.qualifier.clone(),
                    j.table.schema.columns[pk_idx].name.clone(),
                    pseudo_shadows(&j.table.schema),
                ));
            }
        }
        let mut projections = projections;
        let mut windows = windows;
        let total_rowid_tables = usize::from(
            matches!(from_source, TableSource::BaseTable) && !from_schema.without_rowid,
        ) + joins
            .iter()
            .filter(|j| {
                matches!(j.table.source, TableSource::BaseTable) && !j.table.schema.without_rowid
            })
            .count();
        if !rowid_alias_map.is_empty() {
            let proj_names: Vec<String> = projections.iter().map(|p| p.name.clone()).collect();
            let orig_is_pseudo_rowid: Vec<bool> = projections
                .iter()
                .map(|p| {
                    matches!(&p.expr, Expr::Column { name, .. } if name.eq_ignore_ascii_case(&p.name) && is_pseudo_rowid_name(name))
                })
                .collect();
            let non_pseudo_aliases: Vec<String> = projections
                .iter()
                .zip(&orig_is_pseudo_rowid)
                .filter(|(_, is_pseudo)| !**is_pseudo)
                .map(|(p, _)| p.name.clone())
                .collect();
            let rewrite_opt = |expr: &mut Expr, aliases: &[String]| {
                rewrite_pseudo_rowid_aliases_expr(
                    expr,
                    &rowid_alias_map,
                    total_rowid_tables,
                    &output_columns,
                    aliases,
                );
            };
            for j in &mut joins {
                if let Some(ref mut on_expr) = j.on {
                    rewrite_opt(on_expr, &[]);
                }
            }
            for p in &mut projections {
                rewrite_opt(&mut p.expr, &[]);
            }
            if let Some(ref mut pred) = filter {
                rewrite_opt(pred, &[]);
            }
            for gb in &mut group_by {
                rewrite_opt(gb, &non_pseudo_aliases);
            }
            if let Some(ref mut h) = having {
                rewrite_opt(h, &non_pseudo_aliases);
            }
            for agg in &mut aggregates {
                rewrite_opt(agg, &[]);
            }
            for win in &mut windows {
                rewrite_opt(&mut win.expr, &[]);
                for pb in &mut win.spec.partition_by {
                    rewrite_opt(pb, &[]);
                }
                for ob in &mut win.spec.order_by {
                    rewrite_opt(&mut ob.expr, &[]);
                }
            }
            for ob in &mut order_by {
                let is_non_pseudo_alias = matches!(
                    &ob.expr,
                    Expr::Column { table: None, name }
                        if non_pseudo_aliases.iter().any(|a| a.eq_ignore_ascii_case(name))
                );
                let is_pseudo_alias = matches!(
                    &ob.expr,
                    Expr::Column { table: None, name }
                        if proj_names.iter().any(|a| a.eq_ignore_ascii_case(name))
                ) && !is_non_pseudo_alias;
                if is_pseudo_alias || !is_non_pseudo_alias {
                    rewrite_opt(&mut ob.expr, &non_pseudo_aliases);
                }
            }
        }

        Ok(LogicalPlan::Select(Box::new(SelectPlan {
            schema: from_schema,
            indexes: from_indexes,
            from_qualifier,
            from_source,
            joins,
            output_columns,
            distinct: stmt.distinct,
            projections,
            filter,
            group_by,
            having,
            aggregates,
            windows,
            order_by,
            limit: stmt.limit,
            offset: stmt.offset,
            subqueries,
        })))
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn plan_constant_select(
        distinct: bool,
        columns: Vec<SelectItem>,
        filter: Option<Expr>,
        has_group_by: bool,
        has_having: bool,
        named_window_defs: &[NamedWindowDef],
        order_by: Vec<OrderByItem>,
        limit: Option<Expr>,
        offset: Option<Expr>,
        catalog: &Catalog,
        cte_scope: &[CteScopeEntry],
        outer_scopes: &[&[BoundColumn]],
        used_outer: &mut bool,
        mut subqueries: Vec<LogicalSubquery>,
    ) -> Result<LogicalPlan, PlanError> {
        let mut dummy_aggs = Vec::new();
        let mut window_exprs = Vec::new();
        let mut projections = Vec::with_capacity(columns.len());
        for item in columns {
            match item {
                SelectItem::Wildcard { .. } => {
                    return Err(PlanError::TableNotFound("no tables specified".to_owned()));
                }
                SelectItem::Expr { expr, alias } => {
                    let mut sq_ctx = SubqueryPlanCtx {
                        catalog,
                        ctes: cte_scope,
                        outer_scopes: outer_scopes.to_vec(),
                        rowid_qualifiers: Vec::new(),
                        subqueries: &mut subqueries,
                        used_outer,
                    };
                    validate_select_expr_with_windows(
                        &expr,
                        &[],
                        &[],
                        false,
                        &mut dummy_aggs,
                        Some(&mut window_exprs),
                        Some(&mut sq_ctx),
                    )?;
                    let name = alias.unwrap_or_else(|| infer_projection_name(&expr));
                    projections.push(ProjectedColumn { name, expr });
                }
            }
        }
        if let Some(ref pred) = filter {
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: cte_scope,
                outer_scopes: outer_scopes.to_vec(),
                rowid_qualifiers: Vec::new(),
                subqueries: &mut subqueries,
                used_outer,
            };
            validate_select_expr(pred, &[], &[], false, &mut dummy_aggs, Some(&mut sq_ctx))?;
        }
        if has_group_by || has_having {
            return Err(PlanError::AggregateNotAllowed(
                "GROUP BY/HAVING requires a FROM table".to_owned(),
            ));
        }
        let aliases: Vec<&str> = projections.iter().map(|p| p.name.as_str()).collect();
        for item in &order_by {
            if matches!(
                &item.expr,
                Expr::Column { table: None, name }
                    if aliases.iter().any(|alias| alias.eq_ignore_ascii_case(name))
            ) {
                continue;
            }
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: cte_scope,
                outer_scopes: outer_scopes.to_vec(),
                rowid_qualifiers: Vec::new(),
                subqueries: &mut subqueries,
                used_outer,
            };
            validate_select_expr_with_windows(
                &item.expr,
                &[],
                &aliases,
                false,
                &mut dummy_aggs,
                Some(&mut window_exprs),
                Some(&mut sq_ctx),
            )?;
        }
        let named_windows = {
            let mut sq_ctx = SubqueryPlanCtx {
                catalog,
                ctes: cte_scope,
                outer_scopes: outer_scopes.to_vec(),
                rowid_qualifiers: Vec::new(),
                subqueries: &mut subqueries,
                used_outer,
            };
            resolve_named_windows(
                named_window_defs,
                &[],
                false,
                &mut dummy_aggs,
                Some(&mut sq_ctx),
            )?
        };
        let windows = resolve_planned_windows(window_exprs, &named_windows)?;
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
            windows,
            order_by,
            limit,
            offset,
            subqueries,
        }))
    }
}

#[derive(Debug, Clone)]
struct CteScopeEntry {
    name: String,
    columns: Vec<ColumnSchema>,
}

struct SubqueryPlanCtx<'a> {
    catalog: &'a Catalog,
    ctes: &'a [CteScopeEntry],
    outer_scopes: Vec<&'a [BoundColumn]>,
    rowid_qualifiers: Vec<String>,
    subqueries: &'a mut Vec<LogicalSubquery>,
    used_outer: &'a mut bool,
}

fn push_cte_scope_entry(scope: &mut Vec<CteScopeEntry>, entry: CteScopeEntry) {
    scope.retain(|existing| !existing.name.eq_ignore_ascii_case(&entry.name));
    scope.push(entry);
}

fn synthesized_table_schema(name: &str, columns: Vec<ColumnSchema>) -> TableSchema {
    TableSchema {
        name: name.to_owned(),
        root_page: PageId::new(1).expect("page 1"),
        columns,
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        strict: false,
        without_rowid: false,
        autoincrement: false,
        without_rowid_layout: None,
        gen_eval_order: Vec::new(),
        raw_sql: String::new(),
    }
}

std::thread_local! {
    static ACTIVE_VIEWS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

struct ActiveViewGuard;

impl ActiveViewGuard {
    fn push(name: String) -> Self {
        ACTIVE_VIEWS.with(|stack| stack.borrow_mut().push(name));
        Self
    }
}

impl Drop for ActiveViewGuard {
    fn drop(&mut self) {
        ACTIVE_VIEWS.with(|stack| {
            let _ = stack.borrow_mut().pop();
        });
    }
}

fn plan_view_expansion(
    view: &crate::schema::ViewSchema,
    catalog: &Catalog,
) -> Result<(LogicalPlan, Vec<ColumnSchema>), PlanError> {
    let is_circular = ACTIVE_VIEWS.with(|stack| {
        stack
            .borrow()
            .iter()
            .any(|active| active.eq_ignore_ascii_case(&view.name))
    });
    if is_circular {
        return Err(PlanError::InvalidQuery(format!(
            "view {} is circularly defined",
            view.name
        )));
    }
    let _guard = ActiveViewGuard::push(view.name.clone());
    let mut dummy_outer = false;
    let plan =
        PlanBuilder::plan_query_expr(view.query.clone(), catalog, &[], &[], &mut dummy_outer)?;
    let mut cols = logical_plan_output_columns(&plan);
    if let Some(ref explicit) = view.columns {
        if explicit.len() != cols.len() {
            return Err(PlanError::InvalidQuery(format!(
                "expected {} columns for '{}' but got {}",
                explicit.len(),
                view.name,
                cols.len()
            )));
        }
        for (col, new_name) in cols.iter_mut().zip(explicit.iter()) {
            col.name.clone_from(new_name);
        }
    }
    Ok((plan, cols))
}

pub(crate) fn plan_view_columns(
    view: &crate::schema::ViewSchema,
    catalog: &Catalog,
) -> Result<Vec<ColumnSchema>, PlanError> {
    let (_, cols) = plan_view_expansion(view, catalog)?;
    Ok(cols)
}

fn query_contains_parameter(query: &QueryExpr) -> bool {
    if let Some(ref w) = query.with {
        for cte in &w.ctes {
            if query_contains_parameter(&cte.query) {
                return true;
            }
        }
    }
    query_body_contains_parameter(&query.body)
        || query.order_by.iter().any(|o| contains_parameter(&o.expr))
        || query.limit.as_ref().is_some_and(contains_parameter)
        || query.offset.as_ref().is_some_and(contains_parameter)
}

fn query_body_contains_parameter(body: &QueryBody) -> bool {
    match body {
        QueryBody::Select(sel) => select_contains_parameter(sel),
        QueryBody::Compound { left, right, .. } => {
            query_body_contains_parameter(left) || select_contains_parameter(right)
        }
    }
}

fn select_contains_parameter(sel: &SelectStatement) -> bool {
    let from_has = sel.from.as_ref().is_some_and(table_ref_contains_parameter);
    let joins_have = sel.joins.iter().any(|j| {
        table_ref_contains_parameter(&j.table) || j.on.as_ref().is_some_and(contains_parameter)
    });
    let cols_have = sel.columns.iter().any(|c| match c {
        SelectItem::Expr { expr, .. } => contains_parameter(expr),
        SelectItem::Wildcard { .. } => false,
    });
    from_has
        || joins_have
        || cols_have
        || sel.filter.as_ref().is_some_and(contains_parameter)
        || sel.group_by.iter().any(contains_parameter)
        || sel.having.as_ref().is_some_and(contains_parameter)
        || sel.order_by.iter().any(|o| contains_parameter(&o.expr))
        || sel.limit.as_ref().is_some_and(contains_parameter)
        || sel.offset.as_ref().is_some_and(contains_parameter)
}

fn table_ref_contains_parameter(tr: &TableRef) -> bool {
    match tr {
        TableRef::Rows { rows, .. } => rows.iter().flatten().any(contains_parameter),
        TableRef::Table { .. } => false,
        TableRef::Subquery { query, .. } => query_contains_parameter(query),
    }
}

// A lateral source can see only tables to its left. Bind before any scan,
// including when the preceding input is empty.
fn validate_row_source(source: &TableSource, columns: &[BoundColumn]) -> Result<(), PlanError> {
    if let TableSource::Rows(src) = source {
        for expr in src.rows.iter().flatten() {
            validate_select_expr(expr, columns, &[], false, &mut Vec::new(), None)?;
        }
    }
    Ok(())
}
fn source_columns(qualifier: &str, schema: &TableSchema, source: &TableSource) -> Vec<BoundColumn> {
    let mut cols = BoundColumn::from_table(qualifier, schema);
    if let TableSource::Rows(src) = source
        && let Some(f) = src.name.as_deref().and_then(crate::execution::tvf::lookup)
        && let Some(i) = f.json_value_column()
    {
        cols[i].json_value = true;
    }
    cols
}

#[allow(clippy::too_many_lines)]
fn resolve_table_ref(
    table_ref: TableRef,
    subquery_idx: usize,
    catalog: &Catalog,
    cte_scope: &[CteScopeEntry],
) -> Result<(TableSchema, Vec<IndexSchema>, String, TableSource), PlanError> {
    match table_ref {
        TableRef::Rows { name, rows, alias } => {
            let qualifier = alias
                .or_else(|| name.clone())
                .unwrap_or_else(|| format!("__values_{subquery_idx}"));
            let mut tables = None;
            let names: Vec<String> = if let Some(ref n) = name {
                let argc = rows[0].len();
                let (accepted, columns) = if let Some(f) = crate::execution::tvf::lookup(n) {
                    (f.accepts(argc), f.columns())
                } else {
                    let f = crate::execution::tvf::custom(n)
                        .ok_or_else(|| PlanError::TableNotFound(n.clone()))?;
                    tables = Some(std::sync::Arc::new(crate::execution::tvf::SnapshotSchema {
                        tables: catalog.tables().to_vec(),
                        indexes: catalog.indexes().to_vec(),
                    }));
                    (f.accepts(argc), f.columns())
                };
                if !accepted {
                    return Err(PlanError::InvalidQuery(format!(
                        "wrong number of arguments to {n}()"
                    )));
                }
                columns.iter().map(|s| (*s).into()).collect()
            } else {
                (1..=rows[0].len()).map(|i| format!("column{i}")).collect()
            };
            let cols = names
                .into_iter()
                .map(|name| {
                    infer_projected_column_schema(
                        &ProjectedColumn {
                            name,
                            expr: Expr::Literal(Literal::Null),
                        },
                        &[],
                    )
                })
                .collect();
            Ok((
                synthesized_table_schema(&qualifier, cols),
                Vec::new(),
                qualifier,
                TableSource::Rows(crate::execution::tvf::Source {
                    tables,
                    name,
                    rows,
                    data: None,
                }),
            ))
        }
        TableRef::Table { name, alias } => {
            if let Some(cte) = cte_scope
                .iter()
                .rev()
                .find(|c| c.name.eq_ignore_ascii_case(&name))
            {
                let qualifier = alias.unwrap_or_else(|| cte.name.clone());
                let schema = synthesized_table_schema(&qualifier, cte.columns.clone());
                return Ok((
                    schema,
                    Vec::new(),
                    qualifier,
                    TableSource::Cte(cte.name.clone()),
                ));
            }
            if let Some(input) = catalog.inputs.iter().find(|v| v.name == name) {
                let qualifier = alias.unwrap_or(name);
                return Ok((
                    synthesized_table_schema(&qualifier, input.columns.clone()),
                    vec![],
                    qualifier,
                    TableSource::Rows(crate::execution::tvf::Source {
                        tables: None,
                        name: None,
                        rows: vec![],
                        data: Some(input.rows.clone()),
                    }),
                ));
            }
            if let Ok(schema) = resolve_readable_table(&name, catalog) {
                let qualifier = alias.unwrap_or_else(|| schema.name.clone());
                let indexes = catalog.indexes_for_table(&schema.name);
                return Ok((schema, indexes, qualifier, TableSource::BaseTable));
            }
            if let Some(view) = catalog.get_view(&name) {
                let (plan, cols) = plan_view_expansion(view, catalog)?;
                let qualifier = alias.unwrap_or_else(|| view.name.clone());
                let schema = synthesized_table_schema(&qualifier, cols);
                return Ok((
                    schema,
                    Vec::new(),
                    qualifier,
                    TableSource::Subquery(Box::new(plan)),
                ));
            }
            Err(PlanError::TableNotFound(name))
        }
        TableRef::Subquery { query, alias } => {
            let mut dummy_outer = false;
            let plan =
                PlanBuilder::plan_query_expr(*query, catalog, cte_scope, &[], &mut dummy_outer)?;
            let cols = logical_plan_output_columns(&plan);
            let qualifier = alias.unwrap_or_else(|| format!("__subquery_{subquery_idx}"));
            let schema = synthesized_table_schema(&qualifier, cols);
            Ok((
                schema,
                Vec::new(),
                qualifier,
                TableSource::Subquery(Box::new(plan)),
            ))
        }
    }
}

pub(crate) fn infer_projected_column_schema(
    proj: &ProjectedColumn,
    bound_columns: &[BoundColumn],
) -> ColumnSchema {
    let affinity = infer_expr_affinity(&proj.expr, bound_columns);
    let collation = infer_expr_collation(&proj.expr, bound_columns);
    let data_type = match &proj.expr {
        Expr::Column { table, name } => find_bound_column(table.as_deref(), name, bound_columns)
            .map_or_else(String::new, |c| c.column.data_type.clone()),
        _ => String::new(),
    };
    ColumnSchema {
        name: proj.name.clone(),
        data_type,
        affinity,
        primary_key: false,
        pk_ordinal: 0,
        not_null: false,
        unique: false,
        is_rowid_alias: false,
        default_value: sqlite_types::Value::Null,
        default_expr: None,
        default_sql: None,
        collation,
        generated: None,
    }
}

fn infer_expr_affinity(expr: &Expr, bound_columns: &[BoundColumn]) -> Affinity {
    match expr {
        Expr::Column { table, name } => find_bound_column(table.as_deref(), name, bound_columns)
            .map_or(Affinity::Blob, |c| c.column.affinity),
        Expr::Cast { type_name, .. } => Affinity::from_declared_type(type_name),
        Expr::Collate { expr, .. } => infer_expr_affinity(expr, bound_columns),
        _ => Affinity::Blob,
    }
}

pub(crate) fn infer_expr_collation(expr: &Expr, bound_columns: &[BoundColumn]) -> Collation {
    match expr {
        Expr::Collate { collation, .. } => {
            parse_collation_name(Some(collation.as_str()), Collation::Binary)
                .unwrap_or(Collation::Binary)
        }
        Expr::Column { table, name } => find_bound_column(table.as_deref(), name, bound_columns)
            .map_or(Collation::Binary, |c| c.column.collation),
        _ => Collation::Binary,
    }
}

fn find_bound_column<'a>(
    table: Option<&str>,
    name: &str,
    bound_columns: &'a [BoundColumn],
) -> Option<&'a BoundColumn> {
    if let Some(q) = table {
        bound_columns.iter().find(|c| {
            c.qualifier.eq_ignore_ascii_case(q) && c.column.name.eq_ignore_ascii_case(name)
        })
    } else {
        bound_columns
            .iter()
            .find(|c| c.column.name.eq_ignore_ascii_case(name))
    }
}

fn table_source_touches_table(
    source: &TableSource,
    schema: &TableSchema,
    target_root: PageId,
) -> bool {
    match source {
        TableSource::BaseTable => schema.root_page == target_root,
        TableSource::Subquery(sub_plan) => logical_plan_touches_table(sub_plan, target_root),
        TableSource::Rows(_) | TableSource::Cte(_) => false,
    }
}

fn logical_plan_touches_table(plan: &LogicalPlan, target_root: PageId) -> bool {
    match plan {
        LogicalPlan::Select(sel) => {
            table_source_touches_table(&sel.from_source, &sel.schema, target_root)
                || sel.joins.iter().any(|j| {
                    table_source_touches_table(&j.table.source, &j.table.schema, target_root)
                })
                || sel
                    .subqueries
                    .iter()
                    .any(|sub| logical_plan_touches_table(&sub.plan, target_root))
        }
        LogicalPlan::ConstantSelect(cs) => cs
            .subqueries
            .iter()
            .any(|sub| logical_plan_touches_table(&sub.plan, target_root)),
        LogicalPlan::CompoundSelect(comp) => {
            logical_plan_touches_table(&comp.left, target_root)
                || logical_plan_touches_table(&comp.right, target_root)
        }
        LogicalPlan::WithQuery(wq) => {
            wq.ctes
                .iter()
                .any(|cte| logical_plan_touches_table(&cte.query, target_root))
                || logical_plan_touches_table(&wq.body, target_root)
        }
        _ => false,
    }
}

fn logical_plan_output_columns(plan: &LogicalPlan) -> Vec<ColumnSchema> {
    match plan {
        LogicalPlan::Select(sel) => sel
            .projections
            .iter()
            .map(|p| infer_projected_column_schema(p, &sel.output_columns))
            .collect(),
        LogicalPlan::ConstantSelect(cs) => cs
            .projections
            .iter()
            .map(|p| infer_projected_column_schema(p, &[]))
            .collect(),
        LogicalPlan::CompoundSelect(comp) => logical_plan_output_columns(&comp.left),
        LogicalPlan::WithQuery(wq) => logical_plan_output_columns(&wq.body),
        _ => Vec::new(),
    }
}

fn validate_compound_order_by(
    order_by: &[OrderByItem],
    output_columns: &[ProjectedColumn],
) -> Result<(), PlanError> {
    for item in order_by {
        let mut inner = &item.expr;
        while let Expr::Collate { expr, .. } = inner {
            inner = expr;
        }
        match inner {
            Expr::Literal(Literal::Integer(pos)) => {
                if *pos < 1
                    || usize::try_from(*pos)
                        .ok()
                        .is_none_or(|p| p > output_columns.len())
                {
                    return Err(PlanError::InvalidQuery(format!(
                        "1st ORDER BY term out of range - should be between 1 and {}",
                        output_columns.len()
                    )));
                }
            }
            Expr::Column { table: None, name } => {
                if !output_columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(name))
                {
                    return Err(PlanError::UnknownColumn {
                        table: String::new(),
                        column: name.clone(),
                    });
                }
            }
            Expr::Column {
                table: Some(q),
                name,
            } => {
                return Err(PlanError::UnknownColumn {
                    table: q.clone(),
                    column: name.clone(),
                });
            }
            _ => {
                return Err(PlanError::InvalidQuery(
                    "compound ORDER BY terms must be column names or 1-based column positions"
                        .to_owned(),
                ));
            }
        }
    }
    Ok(())
}

fn count_table_refs_in_select(stmt: &SelectStatement, target: &str) -> usize {
    let mut count = 0;
    if let Some(ref from_ref) = stmt.from {
        count += count_table_refs_in_table_ref(from_ref, target);
    }
    for j in &stmt.joins {
        count += count_table_refs_in_table_ref(&j.table, target);
        if let Some(ref on) = j.on {
            count += count_table_refs_in_expr(on, target);
        }
    }
    for col in &stmt.columns {
        if let SelectItem::Expr { expr, .. } = col {
            count += count_table_refs_in_expr(expr, target);
        }
    }
    if let Some(ref f) = stmt.filter {
        count += count_table_refs_in_expr(f, target);
    }
    count
}

fn count_table_refs_in_table_ref(table_ref: &TableRef, target: &str) -> usize {
    match table_ref {
        TableRef::Rows { .. } => 0,
        TableRef::Table { name, .. } => usize::from(name.eq_ignore_ascii_case(target)),
        TableRef::Subquery { query, .. } => count_table_refs_in_query(query, target),
    }
}

fn count_table_refs_in_query(query: &QueryExpr, target: &str) -> usize {
    let mut count = 0;
    if let Some(ref w) = query.with {
        for cte in &w.ctes {
            count += count_table_refs_in_query(&cte.query, target);
        }
    }
    count + count_table_refs_in_body(&query.body, target)
}

fn count_table_refs_in_body(body: &QueryBody, target: &str) -> usize {
    match body {
        QueryBody::Select(s) => count_table_refs_in_select(s, target),
        QueryBody::Compound { left, right, .. } => {
            count_table_refs_in_body(left, target) + count_table_refs_in_select(right, target)
        }
    }
}

fn count_table_refs_in_expr(expr: &Expr, target: &str) -> usize {
    let mut count = 0usize;
    visit_expr(expr, &mut |e| match e {
        Expr::InSubquery { query, .. }
        | Expr::Exists { query, .. }
        | Expr::ScalarSubquery(query) => {
            count += count_table_refs_in_query(query, target);
        }
        _ => {}
    });
    count
}

fn plan_has_aggregates(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Select(s) => !s.aggregates.is_empty(),
        _ => false,
    }
}

fn format_ordinal(n: usize) -> String {
    let suffix = match (n % 10, n % 100) {
        (1, 11) | (2, 12) | (3, 13) => "th",
        (1, _) => "st",
        (2, _) => "nd",
        (3, _) => "rd",
        _ => "th",
    };
    format!("{n}{suffix}")
}

fn extract_group_by_ordinal(expr: &Expr) -> (Vec<String>, Option<i64>) {
    let mut collations = Vec::new();
    let mut inner = expr;
    while let Expr::Collate {
        expr: next,
        collation,
    } = inner
    {
        collations.push(collation.clone());
        inner = next;
    }
    let pos = match inner {
        Expr::Literal(Literal::Integer(n)) => Some(*n),
        Expr::Unary {
            op: UnaryOp::Negate,
            expr: neg_inner,
        } => {
            if let Expr::Literal(Literal::Integer(n)) = neg_inner.as_ref() {
                Some(n.checked_neg().unwrap_or(i64::MIN))
            } else {
                None
            }
        }
        _ => None,
    };
    (collations, pos)
}

fn resolve_and_validate_group_by_expr(
    gb: &mut Expr,
    term_index: usize,
    output_columns: &[BoundColumn],
    projections: &[ProjectedColumn],
    dummy_aggs: &mut Vec<Expr>,
    mut sq_ctx: Option<&mut SubqueryPlanCtx<'_>>,
) -> Result<(), PlanError> {
    let (collations, ordinal) = extract_group_by_ordinal(gb);
    if let Some(pos) = ordinal {
        let Some(one_based) = usize::try_from(pos)
            .ok()
            .filter(|&p| p >= 1 && p <= projections.len())
        else {
            return Err(PlanError::InvalidQuery(format!(
                "{} GROUP BY term out of range - should be between 1 and {}",
                format_ordinal(term_index),
                projections.len()
            )));
        };
        let mut resolved = projections[one_based - 1].expr.clone();
        for collation in collations.into_iter().rev() {
            resolved = Expr::Collate {
                expr: Box::new(resolved),
                collation,
            };
        }
        validate_select_expr(
            &resolved,
            output_columns,
            &[],
            false,
            dummy_aggs,
            sq_ctx.as_deref_mut(),
        )?;
        *gb = resolved;
        return Ok(());
    }
    if let Expr::Column { table: None, name } = gb {
        let in_tables = output_columns
            .iter()
            .any(|c| c.column.name.eq_ignore_ascii_case(name));
        if !in_tables
            && let Some(proj) = projections
                .iter()
                .find(|p| p.name.eq_ignore_ascii_case(name))
        {
            validate_select_expr(
                &proj.expr,
                output_columns,
                &[],
                false,
                dummy_aggs,
                sq_ctx.as_deref_mut(),
            )?;
            *gb = proj.expr.clone();
            return Ok(());
        }
    }
    validate_select_expr(gb, output_columns, &[], false, dummy_aggs, sq_ctx)
}

fn expand_select_items(
    items: Vec<SelectItem>,
    seen_qualifiers: &[String],
    output_columns: &[BoundColumn],
    aggregates: &mut Vec<Expr>,
    mut windows: Option<&mut Vec<Expr>>,
    mut sq_ctx: Option<&mut SubqueryPlanCtx<'_>>,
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
                validate_select_expr_with_windows(
                    &expr,
                    output_columns,
                    &[],
                    true,
                    aggregates,
                    windows.as_deref_mut(),
                    sq_ctx.as_deref_mut(),
                )?;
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
        default_expr: None,
        default_sql: None,
        collation: sqlite_types::Collation::Binary,
        generated: None,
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
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        strict: false,
        without_rowid: false,
        autoincrement: false,
        without_rowid_layout: None,
        gen_eval_order: Vec::new(),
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
        let has_explicit_rowid = target.column_mapping.contains(&usize::MAX);
        let slot_len = target.schema.columns.len() + usize::from(has_explicit_rowid);
        let mut slot_exprs = vec![None; slot_len];
        for (&col_idx, expr) in target.column_mapping.iter().zip(row_exprs) {
            ensure_no_column_refs(&expr)?;
            if col_idx == usize::MAX {
                slot_exprs[target.schema.columns.len()] = Some(expr);
            } else {
                slot_exprs[col_idx] = Some(expr);
            }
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
        None => Ok((0..schema.columns.len())
            .filter(|&i| !schema.columns[i].is_generated())
            .collect()),
        Some(cols) => {
            let mut indices = Vec::with_capacity(cols.len());
            for name in cols {
                let idx = if let Some(idx) = schema.column_index(name) {
                    idx
                } else if !schema.without_rowid
                    && (name.eq_ignore_ascii_case("rowid")
                        || name.eq_ignore_ascii_case("_rowid_")
                        || name.eq_ignore_ascii_case("oid"))
                {
                    schema.rowid_alias_index().unwrap_or(usize::MAX)
                } else {
                    return Err(PlanError::UnknownColumn {
                        table: schema.name.clone(),
                        column: name.clone(),
                    });
                };
                if idx != usize::MAX && schema.columns[idx].is_generated() {
                    return Err(PlanError::InvalidQuery(format!(
                        "cannot INSERT into generated column \"{}\"",
                        schema.columns[idx].name
                    )));
                }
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
        Expr::Raise(_) if !crate::execution::executor::trigger_in_body() => Err(
            PlanError::InvalidQuery("RAISE() may only be used within a trigger-program".to_owned()),
        ),
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Raise(_) => Ok(()),
        Expr::Column { table, name } => {
            let full = match table {
                Some(t) => format!("{t}.{name}"),
                None => name.clone(),
            };
            Err(PlanError::ColumnNotAllowedInValues(full))
        }
        Expr::Function {
            name, args, filter, ..
        } => {
            for arg in args {
                ensure_no_column_refs(arg)?;
            }
            if let Some(pred) = filter {
                ensure_no_column_refs(pred)?;
            }
            if is_aggregate_function_name(name, args.len()) {
                return Err(PlanError::AggregateNotAllowed(format!(
                    "aggregate function {name} is not allowed here"
                )));
            }
            Ok(())
        }
        Expr::Window(call) => Err(PlanError::AggregateNotAllowed(format!(
            "window function {} is not allowed here",
            call.name
        ))),
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } | Expr::Cast { expr, .. } => {
            ensure_no_column_refs(expr)
        }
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
        Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::ScalarSubquery(_) => Err(
            PlanError::InvalidQuery("subqueries are not allowed in this clause".to_owned()),
        ),
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op) = operand {
                ensure_no_column_refs(op)?;
            }
            for (w, t) in when_clauses {
                ensure_no_column_refs(w)?;
                ensure_no_column_refs(t)?;
            }
            if let Some(el) = else_clause {
                ensure_no_column_refs(el)?;
            }
            Ok(())
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            ensure_no_column_refs(expr)?;
            ensure_no_column_refs(pattern)?;
            if let Some(esc) = escape {
                ensure_no_column_refs(esc)?;
            }
            Ok(())
        }
        Expr::RowValue(items) => {
            for item in items {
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
    catalog: &Catalog,
    subqueries: &mut Vec<LogicalSubquery>,
) -> Result<(), PlanError> {
    let cols = BoundColumn::from_table(&schema.name, schema);
    let mut aggs = Vec::new();
    let mut dummy_outer = false;
    let mut sq_ctx = SubqueryPlanCtx {
        catalog,
        ctes: &[],
        outer_scopes: Vec::new(),
        rowid_qualifiers: if schema.without_rowid {
            Vec::new()
        } else {
            vec![schema.name.clone()]
        },
        subqueries,
        used_outer: &mut dummy_outer,
    };
    validate_select_expr(
        expr,
        &cols,
        projection_aliases,
        false,
        &mut aggs,
        Some(&mut sq_ctx),
    )
}

#[allow(clippy::too_many_lines)]
fn validate_select_expr(
    expr: &Expr,
    columns: &[BoundColumn],
    projection_aliases: &[&str],
    allow_aggregates: bool,
    aggregates: &mut Vec<Expr>,
    sq_ctx: Option<&mut SubqueryPlanCtx<'_>>,
) -> Result<(), PlanError> {
    validate_select_expr_with_windows(
        expr,
        columns,
        projection_aliases,
        allow_aggregates,
        aggregates,
        None,
        sq_ctx,
    )
}

#[allow(clippy::too_many_lines)]
fn validate_select_expr_with_windows(
    expr: &Expr,
    columns: &[BoundColumn],
    projection_aliases: &[&str],
    allow_aggregates: bool,
    aggregates: &mut Vec<Expr>,
    mut windows: Option<&mut Vec<Expr>>,
    mut sq_ctx: Option<&mut SubqueryPlanCtx<'_>>,
) -> Result<(), PlanError> {
    if let Expr::Collate { collation, .. } = expr {
        parse_collation_name(Some(collation), Collation::Binary)
            .map_err(|err| PlanError::InvalidQuery(err.to_string()))?;
    }
    match expr {
        Expr::Raise(_) if !crate::execution::executor::trigger_in_body() => Err(
            PlanError::InvalidQuery("RAISE() may only be used within a trigger-program".to_owned()),
        ),
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Raise(_) => Ok(()),
        Expr::Column { table, name } => {
            let (outer_scopes, rowid_qualifiers, used_outer): (
                &[&[BoundColumn]],
                &[String],
                Option<&mut bool>,
            ) = match &mut sq_ctx {
                Some(ctx) => (
                    &ctx.outer_scopes,
                    &ctx.rowid_qualifiers,
                    Some(ctx.used_outer),
                ),
                None => (&[], &[], None),
            };
            validate_column_ref(
                table.as_deref(),
                name,
                columns,
                projection_aliases,
                outer_scopes,
                rowid_qualifiers,
                used_outer,
            )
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
            windows,
            sq_ctx,
        ),
        Expr::Window(call) => {
            let Some(win_vec) = windows else {
                return Err(PlanError::AggregateNotAllowed(format!(
                    "misuse of window function {}()",
                    call.name
                )));
            };
            validate_window_call(call, columns, allow_aggregates, aggregates, sq_ctx)?;
            if !win_vec.contains(expr) {
                win_vec.push(expr.clone());
            }
            Ok(())
        }
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } | Expr::Cast { expr, .. } => {
            validate_select_expr_with_windows(
                expr,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
                windows,
                sq_ctx,
            )
        }
        Expr::Binary { left, op, right } => {
            let is_row_cmp = matches!(
                op,
                BinaryOp::Eq
                    | BinaryOp::Neq
                    | BinaryOp::Lt
                    | BinaryOp::Lte
                    | BinaryOp::Gt
                    | BinaryOp::Gte
                    | BinaryOp::Is
                    | BinaryOp::IsNot
            );
            if is_row_cmp
                && (matches!(left.as_ref(), Expr::RowValue(_))
                    || matches!(right.as_ref(), Expr::RowValue(_)))
            {
                let mut left_len = None;
                match left.as_ref() {
                    Expr::RowValue(items) => {
                        left_len = Some(items.len());
                        for item in items {
                            validate_select_expr_with_windows(
                                item,
                                columns,
                                projection_aliases,
                                allow_aggregates,
                                aggregates,
                                windows.as_deref_mut(),
                                sq_ctx.as_deref_mut(),
                            )?;
                        }
                    }
                    Expr::ScalarSubquery(query) => {
                        let Some(ctx) = sq_ctx.as_deref_mut() else {
                            return Err(PlanError::InvalidConstraint(
                                "subqueries are not allowed in CHECK constraints".to_owned(),
                            ));
                        };
                        plan_expression_subquery(query, columns, false, ctx)?;
                    }
                    _ => {
                        left_len = Some(1);
                        validate_select_expr_with_windows(
                            left,
                            columns,
                            projection_aliases,
                            allow_aggregates,
                            aggregates,
                            windows.as_deref_mut(),
                            sq_ctx.as_deref_mut(),
                        )?;
                    }
                }
                let mut right_len = None;
                match right.as_ref() {
                    Expr::RowValue(items) => {
                        right_len = Some(items.len());
                        for item in items {
                            validate_select_expr_with_windows(
                                item,
                                columns,
                                projection_aliases,
                                allow_aggregates,
                                aggregates,
                                windows.as_deref_mut(),
                                sq_ctx.as_deref_mut(),
                            )?;
                        }
                    }
                    Expr::ScalarSubquery(query) => {
                        let Some(ctx) = sq_ctx else {
                            return Err(PlanError::InvalidConstraint(
                                "subqueries are not allowed in CHECK constraints".to_owned(),
                            ));
                        };
                        plan_expression_subquery(query, columns, false, ctx)?;
                    }
                    _ => {
                        right_len = Some(1);
                        validate_select_expr_with_windows(
                            right,
                            columns,
                            projection_aliases,
                            allow_aggregates,
                            aggregates,
                            windows,
                            sq_ctx,
                        )?;
                    }
                }
                if let (Some(l), Some(r)) = (left_len, right_len)
                    && l != r
                {
                    return Err(PlanError::InvalidQuery(format!(
                        "row value misused: left has {l} columns, right has {r}"
                    )));
                }
                return Ok(());
            }
            validate_select_expr_with_windows(
                left,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
                windows.as_deref_mut(),
                sq_ctx.as_deref_mut(),
            )?;
            validate_select_expr_with_windows(
                right,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
                windows,
                sq_ctx,
            )
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            if matches!(expr.as_ref(), Expr::RowValue(_))
                || matches!(low.as_ref(), Expr::RowValue(_))
                || matches!(high.as_ref(), Expr::RowValue(_))
            {
                let mut widths = Vec::with_capacity(3);
                for operand in [expr.as_ref(), low.as_ref(), high.as_ref()] {
                    match operand {
                        Expr::RowValue(items) => {
                            widths.push(items.len());
                            for item in items {
                                validate_select_expr_with_windows(
                                    item,
                                    columns,
                                    projection_aliases,
                                    allow_aggregates,
                                    aggregates,
                                    windows.as_deref_mut(),
                                    sq_ctx.as_deref_mut(),
                                )?;
                            }
                        }
                        Expr::ScalarSubquery(query) => {
                            let Some(ctx) = sq_ctx.as_deref_mut() else {
                                return Err(PlanError::InvalidConstraint(
                                    "subqueries are not allowed in CHECK constraints".to_owned(),
                                ));
                            };
                            plan_expression_subquery(query, columns, false, ctx)?;
                        }
                        other => {
                            widths.push(1);
                            validate_select_expr_with_windows(
                                other,
                                columns,
                                projection_aliases,
                                allow_aggregates,
                                aggregates,
                                windows.as_deref_mut(),
                                sq_ctx.as_deref_mut(),
                            )?;
                        }
                    }
                }
                if widths.windows(2).any(|w| w[0] != w[1]) {
                    return Err(PlanError::InvalidQuery(
                        "row value misused: BETWEEN operands must have the same number of columns"
                            .to_owned(),
                    ));
                }
                return Ok(());
            }
            validate_select_expr_with_windows(
                expr,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
                windows.as_deref_mut(),
                sq_ctx.as_deref_mut(),
            )?;
            validate_select_expr_with_windows(
                low,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
                windows.as_deref_mut(),
                sq_ctx.as_deref_mut(),
            )?;
            validate_select_expr_with_windows(
                high,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
                windows,
                sq_ctx,
            )
        }
        Expr::InList { expr, list, .. } => {
            if let Expr::RowValue(lhs_items) = expr.as_ref() {
                let lhs_len = lhs_items.len();
                for item in lhs_items {
                    validate_select_expr_with_windows(
                        item,
                        columns,
                        projection_aliases,
                        allow_aggregates,
                        aggregates,
                        windows.as_deref_mut(),
                        sq_ctx.as_deref_mut(),
                    )?;
                }
                for item in list {
                    match item {
                        Expr::RowValue(rhs_items) => {
                            if rhs_items.len() != lhs_len {
                                return Err(PlanError::InvalidQuery(format!(
                                    "sub-select returns {} columns - expected {lhs_len}",
                                    rhs_items.len()
                                )));
                            }
                            for r in rhs_items {
                                validate_select_expr_with_windows(
                                    r,
                                    columns,
                                    projection_aliases,
                                    allow_aggregates,
                                    aggregates,
                                    windows.as_deref_mut(),
                                    sq_ctx.as_deref_mut(),
                                )?;
                            }
                        }
                        Expr::ScalarSubquery(query) => {
                            let Some(ctx) = sq_ctx.as_deref_mut() else {
                                return Err(PlanError::InvalidConstraint(
                                    "subqueries are not allowed in CHECK constraints".to_owned(),
                                ));
                            };
                            plan_expression_subquery(query, columns, false, ctx)?;
                        }
                        _ => {
                            return Err(PlanError::InvalidQuery(format!(
                                "sub-select returns 1 columns - expected {lhs_len}"
                            )));
                        }
                    }
                }
                return Ok(());
            }
            validate_select_expr_with_windows(
                expr,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
                windows.as_deref_mut(),
                sq_ctx.as_deref_mut(),
            )?;
            for item in list {
                validate_select_expr_with_windows(
                    item,
                    columns,
                    projection_aliases,
                    allow_aggregates,
                    aggregates,
                    windows.as_deref_mut(),
                    sq_ctx.as_deref_mut(),
                )?;
            }
            Ok(())
        }
        Expr::InSubquery { expr, query, .. } => {
            let is_row = matches!(expr.as_ref(), Expr::RowValue(_));
            if let Expr::RowValue(lhs_items) = expr.as_ref() {
                for item in lhs_items {
                    validate_select_expr_with_windows(
                        item,
                        columns,
                        projection_aliases,
                        allow_aggregates,
                        aggregates,
                        windows.as_deref_mut(),
                        sq_ctx.as_deref_mut(),
                    )?;
                }
            } else {
                validate_select_expr_with_windows(
                    expr,
                    columns,
                    projection_aliases,
                    allow_aggregates,
                    aggregates,
                    windows,
                    sq_ctx.as_deref_mut(),
                )?;
            }
            let Some(ctx) = sq_ctx else {
                return Err(PlanError::InvalidConstraint(
                    "subqueries are not allowed in CHECK constraints".to_owned(),
                ));
            };
            plan_expression_subquery(query, columns, !is_row, ctx)
        }
        Expr::Exists { query, .. } => {
            let Some(ctx) = sq_ctx else {
                return Err(PlanError::InvalidConstraint(
                    "subqueries are not allowed in CHECK constraints".to_owned(),
                ));
            };
            plan_expression_subquery(query, columns, false, ctx)
        }
        Expr::ScalarSubquery(query) => {
            let Some(ctx) = sq_ctx else {
                return Err(PlanError::InvalidConstraint(
                    "subqueries are not allowed in CHECK constraints".to_owned(),
                ));
            };
            plan_expression_subquery(query, columns, true, ctx)
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op) = operand {
                validate_select_expr_with_windows(
                    op,
                    columns,
                    projection_aliases,
                    allow_aggregates,
                    aggregates,
                    windows.as_deref_mut(),
                    sq_ctx.as_deref_mut(),
                )?;
            }
            for (w, t) in when_clauses {
                validate_select_expr_with_windows(
                    w,
                    columns,
                    projection_aliases,
                    allow_aggregates,
                    aggregates,
                    windows.as_deref_mut(),
                    sq_ctx.as_deref_mut(),
                )?;
                validate_select_expr_with_windows(
                    t,
                    columns,
                    projection_aliases,
                    allow_aggregates,
                    aggregates,
                    windows.as_deref_mut(),
                    sq_ctx.as_deref_mut(),
                )?;
            }
            if let Some(el) = else_clause {
                validate_select_expr_with_windows(
                    el,
                    columns,
                    projection_aliases,
                    allow_aggregates,
                    aggregates,
                    windows,
                    sq_ctx,
                )?;
            }
            Ok(())
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            validate_select_expr_with_windows(
                expr,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
                windows.as_deref_mut(),
                sq_ctx.as_deref_mut(),
            )?;
            validate_select_expr_with_windows(
                pattern,
                columns,
                projection_aliases,
                allow_aggregates,
                aggregates,
                windows.as_deref_mut(),
                sq_ctx.as_deref_mut(),
            )?;
            if let Some(esc) = escape {
                validate_select_expr_with_windows(
                    esc,
                    columns,
                    projection_aliases,
                    allow_aggregates,
                    aggregates,
                    windows,
                    sq_ctx,
                )?;
            }
            Ok(())
        }
        Expr::RowValue(_) => Err(PlanError::InvalidQuery("row value misused".to_owned())),
    }
}

fn plan_expression_subquery(
    query: &QueryExpr,
    current_columns: &[BoundColumn],
    require_single_column: bool,
    ctx: &mut SubqueryPlanCtx<'_>,
) -> Result<(), PlanError> {
    let mut child_outer = ctx.outer_scopes.clone();
    if !current_columns.is_empty() {
        child_outer.push(current_columns);
    }
    let mut child_used_outer = false;
    let plan = PlanBuilder::plan_query_expr(
        query.clone(),
        ctx.catalog,
        ctx.ctes,
        &child_outer,
        &mut child_used_outer,
    )?;
    if child_used_outer {
        *ctx.used_outer = true;
    }
    let out_cols = logical_plan_output_columns(&plan);
    if require_single_column && out_cols.len() != 1 {
        return Err(PlanError::InvalidQuery(format!(
            "subquery must return 1 column, returned {}",
            out_cols.len()
        )));
    }
    let (output_affinity, output_collation) = out_cols
        .first()
        .map_or((Affinity::Blob, Collation::Binary), |c| {
            (c.affinity, c.collation)
        });
    if !ctx.subqueries.iter().any(|s| &s.ast == query) {
        ctx.subqueries.push(LogicalSubquery {
            ast: query.clone(),
            plan,
            is_correlated: child_used_outer,
            output_affinity,
            output_collation,
        });
    }
    Ok(())
}

fn is_pseudo_rowid_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("rowid")
        || name.eq_ignore_ascii_case("_rowid_")
        || name.eq_ignore_ascii_case("oid")
}

/// Rewrites pseudo-rowid column references (`rowid`, `_rowid_`, `oid`) to the table's
/// `INTEGER PRIMARY KEY` alias column name when unambiguous and not shadowed by a user
/// column or projection alias.
#[allow(clippy::too_many_lines)]
fn rewrite_pseudo_rowid_aliases_expr(
    expr: &mut Expr,
    alias_map: &[(String, String, [bool; 3])],
    total_rowid_tables: usize,
    output_columns: &[BoundColumn],
    proj_aliases: &[String],
) {
    match expr {
        Expr::Column { table, name } if is_pseudo_rowid_name(name) => {
            let slot = if name.eq_ignore_ascii_case("rowid") {
                0
            } else if name.eq_ignore_ascii_case("_rowid_") {
                1
            } else {
                2
            };
            if let Some(q) = table.as_deref() {
                if let Some((_, pk_name, shadows)) = alias_map
                    .iter()
                    .find(|(qual, _, _)| qual.eq_ignore_ascii_case(q))
                    && !shadows[slot]
                {
                    name.clone_from(pk_name);
                }
            } else {
                let shadowed_by_col = output_columns
                    .iter()
                    .any(|c| c.column.name.eq_ignore_ascii_case(name));
                let shadowed_by_alias = proj_aliases.iter().any(|a| a.eq_ignore_ascii_case(name));
                if !shadowed_by_col
                    && !shadowed_by_alias
                    && total_rowid_tables == 1
                    && alias_map.len() == 1
                {
                    name.clone_from(&alias_map[0].1);
                }
            }
        }
        Expr::Unary { expr: inner, .. }
        | Expr::Collate { expr: inner, .. }
        | Expr::Cast { expr: inner, .. } => {
            rewrite_pseudo_rowid_aliases_expr(
                inner,
                alias_map,
                total_rowid_tables,
                output_columns,
                proj_aliases,
            );
        }
        Expr::Binary { left, right, .. } => {
            rewrite_pseudo_rowid_aliases_expr(
                left,
                alias_map,
                total_rowid_tables,
                output_columns,
                proj_aliases,
            );
            rewrite_pseudo_rowid_aliases_expr(
                right,
                alias_map,
                total_rowid_tables,
                output_columns,
                proj_aliases,
            );
        }
        Expr::Between {
            expr: e, low, high, ..
        } => {
            rewrite_pseudo_rowid_aliases_expr(
                e,
                alias_map,
                total_rowid_tables,
                output_columns,
                proj_aliases,
            );
            rewrite_pseudo_rowid_aliases_expr(
                low,
                alias_map,
                total_rowid_tables,
                output_columns,
                proj_aliases,
            );
            rewrite_pseudo_rowid_aliases_expr(
                high,
                alias_map,
                total_rowid_tables,
                output_columns,
                proj_aliases,
            );
        }
        Expr::InList { expr: e, list, .. } => {
            rewrite_pseudo_rowid_aliases_expr(
                e,
                alias_map,
                total_rowid_tables,
                output_columns,
                proj_aliases,
            );
            for item in list {
                rewrite_pseudo_rowid_aliases_expr(
                    item,
                    alias_map,
                    total_rowid_tables,
                    output_columns,
                    proj_aliases,
                );
            }
        }
        Expr::Function { args, filter, .. } => {
            for arg in args {
                rewrite_pseudo_rowid_aliases_expr(
                    arg,
                    alias_map,
                    total_rowid_tables,
                    output_columns,
                    proj_aliases,
                );
            }
            if let Some(f) = filter {
                rewrite_pseudo_rowid_aliases_expr(
                    f,
                    alias_map,
                    total_rowid_tables,
                    output_columns,
                    proj_aliases,
                );
            }
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op) = operand {
                rewrite_pseudo_rowid_aliases_expr(
                    op,
                    alias_map,
                    total_rowid_tables,
                    output_columns,
                    proj_aliases,
                );
            }
            for (w, t) in when_clauses {
                rewrite_pseudo_rowid_aliases_expr(
                    w,
                    alias_map,
                    total_rowid_tables,
                    output_columns,
                    proj_aliases,
                );
                rewrite_pseudo_rowid_aliases_expr(
                    t,
                    alias_map,
                    total_rowid_tables,
                    output_columns,
                    proj_aliases,
                );
            }
            if let Some(el) = else_clause {
                rewrite_pseudo_rowid_aliases_expr(
                    el,
                    alias_map,
                    total_rowid_tables,
                    output_columns,
                    proj_aliases,
                );
            }
        }
        Expr::Like {
            expr: e,
            pattern,
            escape,
            ..
        } => {
            rewrite_pseudo_rowid_aliases_expr(
                e,
                alias_map,
                total_rowid_tables,
                output_columns,
                proj_aliases,
            );
            rewrite_pseudo_rowid_aliases_expr(
                pattern,
                alias_map,
                total_rowid_tables,
                output_columns,
                proj_aliases,
            );
            if let Some(esc) = escape {
                rewrite_pseudo_rowid_aliases_expr(
                    esc,
                    alias_map,
                    total_rowid_tables,
                    output_columns,
                    proj_aliases,
                );
            }
        }
        Expr::RowValue(items) => {
            for item in items {
                rewrite_pseudo_rowid_aliases_expr(
                    item,
                    alias_map,
                    total_rowid_tables,
                    output_columns,
                    proj_aliases,
                );
            }
        }
        Expr::InSubquery { expr: e, .. } => {
            rewrite_pseudo_rowid_aliases_expr(
                e,
                alias_map,
                total_rowid_tables,
                output_columns,
                proj_aliases,
            );
        }
        _ => {}
    }
}

fn validate_column_ref(
    table: Option<&str>,
    name: &str,
    columns: &[BoundColumn],
    projection_aliases: &[&str],
    outer_scopes: &[&[BoundColumn]],
    rowid_qualifiers: &[String],
    used_outer: Option<&mut bool>,
) -> Result<(), PlanError> {
    if let Some(qualifier) = table {
        let qual_exists = columns
            .iter()
            .any(|c| c.qualifier.eq_ignore_ascii_case(qualifier));
        if qual_exists {
            let has_col = columns.iter().any(|c| {
                c.qualifier.eq_ignore_ascii_case(qualifier)
                    && c.column.name.eq_ignore_ascii_case(name)
            });
            if has_col
                || (is_pseudo_rowid_name(name)
                    && rowid_qualifiers
                        .iter()
                        .any(|rq| rq.eq_ignore_ascii_case(qualifier)))
            {
                return Ok(());
            }
            return Err(PlanError::UnknownColumn {
                table: qualifier.to_owned(),
                column: name.to_owned(),
            });
        }
        for scope in outer_scopes.iter().rev() {
            if scope
                .iter()
                .any(|c| c.qualifier.eq_ignore_ascii_case(qualifier))
            {
                let has_col = scope.iter().any(|c| {
                    c.qualifier.eq_ignore_ascii_case(qualifier)
                        && c.column.name.eq_ignore_ascii_case(name)
                });
                if has_col {
                    if let Some(flag) = used_outer {
                        *flag = true;
                    }
                    return Ok(());
                }
                return Err(PlanError::UnknownColumn {
                    table: qualifier.to_owned(),
                    column: name.to_owned(),
                });
            }
        }
        let expected: Vec<&str> = columns.iter().map(|c| c.qualifier.as_str()).collect();
        Err(PlanError::UnknownTableQualifier {
            qualifier: qualifier.to_owned(),
            expected: expected.join(", "),
        })
    } else {
        let in_aliases = projection_aliases
            .iter()
            .any(|alias| alias.eq_ignore_ascii_case(name));
        let matches_count = columns
            .iter()
            .filter(|c| c.column.name.eq_ignore_ascii_case(name))
            .count();
        if matches_count > 1 {
            return Err(PlanError::AmbiguousColumn(name.to_owned()));
        }
        if matches_count == 1 || in_aliases {
            return Ok(());
        }
        if is_pseudo_rowid_name(name) && rowid_qualifiers.len() == 1 {
            return Ok(());
        }
        for scope in outer_scopes.iter().rev() {
            let outer_matches = scope
                .iter()
                .filter(|c| c.column.name.eq_ignore_ascii_case(name))
                .count();
            if outer_matches > 1 {
                return Err(PlanError::AmbiguousColumn(name.to_owned()));
            }
            if outer_matches == 1 {
                if let Some(flag) = used_outer {
                    *flag = true;
                }
                return Ok(());
            }
        }
        let table_hint = columns
            .first()
            .map_or_else(String::new, |c| c.qualifier.clone());
        Err(PlanError::UnknownColumn {
            table: table_hint,
            column: name.to_owned(),
        })
    }
}

pub(crate) fn is_aggregate_function_name(name: &str, argc: usize) -> bool {
    if let Some((body, _)) = crate::udf::lookup(name, argc) {
        return matches!(body, crate::udf::Function::Aggregate(_));
    }
    if argc > 1 && (name.eq_ignore_ascii_case("min") || name.eq_ignore_ascii_case("max")) {
        return false;
    }
    matches!(
        name.to_ascii_uppercase().as_str(),
        "COUNT"
            | "SUM"
            | "TOTAL"
            | "AVG"
            | "MIN"
            | "MAX"
            | "GROUP_CONCAT"
            | "JSON_GROUP_ARRAY"
            | "JSON_GROUP_OBJECT"
    )
}

#[allow(clippy::too_many_arguments)]
fn validate_function_expr(
    full_expr: &Expr,
    name: &str,
    args: &[Expr],
    wildcard: bool,
    columns: &[BoundColumn],
    allow_aggregates: bool,
    aggregates: &mut Vec<Expr>,
    mut windows: Option<&mut Vec<Expr>>,
    mut sq_ctx: Option<&mut SubqueryPlanCtx<'_>>,
) -> Result<(), PlanError> {
    let upper = name.to_ascii_uppercase();
    let filter = match full_expr {
        Expr::Function { filter, .. } => filter.as_deref(),
        _ => None,
    };
    let distinct = matches!(full_expr, Expr::Function { distinct: true, .. });

    if is_aggregate_function_name(&upper, args.len()) {
        if !allow_aggregates {
            return Err(PlanError::AggregateNotAllowed(format!(
                "{upper} is not allowed in this clause or nested inside an aggregate"
            )));
        }
        if crate::udf::lookup(name, args.len()).is_some() {
            if distinct && args.len() != 1 {
                return Err(PlanError::InvalidFunctionArgs {
                    name: name.into(),
                    message: "DISTINCT aggregates require one argument".into(),
                });
            }
        } else if wildcard {
            if upper != "COUNT" {
                return Err(PlanError::InvalidFunctionArgs {
                    name: name.to_owned(),
                    message: "'*' is only valid with COUNT(*)".to_owned(),
                });
            }
        } else if upper == "JSON_GROUP_OBJECT" {
            if args.len() != 2 || distinct {
                return Err(PlanError::InvalidFunctionArgs {
                    name: name.into(),
                    message: "expected two arguments without DISTINCT".into(),
                });
            }
        } else if upper == "GROUP_CONCAT" {
            if !(1..=2).contains(&args.len()) {
                return Err(PlanError::InvalidFunctionArgs {
                    name: name.to_owned(),
                    message: format!("expected 1 or 2 arguments, found {}", args.len()),
                });
            }
            if distinct && args.len() != 1 {
                return Err(PlanError::InvalidFunctionArgs {
                    name: name.to_owned(),
                    message: "DISTINCT aggregates must have exactly 1 argument".to_owned(),
                });
            }
        } else if args.len() != 1 {
            return Err(PlanError::InvalidFunctionArgs {
                name: name.to_owned(),
                message: format!("expected 1 argument, found {}", args.len()),
            });
        }
        for arg in args {
            validate_select_expr(arg, columns, &[], false, aggregates, sq_ctx.as_deref_mut())?;
        }
        if let Some(pred) = filter {
            validate_select_expr(pred, columns, &[], false, aggregates, sq_ctx)?;
        }
        if !aggregates.contains(full_expr) {
            aggregates.push(full_expr.clone());
        }
        return Ok(());
    }

    validate_scalar_function_signature(name, &upper, args.len(), wildcard, distinct, filter)?;
    for arg in args {
        validate_select_expr_with_windows(
            arg,
            columns,
            projection_aliases_empty(),
            allow_aggregates,
            aggregates,
            windows.as_deref_mut(),
            sq_ctx.as_deref_mut(),
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn validate_window_call(
    call: &WindowCall,
    columns: &[BoundColumn],
    allow_aggregates: bool,
    aggregates: &mut Vec<Expr>,
    mut sq_ctx: Option<&mut SubqueryPlanCtx<'_>>,
) -> Result<(), PlanError> {
    let upper = call.name.to_ascii_uppercase();
    if crate::udf::lookup(&call.name, call.args.len()).is_some() {
        return Err(PlanError::InvalidFunctionArgs {
            name: call.name.clone(),
            message: "custom window functions are unsupported".into(),
        });
    }
    if call.distinct {
        return Err(PlanError::InvalidFunctionArgs {
            name: call.name.clone(),
            message: "DISTINCT is not supported for window functions".to_owned(),
        });
    }
    if is_aggregate_function_name(&upper, call.args.len()) {
        if call.wildcard {
            if upper != "COUNT" {
                return Err(PlanError::InvalidFunctionArgs {
                    name: call.name.clone(),
                    message: "'*' is only valid with COUNT(*)".to_owned(),
                });
            }
        } else if upper == "GROUP_CONCAT" {
            if !(1..=2).contains(&call.args.len()) {
                return Err(PlanError::InvalidFunctionArgs {
                    name: call.name.clone(),
                    message: format!("expected 1 or 2 arguments, found {}", call.args.len()),
                });
            }
        } else if call.args.len() != 1 {
            return Err(PlanError::InvalidFunctionArgs {
                name: call.name.clone(),
                message: format!("expected 1 argument, found {}", call.args.len()),
            });
        }
        for arg in &call.args {
            validate_select_expr(
                arg,
                columns,
                &[],
                allow_aggregates,
                aggregates,
                sq_ctx.as_deref_mut(),
            )?;
        }
        if let Some(pred) = &call.filter {
            validate_select_expr(
                pred,
                columns,
                &[],
                allow_aggregates,
                aggregates,
                sq_ctx.as_deref_mut(),
            )?;
        }
    } else {
        if call.filter.is_some() {
            return Err(PlanError::InvalidFunctionArgs {
                name: call.name.clone(),
                message: "FILTER clause may only be used with aggregate window functions"
                    .to_owned(),
            });
        }
        if call.wildcard {
            return Err(PlanError::InvalidFunctionArgs {
                name: call.name.clone(),
                message: "'*' is only valid with COUNT(*)".to_owned(),
            });
        }
        let valid_arity = match upper.as_str() {
            "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "PERCENT_RANK" | "CUME_DIST" => {
                call.args.is_empty()
            }
            "NTILE" | "FIRST_VALUE" | "LAST_VALUE" => call.args.len() == 1,
            "LAG" | "LEAD" => (1..=3).contains(&call.args.len()),
            "NTH_VALUE" => call.args.len() == 2,
            _ => {
                return Err(PlanError::InvalidFunctionArgs {
                    name: call.name.clone(),
                    message: format!("{}() may not be used as a window function", call.name),
                });
            }
        };
        if !valid_arity {
            return Err(PlanError::InvalidFunctionArgs {
                name: call.name.clone(),
                message: format!("wrong number of arguments to function {}()", call.name),
            });
        }
        for arg in &call.args {
            validate_select_expr(
                arg,
                columns,
                &[],
                allow_aggregates,
                aggregates,
                sq_ctx.as_deref_mut(),
            )?;
        }
    }

    if let WindowRef::Inline(spec) = &call.over {
        validate_window_spec_exprs(spec, columns, allow_aggregates, aggregates, sq_ctx)?;
    }
    Ok(())
}

fn validate_window_spec_exprs(
    spec: &WindowSpec,
    columns: &[BoundColumn],
    allow_aggregates: bool,
    aggregates: &mut Vec<Expr>,
    mut sq_ctx: Option<&mut SubqueryPlanCtx<'_>>,
) -> Result<(), PlanError> {
    for expr in &spec.partition_by {
        validate_select_expr(
            expr,
            columns,
            &[],
            allow_aggregates,
            aggregates,
            sq_ctx.as_deref_mut(),
        )?;
    }
    for item in &spec.order_by {
        validate_select_expr(
            &item.expr,
            columns,
            &[],
            allow_aggregates,
            aggregates,
            sq_ctx.as_deref_mut(),
        )?;
    }
    if let Some(frame) = &spec.frame {
        for bound in [&frame.start, &frame.end] {
            if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) = bound {
                ensure_no_column_refs(e)?;
                validate_select_expr(e, &[], &[], false, aggregates, sq_ctx.as_deref_mut())?;
            }
        }
    }
    Ok(())
}

fn resolve_named_windows(
    defs: &[NamedWindowDef],
    columns: &[BoundColumn],
    allow_aggregates: bool,
    aggregates: &mut Vec<Expr>,
    mut sq_ctx: Option<&mut SubqueryPlanCtx<'_>>,
) -> Result<Vec<NamedWindowDef>, PlanError> {
    let mut seen_names: Vec<&str> = Vec::with_capacity(defs.len());
    for def in defs {
        if seen_names.iter().any(|n| n.eq_ignore_ascii_case(&def.name)) {
            return Err(PlanError::InvalidQuery(format!(
                "window {} already defined",
                def.name
            )));
        }
        seen_names.push(def.name.as_str());
        validate_window_spec_exprs(
            &def.spec,
            columns,
            allow_aggregates,
            aggregates,
            sq_ctx.as_deref_mut(),
        )?;
    }

    let mut resolved: Vec<Option<WindowSpec>> = vec![None; defs.len()];
    for idx in 0..defs.len() {
        let mut visiting = vec![false; defs.len()];
        let spec = resolve_named_window_at(idx, defs, &mut resolved, &mut visiting)?;
        validate_resolved_window_frame(&spec)?;
    }

    Ok(defs
        .iter()
        .zip(resolved)
        .map(|(def, spec)| NamedWindowDef {
            name: def.name.clone(),
            spec: spec.unwrap_or_else(|| def.spec.clone()),
        })
        .collect())
}

fn resolve_named_window_at(
    idx: usize,
    defs: &[NamedWindowDef],
    resolved: &mut [Option<WindowSpec>],
    visiting: &mut [bool],
) -> Result<WindowSpec, PlanError> {
    if let Some(spec) = &resolved[idx] {
        return Ok(spec.clone());
    }
    if visiting[idx] {
        return Err(PlanError::InvalidQuery(format!(
            "cyclic window definition involving {}",
            defs[idx].name
        )));
    }
    visiting[idx] = true;
    let raw = &defs[idx].spec;
    let out = if let Some(base_name) = &raw.base_window {
        let Some(base_idx) = defs
            .iter()
            .position(|d| d.name.eq_ignore_ascii_case(base_name))
        else {
            return Err(PlanError::InvalidQuery(format!(
                "no such window: {base_name}"
            )));
        };
        let base_spec = resolve_named_window_at(base_idx, defs, resolved, visiting)?;
        merge_derived_window_spec(base_name, &base_spec, raw)?
    } else {
        raw.clone()
    };
    visiting[idx] = false;
    resolved[idx] = Some(out.clone());
    Ok(out)
}

fn merge_derived_window_spec(
    base_name: &str,
    base: &WindowSpec,
    derived: &WindowSpec,
) -> Result<WindowSpec, PlanError> {
    if base.frame.is_some() {
        return Err(PlanError::InvalidQuery(format!(
            "cannot override frame of window {base_name}"
        )));
    }
    if !derived.partition_by.is_empty() {
        return Err(PlanError::InvalidQuery(format!(
            "cannot override PARTITION BY of window {base_name}"
        )));
    }
    if !base.order_by.is_empty() && !derived.order_by.is_empty() {
        return Err(PlanError::InvalidQuery(format!(
            "cannot override ORDER BY of window {base_name}"
        )));
    }
    Ok(WindowSpec {
        base_window: None,
        partition_by: base.partition_by.clone(),
        order_by: if derived.order_by.is_empty() {
            base.order_by.clone()
        } else {
            derived.order_by.clone()
        },
        frame: derived.frame.clone(),
    })
}

fn resolve_planned_windows(
    window_exprs: Vec<Expr>,
    named_windows: &[NamedWindowDef],
) -> Result<Vec<PlannedWindow>, PlanError> {
    let mut out = Vec::with_capacity(window_exprs.len());
    for expr in window_exprs {
        let Expr::Window(ref call) = expr else {
            continue;
        };
        let spec = match &call.over {
            WindowRef::Named(name) => {
                let Some(found) = named_windows
                    .iter()
                    .find(|d| d.name.eq_ignore_ascii_case(name))
                else {
                    return Err(PlanError::InvalidQuery(format!("no such window: {name}")));
                };
                found.spec.clone()
            }
            WindowRef::Inline(inline) => {
                if let Some(base_name) = &inline.base_window {
                    let Some(found) = named_windows
                        .iter()
                        .find(|d| d.name.eq_ignore_ascii_case(base_name))
                    else {
                        return Err(PlanError::InvalidQuery(format!(
                            "no such window: {base_name}"
                        )));
                    };
                    merge_derived_window_spec(base_name, &found.spec, inline)?
                } else {
                    inline.clone()
                }
            }
        };
        validate_resolved_window_frame(&spec)?;
        out.push(PlannedWindow { expr, spec });
    }
    Ok(out)
}

fn validate_resolved_window_frame(spec: &WindowSpec) -> Result<(), PlanError> {
    let Some(frame) = &spec.frame else {
        return Ok(());
    };
    validate_frame_bounds(frame)?;
    if frame.units == WindowFrameUnits::Range
        && (matches!(
            frame.start,
            WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
        ) || matches!(
            frame.end,
            WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
        ))
        && spec.order_by.len() != 1
    {
        return Err(PlanError::InvalidQuery(
            "RANGE with offset PRECEDING/FOLLOWING requires one ORDER BY expression".to_owned(),
        ));
    }
    Ok(())
}

fn validate_frame_bounds(frame: &WindowFrame) -> Result<(), PlanError> {
    if matches!(frame.start, WindowFrameBound::UnboundedFollowing) {
        return Err(PlanError::InvalidQuery(
            "frame start cannot be UNBOUNDED FOLLOWING".to_owned(),
        ));
    }
    if matches!(frame.end, WindowFrameBound::UnboundedPreceding) {
        return Err(PlanError::InvalidQuery(
            "frame end cannot be UNBOUNDED PRECEDING".to_owned(),
        ));
    }
    if matches!(frame.start, WindowFrameBound::CurrentRow)
        && matches!(frame.end, WindowFrameBound::Preceding(_))
    {
        return Err(PlanError::InvalidQuery(
            "unsupported frame specification".to_owned(),
        ));
    }
    if matches!(frame.start, WindowFrameBound::Following(_))
        && matches!(
            frame.end,
            WindowFrameBound::Preceding(_) | WindowFrameBound::CurrentRow
        )
    {
        return Err(PlanError::InvalidQuery(
            "unsupported frame specification".to_owned(),
        ));
    }
    Ok(())
}

fn validate_scalar_function_signature(
    name: &str,
    upper: &str,
    arg_count: usize,
    wildcard: bool,
    distinct: bool,
    filter: Option<&Expr>,
) -> Result<(), PlanError> {
    if wildcard {
        return Err(PlanError::InvalidFunctionArgs {
            name: name.to_owned(),
            message: "'*' is only valid with COUNT(*)".to_owned(),
        });
    }
    if distinct {
        return Err(PlanError::InvalidFunctionArgs {
            name: name.to_owned(),
            message: "DISTINCT is only supported on aggregate functions".to_owned(),
        });
    }
    if filter.is_some() {
        return Err(PlanError::InvalidFunctionArgs {
            name: name.to_owned(),
            message: "FILTER clause is only supported on aggregate functions".to_owned(),
        });
    }

    if crate::udf::lookup(name, arg_count).is_some() {
        return Ok(());
    }
    let valid_arity = if let Some((min, max)) =
        crate::execution::datetime::datetime_function_arity(upper)
            .or_else(|| crate::execution::scalars::extra_scalar_arity(upper))
    {
        arg_count >= min && max.is_none_or(|m| arg_count <= m)
    } else {
        match upper {
            "MIN" | "MAX" => arg_count >= 2,
            "SQLITE_VERSION" => arg_count == 0,
            "QUOTE" | "SUBTYPE" => arg_count == 1,
            _ if crate::execution::json::arity(upper, arg_count) => true,
            "COALESCE" => arg_count > 0,
            "IFNULL" | "NULLIF" | "INSTR" => arg_count == 2,
            "REPLACE" => arg_count == 3,
            "ABS" | "TYPEOF" | "LENGTH" | "LOWER" | "UPPER" | "ZEROBLOB" => arg_count == 1,
            "ROUND" | "TRIM" | "LTRIM" | "RTRIM" => (1..=2).contains(&arg_count),
            "SUBSTR" | "SUBSTRING" => (2..=3).contains(&arg_count),
            "CHANGES" | "LAST_INSERT_ROWID" => arg_count == 0,
            _ => return Err(PlanError::UnsupportedFunction(name.to_owned())),
        }
    };
    if !valid_arity {
        return Err(PlanError::InvalidFunctionArgs {
            name: name.to_owned(),
            message: format!("wrong number of arguments ({arg_count}) to {name}"),
        });
    }
    Ok(())
}

fn validate_add_column_checks(
    table: &str,
    column: &ColumnDef,
    catalog: &Catalog,
) -> Result<(), PlanError> {
    if column.checks.is_empty() {
        return Ok(());
    }
    let Some(tbl) = catalog
        .tables()
        .iter()
        .find(|t| t.name.eq_ignore_ascii_case(table))
    else {
        return Ok(());
    };
    let mut check_cols: Vec<BoundColumn> = tbl
        .columns
        .iter()
        .cloned()
        .map(|col| BoundColumn {
            json_value: false,
            qualifier: tbl.name.clone(),
            column: col,
        })
        .collect();
    let _ = parse_collation_name(column.collation.as_deref(), Collation::Binary)
        .map_err(|e| PlanError::InvalidConstraint(e.to_string()))?;
    check_cols.push(BoundColumn {
        json_value: false,
        qualifier: tbl.name.clone(),
        column: ColumnSchema::from_def(column.clone()),
    });
    let mut aggs = Vec::new();
    for expr in &column.checks {
        validate_check_expr(expr, &check_cols, &mut aggs)?;
    }
    Ok(())
}

fn projection_aliases_empty<'a>() -> &'a [&'a str] {
    &[]
}

fn validate_create_table_checks(
    table_name: &str,
    columns: &[ColumnDef],
    constraints: &[TableConstraint],
) -> Result<(), PlanError> {
    let mut check_cols = Vec::with_capacity(columns.len());
    for col in columns {
        let _ = parse_collation_name(col.collation.as_deref(), Collation::Binary)
            .map_err(|e| PlanError::InvalidConstraint(e.to_string()))?;
        check_cols.push(BoundColumn {
            json_value: false,
            qualifier: table_name.to_owned(),
            column: ColumnSchema::from_def(col.clone()),
        });
    }
    let mut aggs = Vec::new();
    for col in columns {
        for expr in &col.checks {
            validate_check_expr(expr, &check_cols, &mut aggs)?;
        }
    }
    for constraint in constraints {
        if let TableConstraint::Check { expr, .. } = constraint {
            validate_check_expr(expr, &check_cols, &mut aggs)?;
        }
    }
    Ok(())
}

fn validate_check_expr(
    expr: &Expr,
    columns: &[BoundColumn],
    aggs: &mut Vec<Expr>,
) -> Result<(), PlanError> {
    if contains_parameter(expr) {
        return Err(PlanError::InvalidConstraint(
            "parameters are not allowed in CHECK constraints".to_owned(),
        ));
    }
    validate_select_expr(expr, columns, &[], false, aggs, None)
}

fn contains_parameter(expr: &Expr) -> bool {
    try_visit_expr(expr, &mut |e| match e {
        Expr::Parameter { .. } => Err(()),
        Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::ScalarSubquery(_) => Ok(false),
        _ => Ok(true),
    })
    .is_err()
}

#[allow(clippy::too_many_lines)]
fn resolve_upsert_clause(
    target: &ResolvedInsertTarget,
    alias: Option<&str>,
    clause: UpsertClause,
) -> Result<PlannedUpsertClause, PlanError> {
    let conflict_target = match clause.target {
        None => None,
        Some(t) => {
            if t.columns.is_empty() {
                return Err(PlanError::InvalidUpsert(
                    "ON CONFLICT target requires at least one column".to_owned(),
                ));
            }
            if let Some(ref pred) = t.where_clause {
                validate_expr_columns(
                    pred,
                    &target.schema,
                    &[],
                    &Catalog::default(),
                    &mut Vec::new(),
                )?;
            }
            let mut resolved_cols = Vec::with_capacity(t.columns.len());
            for tc in t.columns {
                let col_idx = target.schema.column_index(&tc.name).ok_or_else(|| {
                    PlanError::UnknownColumn {
                        table: target.schema.name.clone(),
                        column: tc.name.clone(),
                    }
                })?;
                let explicit_coll = tc
                    .collation
                    .as_deref()
                    .map(|c| {
                        parse_collation_name(Some(c), Collation::Binary)
                            .map_err(|e| PlanError::InvalidUpsert(e.to_string()))
                    })
                    .transpose()?;
                resolved_cols.push((col_idx, explicit_coll));
            }
            let has_dup_target = (0..resolved_cols.len()).any(|i| {
                ((i + 1)..resolved_cols.len()).any(|j| resolved_cols[i].0 == resolved_cols[j].0)
            });
            if has_dup_target {
                return Err(PlanError::InvalidUpsert(
                    "ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint"
                        .to_owned(),
                ));
            }
            let mut target_conjuncts = Vec::new();
            if let Some(ref pred) = t.where_clause {
                let mut cur = vec![pred.clone()];
                while let Some(e) = cur.pop() {
                    if let Expr::Binary {
                        left,
                        op: BinaryOp::And,
                        right,
                    } = e
                    {
                        cur.push(*left);
                        cur.push(*right);
                    } else {
                        target_conjuncts.push(e);
                    }
                }
            }
            if resolved_cols.len() == 1
                && Some(resolved_cols[0].0) == target.rowid_alias_idx
                && resolved_cols[0]
                    .1
                    .is_none_or(|c| c == target.schema.columns[resolved_cols[0].0].collation)
            {
                Some(UpsertConflictTarget::RowidAlias)
            } else if let Some(layout) = target.schema.without_rowid_layout()
                && layout.pk_col_indices.len() == resolved_cols.len()
                && layout
                    .pk_col_indices
                    .iter()
                    .zip(layout.pk_collations.iter())
                    .all(|(&pk_col, &pk_coll)| {
                        resolved_cols.iter().any(|(col_idx, explicit_coll)| {
                            *col_idx == pk_col && explicit_coll.is_none_or(|c| c == pk_coll)
                        })
                    })
                && t.where_clause.is_none()
            {
                Some(UpsertConflictTarget::RowidAlias)
            } else if let Some((idx_pos, _)) = target.indexes.iter().enumerate().find(|(_, idx)| {
                idx.schema.unique
                    && idx.schema.columns.len() == resolved_cols.len()
                    && resolved_cols.iter().all(|(col_idx, explicit_coll)| {
                        idx.schema.columns.iter().any(|ic| {
                            ic.column_index == Some(*col_idx)
                                && explicit_coll.is_none_or(|c| c == ic.collation)
                        })
                    })
                    && match (&t.where_clause, &idx.schema.where_clause) {
                        (None | Some(_), None) => true,
                        (Some(_), Some(idx_pred)) => {
                            super::physical::expr_implies_partial_predicate(
                                &target_conjuncts,
                                idx_pred,
                            )
                        }
                        (None, Some(_)) => false,
                    }
            }) {
                Some(UpsertConflictTarget::Index(idx_pos))
            } else {
                return Err(PlanError::InvalidUpsert(
                    "ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint"
                        .to_owned(),
                ));
            }
        }
    };

    let action = match clause.action {
        UpsertAction::DoNothing => PlannedUpsertAction::DoNothing,
        UpsertAction::DoUpdate {
            assignments,
            where_clause,
        } => {
            let target_qual = alias.unwrap_or(&target.schema.name);
            let mut resolved_assignments = Vec::with_capacity(assignments.len());
            for (col_name, expr) in assignments {
                let col_idx = target.schema.column_index(&col_name).ok_or_else(|| {
                    PlanError::UnknownColumn {
                        table: target.schema.name.clone(),
                        column: col_name,
                    }
                })?;
                if target.schema.columns[col_idx].is_generated() {
                    return Err(PlanError::InvalidQuery(format!(
                        "cannot UPDATE generated column \"{}\"",
                        target.schema.columns[col_idx].name
                    )));
                }
                validate_upsert_expr(&expr, &target.schema, target_qual)?;
                resolved_assignments.push((col_idx, expr));
            }
            if let Some(ref pred) = where_clause {
                validate_upsert_expr(pred, &target.schema, target_qual)?;
            }
            PlannedUpsertAction::DoUpdate {
                assignments: resolved_assignments,
                where_clause,
            }
        }
    };

    Ok(PlannedUpsertClause {
        target: conflict_target,
        action,
    })
}

fn validate_upsert_expr(
    expr: &Expr,
    schema: &TableSchema,
    target_qual: &str,
) -> Result<(), PlanError> {
    validate_upsert_expr_inner(expr, schema, target_qual)
}

#[allow(clippy::too_many_lines)]
fn validate_upsert_expr_inner(
    expr: &Expr,
    schema: &TableSchema,
    target_qual: &str,
) -> Result<(), PlanError> {
    try_visit_expr(expr, &mut |e| match e {
        Expr::Raise(_) if !crate::execution::executor::trigger_in_body() => Err(
            PlanError::InvalidQuery("RAISE() may only be used within a trigger-program".to_owned()),
        ),
        Expr::Column { table, name } => match table.as_deref() {
            Some(q)
                if q.eq_ignore_ascii_case("excluded") || q.eq_ignore_ascii_case(target_qual) =>
            {
                if schema.column_index(name).is_some() {
                    Ok(true)
                } else {
                    Err(PlanError::UnknownColumn {
                        table: q.to_owned(),
                        column: name.clone(),
                    })
                }
            }
            Some(q) => Err(PlanError::UnknownTableQualifier {
                qualifier: q.to_owned(),
                expected: format!("{target_qual} or excluded"),
            }),
            None => {
                if schema.column_index(name).is_some() {
                    Ok(true)
                } else {
                    Err(PlanError::UnknownColumn {
                        table: schema.name.clone(),
                        column: name.clone(),
                    })
                }
            }
        },
        Expr::Window(call) => Err(PlanError::AggregateNotAllowed(format!(
            "window function {} is not allowed in DO UPDATE",
            call.name
        ))),
        Expr::Function {
            name,
            args,
            wildcard,
            distinct,
            filter,
        } => {
            if filter.is_some() {
                return Err(PlanError::AggregateNotAllowed(
                    "aggregate FILTER is not allowed in DO UPDATE".to_owned(),
                ));
            }
            if is_aggregate_function_name(name, args.len()) {
                return Err(PlanError::AggregateNotAllowed(format!(
                    "aggregate function {name} is not allowed in DO UPDATE"
                )));
            }
            let upper = name.to_ascii_uppercase();
            validate_scalar_function_signature(
                name,
                &upper,
                args.len(),
                *wildcard,
                *distinct,
                filter.as_deref(),
            )?;
            Ok(true)
        }
        Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::ScalarSubquery(_) => Err(
            PlanError::InvalidUpsert("subqueries are not allowed in DO UPDATE".to_owned()),
        ),
        _ => Ok(true),
    })
}

pub(crate) fn resolve_returning_items(
    schema: &TableSchema,
    alias: Option<&str>,
    returning: Vec<SelectItem>,
    catalog: &Catalog,
) -> Result<Vec<ProjectedColumn>, PlanError> {
    if returning.is_empty() {
        return Ok(Vec::new());
    }
    let mut check_schema = schema.clone();
    if let Some(a) = alias {
        a.clone_into(&mut check_schema.name);
    }
    for rname in ["rowid", "_rowid_", "oid"] {
        if check_schema.column_index(rname).is_none() {
            check_schema.columns.push(ColumnSchema {
                name: rname.to_owned(),
                data_type: "INTEGER".to_owned(),
                affinity: Affinity::Integer,
                collation: Collation::Binary,
                primary_key: false,
                pk_ordinal: 0,
                is_rowid_alias: false,
                not_null: false,
                unique: false,
                default_value: crate::Value::Null,
                default_expr: None,
                default_sql: None,
                generated: None,
            });
        }
    }
    let check_schema = &check_schema;
    let mut out = Vec::new();
    for item in returning {
        match item {
            SelectItem::Wildcard { table: None } => {
                for col in &schema.columns {
                    out.push(ProjectedColumn {
                        name: col.name.clone(),
                        expr: Expr::Column {
                            table: None,
                            name: col.name.clone(),
                        },
                    });
                }
            }
            SelectItem::Wildcard { table: Some(_) } => {
                return Err(PlanError::InvalidQuery(
                    "RETURNING may not use \"TABLE.*\" wildcards".to_owned(),
                ));
            }
            SelectItem::Expr { expr, alias } => {
                let mut subqueries = Vec::new();
                validate_expr_columns(&expr, check_schema, &[], catalog, &mut subqueries)?;
                if !subqueries.is_empty() {
                    return Err(PlanError::InvalidQuery(
                        "subqueries are not allowed in RETURNING".to_owned(),
                    ));
                }
                let mut has_agg = false;
                let _ = try_visit_expr(&expr, &mut |node| {
                    if let Expr::Function { name, args, .. } = node
                        && is_aggregate_function_name(name, args.len())
                    {
                        has_agg = true;
                    }
                    Ok::<bool, PlanError>(!has_agg)
                });
                if has_agg {
                    return Err(PlanError::InvalidQuery(
                        "aggregate functions are not allowed in RETURNING".to_owned(),
                    ));
                }
                let name = alias.unwrap_or_else(|| infer_projection_name(&expr));
                out.push(ProjectedColumn { name, expr });
            }
        }
    }
    Ok(out)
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
        Expr::Window(call) => {
            if call.wildcard {
                format!("{}(*)", call.name)
            } else {
                call.name.clone()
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
        | Expr::InList { .. }
        | Expr::Case { .. }
        | Expr::Cast { .. }
        | Expr::Like { .. }
        | Expr::InSubquery { .. }
        | Expr::Exists { .. }
        | Expr::ScalarSubquery(_)
        | Expr::RowValue(_)
        | Expr::Raise(_) => "expr".to_owned(),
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
                constraints,
                strict,
                without_rowid: _,
                raw_sql,
                ..
            } = crate::sql::parse_statement(
                "CREATE TABLE Items (id INTEGER PRIMARY KEY, code TEXT NOT NULL);",
            )
            .unwrap()
            else {
                unreachable!();
            };
            let _ = constraints;
            catalog
                .create_table(&mut tx, name, columns, constraints, strict, raw_sql)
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
                where_clause,
                raw_sql,
                ..
            } = crate::sql::parse_statement("CREATE UNIQUE INDEX idx_code ON items(code);")
                .unwrap()
            else {
                unreachable!();
            };
            catalog
                .create_index(
                    &mut tx,
                    name,
                    &table,
                    unique,
                    columns,
                    where_clause,
                    raw_sql,
                )
                .unwrap();
            tx.commit().unwrap();
        }

        let t3 = cache.get_or_resolve("items", None, &catalog).unwrap();
        assert!(!Arc::ptr_eq(&t1, &t3), "DDL must invalidate old Arc");
        assert_eq!(t3.indexes.len(), 1);
        assert!(t3.indexes[0].schema.unique);
    }
}
