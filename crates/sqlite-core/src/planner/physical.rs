//! Physical query planning with range scans, sort elimination, covering checks, and EXPLAIN.

use std::sync::Arc;

use sqlite_types::{Affinity, Collation, Value};

use crate::planner::join::plan_join_pipeline;
use crate::planner::{
    CompoundSelectPlan, ConstantSelectPlan, CostModel, DeletePlan, LogicalCte, LogicalPlan,
    LogicalSubquery, PlannedInsertSource, PlannedUpsertClause, PlannedWindow, ProjectedColumn,
    ResolvedInsertTarget, SelectPlan, TableBinding, TableSource, UpdatePlan, WithQueryPlan,
};
use crate::schema::{BoundColumn, ColumnSchema, DatabaseStats, IndexSchema, TableSchema};
use crate::sql::{
    BinaryOp, ColumnDef, CompoundOp, ConflictAction, Expr, IndexColumnDef, JoinType, Literal,
    OrderByItem, QueryExpr, SortDirection, TableConstraint, UnaryOp, try_visit_expr, visit_expr,
};

/// Optional pre-window grouping/aggregation specification attached to [`PhysicalOperator::Window`].
#[derive(Debug, Clone, PartialEq)]
pub struct WindowAggregateSpec {
    /// `GROUP BY` expressions.
    pub group_by: Vec<Expr>,
    /// Unique aggregate expressions to accumulate per group.
    pub aggregates: Vec<Expr>,
    /// Optional post-aggregation `HAVING` predicate.
    pub having: Option<Expr>,
}

/// Transaction-control directive emitted by [`PhysicalPlanner`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxControlOp {
    /// Start an explicit write transaction (`BEGIN`).
    Begin,
    /// Commit the active write transaction (`COMMIT`).
    Commit,
    /// Roll back the active write transaction (`ROLLBACK`).
    Rollback,
    /// Create a named savepoint (`SAVEPOINT <name>`).
    Savepoint(String),
    /// Release a named savepoint (`RELEASE [SAVEPOINT] <name>`).
    Release(String),
    /// Roll back to a named savepoint (`ROLLBACK TO [SAVEPOINT] <name>`).
    RollbackTo(String),
}

/// Equi-join key specification for [`PhysicalOperator::HashJoin`].
#[derive(Debug, Clone, PartialEq)]
pub struct HashJoinKey {
    /// Key expression evaluated against the probe (left) row.
    pub left_expr: Expr,
    /// Key expression evaluated against the build (right) row.
    pub right_expr: Expr,
    /// Declared/inferred affinity of the left key expression.
    pub left_affinity: Option<Affinity>,
    /// Declared/inferred affinity of the right key expression.
    pub right_affinity: Option<Affinity>,
    /// Resolved SQLite collation for key comparison and hashing.
    pub collation: Collation,
}

/// Range bound expression attached to an [`PhysicalOperator::IndexRangeScan`].
#[derive(Debug, Clone, PartialEq)]
pub struct RangeBoundExpr {
    /// Constant expression producing the bound value.
    pub expr: Expr,
    /// `true` for `>=` / `<=` / `BETWEEN`, `false` for `>` / `<`.
    pub inclusive: bool,
}

/// Access strategy selected for filtering target rows in `UPDATE` / `DELETE`.
#[derive(Debug, Clone, PartialEq)]
pub enum DmlAccessPlan {
    /// Point lookup on the table's `INTEGER PRIMARY KEY` rowid alias.
    RowidEq {
        /// Bind-constant expression evaluating to the target rowid.
        expr: Expr,
    },
    /// Bounded range scan over the table B-tree rowid key space.
    RowidRange {
        /// Optional inclusive/exclusive lower rowid bound.
        lower: Option<RangeBoundExpr>,
        /// Optional inclusive/exclusive upper rowid bound.
        upper: Option<RangeBoundExpr>,
    },
    /// Secondary index seek returning candidate table rowids.
    IndexSeek {
        /// Secondary index chosen for the seek.
        index: IndexSchema,
        /// Leading equality prefix expressions aligned to `index.columns`.
        eq_prefix: Vec<Expr>,
        /// Optional lower bound on the next index column after `eq_prefix`.
        range_lower: Option<RangeBoundExpr>,
        /// Optional upper bound on the next index column after `eq_prefix`.
        range_upper: Option<RangeBoundExpr>,
    },
    /// Full table B-tree streaming scan.
    TableScan,
}

/// Physical row source for `INSERT INTO`.
#[derive(Debug, Clone, PartialEq)]
pub enum PhysicalInsertSource {
    /// Pre-validated `VALUES` rows aligned to `target.schema.columns`.
    Values(Vec<Vec<Option<Expr>>>),
    /// Physical `SELECT` plan whose output is materialized before mutating.
    Select(Box<PhysicalOperator>),
}

/// Physical execution plan for `INSERT INTO` / `UPSERT`.
#[derive(Debug, Clone, PartialEq)]
pub struct PhysicalInsertPlan {
    /// Conflict resolution policy (`ABORT` by default).
    pub conflict_action: ConflictAction,
    /// Resolved target table, column mapping, and indexes.
    pub target: Arc<ResolvedInsertTarget>,
    /// Optional target table alias.
    pub alias: Option<String>,
    /// Physical row source.
    pub source: PhysicalInsertSource,
    /// Validated `ON CONFLICT` clauses.
    pub on_conflict: Vec<PlannedUpsertClause>,
    /// True if a `SELECT` source reads from the target table (Halloween protection).
    pub source_overlaps_target: bool,
    /// Resolved `RETURNING` projection columns.
    pub returning: Vec<ProjectedColumn>,
}

/// Physical execution plan passed from the planner into the query executor.
#[derive(Debug, Clone, PartialEq)]
pub enum PhysicalPlan {
    /// Create a new table and register it in `sqlite_schema`.
    CreateTableAs {
        /// Table name.
        name: String,
        /// Stored schema SQL.
        ddl: String,
        /// Source query.
        query: Option<Box<PhysicalOperator>>,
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
        /// Original `CREATE TABLE` DDL string.
        raw_sql: String,
    },
    /// Create a new index over an existing table and populate it atomically.
    CreateIndex {
        /// Whether `IF NOT EXISTS` was specified.
        if_not_exists: bool,
        /// Index name.
        name: String,
        /// Target table name.
        table: String,
        /// Whether `UNIQUE` constraint checking is enabled.
        unique: bool,
        /// Indexed column definitions.
        columns: Vec<IndexColumnDef>,
        /// Optional partial-index `WHERE` predicate.
        where_clause: Option<Expr>,
        /// Original `CREATE [UNIQUE] INDEX` DDL string.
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
        query: Box<crate::sql::QueryExpr>,
        /// Original `CREATE VIEW` DDL string.
        raw_sql: String,
    },
    /// Create a new trigger and register it in `sqlite_schema`.
    CreateTrigger(Box<crate::sql::TriggerDef>),
    /// Drop a trigger by name.
    DropTrigger {
        /// Trigger name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
    },
    /// Drop a table and dependent indexes by name, freeing all pages onto the freelist.
    DropTable {
        /// Target table name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
    },
    /// Drop an explicit index by name, freeing all pages onto the freelist.
    DropIndex {
        /// Target index name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
    },
    /// Drop a view by name from `sqlite_schema`.
    DropView {
        /// Target view name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
    },
    /// Alter an existing table schema (`RENAME TO`, `RENAME COLUMN`, `ADD COLUMN`).
    AlterTable {
        /// Target table name.
        table: String,
        /// Alteration action.
        action: crate::sql::AlterTableAction,
    },
    /// Batch-validated table + index insertion.
    TableInsert(PhysicalInsertPlan),
    /// Filtered B-tree table + index update with planned access path.
    TableUpdate {
        /// Logical update plan (schema, indexes, assignments, predicate).
        plan: UpdatePlan,
        /// Selected access path for locating target rows.
        access: DmlAccessPlan,
        /// Optional `FROM` source physical operator for `UPDATE ... FROM`.
        from_op: Option<Box<PhysicalOperator>>,
    },
    /// Filtered B-tree table + index deletion with planned access path.
    TableDelete {
        /// Logical delete plan (schema, indexes, predicate).
        plan: DeletePlan,
        /// Selected access path for locating target rows.
        access: DmlAccessPlan,
    },
    /// Read-only operator pipeline producing tabular rows.
    Query(PhysicalOperator),
    /// Transaction boundary operation.
    TransactionControl(TxControlOp),
    /// Returns a textual description of the inner physical plan.
    ExplainQueryPlan(Box<PhysicalPlan>),
    /// Collect and persist table/index statistics (`ANALYZE [target]`).
    Analyze {
        /// Optional table or index name (`None` = all tables).
        target: Option<String>,
    },
    /// Execute a diagnostic or metadata `PRAGMA`.
    Pragma {
        /// Optional schema qualifier (`main`, etc.).
        schema: Option<String>,
        /// PRAGMA directive name.
        name: String,
        /// Optional argument passed with `= ...` or `(...)`.
        arg: Option<crate::sql::PragmaArg>,
    },
    /// Rebuild and compact the database file (`VACUUM [schema]`).
    Vacuum {
        /// Optional schema qualifier (`main`).
        schema: Option<String>,
    },
}

/// Composable physical query-execution operators.
#[derive(Debug, Clone, PartialEq)]
pub enum PhysicalOperator {
    /// A VALUES list or a table function evaluated at scan time.
    Rows(crate::execution::tvf::Source),
    /// Emits a single empty row for tableless `SELECT <expr>, ...` queries.
    ConstantRow,
    /// Full in-order B-tree table scan over `schema.root_page`.
    TableScan {
        /// Table metadata.
        schema: TableSchema,
    },
    /// Point or range lookup over the table B-tree `INTEGER PRIMARY KEY` rowid.
    RowidScan {
        /// Table metadata.
        schema: TableSchema,
        /// Constant equality expression on the `INTEGER PRIMARY KEY` column.
        eq_expr: Option<Expr>,
        /// Optional lower bound (`>` or `>=`) on the `INTEGER PRIMARY KEY` column.
        range_lower: Option<RangeBoundExpr>,
        /// Optional upper bound (`<` or `<=`) on the `INTEGER PRIMARY KEY` column.
        range_upper: Option<RangeBoundExpr>,
        /// Whether matching rowids are traversed in descending order (`ORDER BY pk DESC`).
        reverse: bool,
    },
    /// Prefix-equality + optional range or `IN (...)` lookup over an index B-tree.
    IndexRangeScan {
        /// Target table metadata.
        schema: TableSchema,
        /// Selected index metadata.
        index: IndexSchema,
        /// Constant equality prefix expressions matching `index.columns[0..eq_len]`.
        eq_prefix: Vec<Expr>,
        /// Optional lower bound (`>` or `>=`) on column `eq_prefix.len()`.
        range_lower: Option<RangeBoundExpr>,
        /// Optional upper bound (`<` or `<=`) on column `eq_prefix.len()`.
        range_upper: Option<RangeBoundExpr>,
        /// Optional `IN (...)` probe list on column `eq_prefix.len()`.
        in_list: Option<Vec<Expr>>,
        /// Whether index entries are traversed in reverse B-tree order to satisfy `ORDER BY`.
        reverse: bool,
        /// Whether all required columns are satisfied directly by the index without table lookups.
        covering: bool,
    },
    /// Nested-loop join between `left` and `right` streams.
    NestedLoopJoin {
        /// Outer (left) row stream.
        left: Box<PhysicalOperator>,
        /// Inner (right) row stream.
        right: Box<PhysicalOperator>,
        /// Join flavor (`Inner` or `Left`).
        join_type: JoinType,
        /// Column layout produced by `left`.
        left_columns: Vec<BoundColumn>,
        /// Column layout produced by `right`.
        right_columns: Vec<BoundColumn>,
        /// Optional join condition evaluated on combined `[left, right]` rows.
        on: Option<Expr>,
    },
    /// Indexed nested-loop join probing `right_schema` via index or rowid lookup per outer row.
    IndexNestedLoopJoin {
        /// Outer (left) row stream.
        left: Box<PhysicalOperator>,
        /// Column layout produced by `left`.
        left_columns: Vec<BoundColumn>,
        /// Inner (right) table metadata.
        right_schema: TableSchema,
        /// Active qualifier for the right table.
        right_qualifier: String,
        /// Probe index (`None` indicates `INTEGER PRIMARY KEY` rowid lookup).
        right_index: Option<IndexSchema>,
        /// Column layout produced by `right_schema`.
        right_columns: Vec<BoundColumn>,
        /// Join flavor (`Inner` or `Left`).
        join_type: JoinType,
        /// `(outer_expr, right_col_idx)` pairs evaluated per outer row.
        lookup_keys: Vec<(Expr, usize)>,
        /// Whether all required columns of `right_schema` come directly from the index.
        covering: bool,
        /// Additional non-index `ON` predicates.
        residual_on: Option<Expr>,
    },
    /// In-memory hash join building on one side and probing from the other.
    HashJoin {
        /// Left row stream.
        left: Box<PhysicalOperator>,
        /// Right row stream.
        right: Box<PhysicalOperator>,
        /// Join flavor (`Inner` or `Left`).
        join_type: JoinType,
        /// Column layout produced by `left`.
        left_columns: Vec<BoundColumn>,
        /// Column layout produced by `right`.
        right_columns: Vec<BoundColumn>,
        /// Equi-join key specifications.
        hash_keys: Vec<HashJoinKey>,
        /// Additional non-hash `ON` predicates evaluated after bucket match.
        residual_on: Option<Expr>,
        /// When `true`, build the hash table on `left` and stream `right` as probe (only valid
        /// for `INNER JOIN` when `ORDER BY` does not require left-stream order).
        build_on_left: bool,
    },
    /// Filters scanned rows using `predicate`.
    Filter {
        /// Upstream row source.
        input: Box<PhysicalOperator>,
        /// Bound column metadata matching upstream row values.
        row_columns: Vec<BoundColumn>,
        /// Residual `WHERE` predicate expression.
        predicate: Expr,
    },
    /// Groups input rows, computes aggregate functions, applies `HAVING`, projects, and sorts.
    Aggregate {
        /// Upstream row source.
        input: Box<PhysicalOperator>,
        /// Bound column metadata matching upstream row values.
        row_columns: Vec<BoundColumn>,
        /// Optional `GROUP BY` expressions.
        group_by: Vec<Expr>,
        /// Unique aggregate expressions to accumulate per group.
        aggregates: Vec<Expr>,
        /// Optional post-aggregation `HAVING` predicate.
        having: Option<Expr>,
        /// Output column projections.
        projections: Vec<ProjectedColumn>,
        /// Optional `ORDER BY` sort keys over groups/aggregates/aliases.
        order_by: Vec<OrderByItem>,
    },
    /// Evaluates SQL window functions (optionally after grouping/aggregation), projects, and sorts.
    Window {
        /// Upstream row source.
        input: Box<PhysicalOperator>,
        /// Bound column metadata matching upstream row values.
        row_columns: Vec<BoundColumn>,
        /// Optional grouping/aggregation stage run before window evaluation.
        aggregate: Option<WindowAggregateSpec>,
        /// Unique resolved window calls referenced by projections or `ORDER BY`.
        windows: Vec<PlannedWindow>,
        /// Output column projections.
        projections: Vec<ProjectedColumn>,
        /// Optional `ORDER BY` sort keys.
        order_by: Vec<OrderByItem>,
    },
    /// Eliminates duplicate projected rows while preserving input order.
    Distinct {
        /// Upstream query operator.
        input: Box<PhysicalOperator>,
    },
    /// Evaluates projections and sorts rows according to `order_by` keys.
    Sort {
        /// Upstream row source.
        input: Box<PhysicalOperator>,
        /// Bound column metadata for table column evaluation.
        row_columns: Vec<BoundColumn>,
        /// Ordered sort keys.
        order_by: Vec<OrderByItem>,
        /// Output projections (needed so `ORDER BY` can resolve projection aliases).
        projections: Vec<ProjectedColumn>,
    },
    /// Projects expressions from upstream table rows (used when no `Sort` stage sits below).
    Projection {
        /// Upstream row source.
        input: Box<PhysicalOperator>,
        /// Bound column metadata.
        row_columns: Vec<BoundColumn>,
        /// Output expressions and header names.
        columns: Vec<ProjectedColumn>,
    },
    /// Restricts result count and optionally skips leading rows.
    Limit {
        /// Upstream projected row source.
        input: Box<PhysicalOperator>,
        /// Row count expression.
        limit: Expr,
        /// Optional row skip count expression.
        offset: Option<Expr>,
    },
    /// Compound set operation (`UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`).
    Compound {
        /// Left arm physical operator.
        left: Box<PhysicalOperator>,
        /// Compound set operator.
        op: CompoundOp,
        /// Right arm physical operator.
        right: Box<PhysicalOperator>,
        /// Output column names (from the leftmost arm).
        output_columns: Vec<ProjectedColumn>,
        /// Optional compound-level `ORDER BY`.
        order_by: Vec<OrderByItem>,
        /// Optional compound-level `LIMIT`.
        limit: Option<Expr>,
        /// Optional compound-level `OFFSET`.
        offset: Option<Expr>,
    },
    /// Derived table scan `(SELECT ...)`.
    SubqueryScan {
        /// Inner query physical operator.
        input: Box<PhysicalOperator>,
        /// Assigned qualifier / alias.
        qualifier: String,
        /// Output columns bound with `qualifier`.
        columns: Vec<BoundColumn>,
    },
    /// Scan of a materialized or recursive CTE from the enclosing [`PhysicalOperator::WithCtes`].
    CteScan {
        /// CTE name.
        cte_name: String,
        /// Active qualifier / alias.
        qualifier: String,
        /// Output columns bound with `qualifier`.
        columns: Vec<BoundColumn>,
    },
    /// Enclosing `WITH [RECURSIVE]` scope defining CTEs before executing `input`.
    WithCtes {
        /// Ordered CTEs to materialize / evaluate.
        ctes: Vec<PhysicalCte>,
        /// Main query physical operator.
        input: Box<PhysicalOperator>,
    },
    /// Attaches compiled expression-level subqueries (`IN`, `EXISTS`, scalar) to `input`.
    SubqueryScope {
        /// Wrapped physical operator.
        input: Box<PhysicalOperator>,
        /// Compiled subqueries referenced by expressions in `input`.
        subqueries: Vec<PhysicalSubquery>,
    },
}

/// Compiled expression-level subquery (`IN`, `EXISTS`, or scalar).
#[derive(Debug, Clone, PartialEq)]
pub struct PhysicalSubquery {
    /// AST node used to match this subquery during expression evaluation.
    pub ast: QueryExpr,
    /// Compiled physical operator for the subquery.
    pub op: PhysicalOperator,
    /// Whether the subquery references any enclosing outer scope column.
    pub is_correlated: bool,
    /// Output column affinity of the subquery.
    pub output_affinity: Affinity,
    /// Output column collation of the subquery.
    pub output_collation: Collation,
}

/// Compiled CTE definition inside [`PhysicalOperator::WithCtes`].
#[derive(Debug, Clone, PartialEq)]
pub struct PhysicalCte {
    /// CTE name.
    pub name: String,
    /// Output column schemas.
    pub columns: Vec<ColumnSchema>,
    /// Optional materialization hint.
    pub materialized: Option<bool>,
    /// Whether this CTE uses `WITH RECURSIVE` working-table iteration.
    pub recursive: bool,
    /// Compiled physical operator for the CTE.
    pub op: PhysicalOperator,
}

/// Transforms validated [`LogicalPlan`] trees into concrete [`PhysicalPlan`] pipelines.
pub struct PhysicalPlanner;

impl PhysicalPlanner {
    /// Converts a [`LogicalPlan`] into a [`PhysicalPlan`] using default statistics.
    #[must_use]
    pub fn plan(logical: LogicalPlan) -> PhysicalPlan {
        Self::plan_with_stats(logical, &DatabaseStats::default())
    }

    /// Converts a [`LogicalPlan`] into a [`PhysicalPlan`] using collected [`DatabaseStats`].
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn plan_with_stats(logical: LogicalPlan, stats: &DatabaseStats) -> PhysicalPlan {
        match logical {
            LogicalPlan::CreateTableAs { name, ddl, query } => PhysicalPlan::CreateTableAs {
                name,
                ddl,
                query: query.map(|q| Box::new(Self::plan_query_op(*q, stats))),
            },
            LogicalPlan::CreateTable {
                if_not_exists,
                name,
                columns,
                constraints,
                strict,
                without_rowid,
                raw_sql,
            } => PhysicalPlan::CreateTable {
                if_not_exists,
                name,
                columns,
                constraints,
                strict,
                without_rowid,
                raw_sql,
            },
            LogicalPlan::CreateIndex {
                if_not_exists,
                name,
                table,
                unique,
                columns,
                where_clause,
                raw_sql,
            } => PhysicalPlan::CreateIndex {
                if_not_exists,
                name,
                table,
                unique,
                columns,
                where_clause,
                raw_sql,
            },
            LogicalPlan::Reindex { target } => PhysicalPlan::Reindex { target },
            LogicalPlan::CreateView {
                if_not_exists,
                name,
                columns,
                query,
                raw_sql,
            } => PhysicalPlan::CreateView {
                if_not_exists,
                name,
                columns,
                query,
                raw_sql,
            },
            LogicalPlan::CreateTrigger(def) => PhysicalPlan::CreateTrigger(def),
            LogicalPlan::DropTrigger { name, if_exists } => {
                PhysicalPlan::DropTrigger { name, if_exists }
            }
            LogicalPlan::DropTable { name, if_exists } => {
                PhysicalPlan::DropTable { name, if_exists }
            }
            LogicalPlan::DropIndex { name, if_exists } => {
                PhysicalPlan::DropIndex { name, if_exists }
            }
            LogicalPlan::DropView { name, if_exists } => PhysicalPlan::DropView { name, if_exists },
            LogicalPlan::AlterTable { table, action } => PhysicalPlan::AlterTable { table, action },
            LogicalPlan::Insert(insert) => {
                let source = match insert.source {
                    PlannedInsertSource::Values(rows) => PhysicalInsertSource::Values(rows),
                    PlannedInsertSource::Select(logical) => {
                        PhysicalInsertSource::Select(Box::new(Self::plan_query_op(*logical, stats)))
                    }
                };
                PhysicalPlan::TableInsert(PhysicalInsertPlan {
                    conflict_action: insert.conflict_action,
                    target: insert.target,
                    alias: insert.alias,
                    source,
                    on_conflict: insert.on_conflict,
                    source_overlaps_target: insert.source_overlaps_target,
                    returning: insert.returning,
                })
            }
            LogicalPlan::Update(update) => {
                let dml_filter = if update.from.is_some() {
                    None
                } else {
                    update.filter.as_ref()
                };
                let access =
                    select_dml_access_plan(&update.schema, &update.indexes, dml_filter, stats);
                let from_op = update.from.as_ref().map(|from_plan| {
                    Box::new(Self::plan_query_op((*from_plan.from_query).clone(), stats))
                });
                PhysicalPlan::TableUpdate {
                    plan: update,
                    access,
                    from_op,
                }
            }
            LogicalPlan::Delete(delete) => {
                let access = select_dml_access_plan(
                    &delete.schema,
                    &delete.indexes,
                    delete.filter.as_ref(),
                    stats,
                );
                PhysicalPlan::TableDelete {
                    plan: delete,
                    access,
                }
            }
            LogicalPlan::Begin => PhysicalPlan::TransactionControl(TxControlOp::Begin),
            LogicalPlan::Commit => PhysicalPlan::TransactionControl(TxControlOp::Commit),
            LogicalPlan::Rollback => PhysicalPlan::TransactionControl(TxControlOp::Rollback),
            LogicalPlan::Savepoint(name) => {
                PhysicalPlan::TransactionControl(TxControlOp::Savepoint(name))
            }
            LogicalPlan::Release(name) => {
                PhysicalPlan::TransactionControl(TxControlOp::Release(name))
            }
            LogicalPlan::RollbackTo(name) => {
                PhysicalPlan::TransactionControl(TxControlOp::RollbackTo(name))
            }
            LogicalPlan::ExplainQueryPlan(inner) => {
                PhysicalPlan::ExplainQueryPlan(Box::new(Self::plan_with_stats(*inner, stats)))
            }
            LogicalPlan::Analyze { target } => PhysicalPlan::Analyze { target },
            LogicalPlan::Pragma { schema, name, arg } => PhysicalPlan::Pragma { schema, name, arg },
            LogicalPlan::Vacuum { schema } => PhysicalPlan::Vacuum { schema },
            LogicalPlan::Select(select) => {
                PhysicalPlan::Query(Self::plan_select_op(*select, stats))
            }
            LogicalPlan::ConstantSelect(select) => {
                PhysicalPlan::Query(Self::plan_constant_select_op(select, stats))
            }
            LogicalPlan::CompoundSelect(compound) => {
                PhysicalPlan::Query(Self::plan_compound_op(*compound, stats))
            }
            LogicalPlan::WithQuery(with_q) => {
                PhysicalPlan::Query(Self::plan_with_query_op(*with_q, stats))
            }
        }
    }

    pub(crate) fn plan_query_op(logical: LogicalPlan, stats: &DatabaseStats) -> PhysicalOperator {
        match logical {
            LogicalPlan::Select(select) => Self::plan_select_op(*select, stats),
            LogicalPlan::ConstantSelect(select) => Self::plan_constant_select_op(select, stats),
            LogicalPlan::CompoundSelect(compound) => Self::plan_compound_op(*compound, stats),
            LogicalPlan::WithQuery(with_q) => Self::plan_with_query_op(*with_q, stats),
            _ => unreachable!("plan_query_op called on non-query LogicalPlan"),
        }
    }

    pub(crate) fn compile_subqueries(
        subqueries: Vec<LogicalSubquery>,
        stats: &DatabaseStats,
    ) -> Vec<PhysicalSubquery> {
        subqueries
            .into_iter()
            .map(|sq| PhysicalSubquery {
                ast: sq.ast,
                op: Self::plan_query_op(sq.plan, stats),
                is_correlated: sq.is_correlated,
                output_affinity: sq.output_affinity,
                output_collation: sq.output_collation,
            })
            .collect()
    }

    fn plan_compound_op(compound: CompoundSelectPlan, stats: &DatabaseStats) -> PhysicalOperator {
        PhysicalOperator::Compound {
            left: Box::new(Self::plan_query_op(*compound.left, stats)),
            op: compound.op,
            right: Box::new(Self::plan_query_op(*compound.right, stats)),
            output_columns: compound.output_columns,
            order_by: compound.order_by,
            limit: compound.limit,
            offset: compound.offset,
        }
    }

    fn plan_with_query_op(with_q: WithQueryPlan, stats: &DatabaseStats) -> PhysicalOperator {
        let ctes = with_q
            .ctes
            .into_iter()
            .map(|cte: LogicalCte| PhysicalCte {
                name: cte.name,
                columns: cte.columns,
                materialized: cte.materialized,
                recursive: cte.recursive,
                op: Self::plan_query_op(*cte.query, stats),
            })
            .collect();
        PhysicalOperator::WithCtes {
            ctes,
            input: Box::new(Self::plan_query_op(*with_q.body, stats)),
        }
    }

    fn plan_constant_select_op(
        mut select: ConstantSelectPlan,
        stats: &DatabaseStats,
    ) -> PhysicalOperator {
        let subqueries = std::mem::take(&mut select.subqueries);
        let mut op = PhysicalOperator::ConstantRow;
        if let Some(predicate) = select.filter {
            op = PhysicalOperator::Filter {
                input: Box::new(op),
                row_columns: Vec::new(),
                predicate,
            };
        }
        op = if !select.windows.is_empty() {
            PhysicalOperator::Window {
                input: Box::new(op),
                row_columns: Vec::new(),
                aggregate: None,
                windows: select.windows,
                projections: select.projections,
                order_by: select.order_by,
            }
        } else if select.order_by.is_empty() {
            PhysicalOperator::Projection {
                input: Box::new(op),
                row_columns: Vec::new(),
                columns: select.projections,
            }
        } else {
            PhysicalOperator::Sort {
                input: Box::new(op),
                row_columns: Vec::new(),
                order_by: select.order_by,
                projections: select.projections,
            }
        };
        if select.distinct {
            op = PhysicalOperator::Distinct {
                input: Box::new(op),
            };
        }
        if let Some(limit) = select.limit {
            op = PhysicalOperator::Limit {
                input: Box::new(op),
                limit,
                offset: select.offset,
            };
        }
        if !subqueries.is_empty() {
            op = PhysicalOperator::SubqueryScope {
                input: Box::new(op),
                subqueries: Self::compile_subqueries(subqueries, stats),
            };
        }
        op
    }

    fn plan_select_op(mut select: SelectPlan, stats: &DatabaseStats) -> PhysicalOperator {
        let is_aggregate = !select.group_by.is_empty() || !select.aggregates.is_empty();
        let has_windows = !select.windows.is_empty();

        if select.joins.is_empty()
            && !is_aggregate
            && !has_windows
            && !select.distinct
            && matches!(select.from_source, TableSource::BaseTable)
        {
            let (op, subqueries) = Self::plan_simple_single_table(select, stats);
            if !subqueries.is_empty() {
                return PhysicalOperator::SubqueryScope {
                    input: Box::new(op),
                    subqueries: Self::compile_subqueries(subqueries, stats),
                };
            }
            return op;
        }

        let (source_op, row_columns, join_order_satisfied) = if select.joins.is_empty() {
            let mut conjuncts = Vec::new();
            if let Some(ref filter) = select.filter {
                flatten_and(filter, &mut conjuncts);
            }
            let table = TableBinding {
                schema: select.schema.clone(),
                indexes: select.indexes.clone(),
                qualifier: select.from_qualifier.clone(),
                source: select.from_source.clone(),
            };
            let (scan, _, _, _) = plan_table_source_costed(&table, &conjuncts, &select, stats);
            (scan, select.output_columns.clone(), false)
        } else {
            plan_join_pipeline(&select, stats)
        };
        let subqueries = std::mem::take(&mut select.subqueries);

        let mut op = if has_windows {
            PhysicalOperator::Window {
                input: Box::new(source_op),
                row_columns,
                aggregate: is_aggregate.then_some(WindowAggregateSpec {
                    group_by: select.group_by,
                    aggregates: select.aggregates,
                    having: select.having,
                }),
                windows: select.windows,
                projections: select.projections,
                order_by: select.order_by,
            }
        } else if is_aggregate {
            PhysicalOperator::Aggregate {
                input: Box::new(source_op),
                row_columns,
                group_by: select.group_by,
                aggregates: select.aggregates,
                having: select.having,
                projections: select.projections,
                order_by: select.order_by,
            }
        } else if select.order_by.is_empty() || join_order_satisfied {
            PhysicalOperator::Projection {
                input: Box::new(source_op),
                row_columns,
                columns: select.projections,
            }
        } else {
            PhysicalOperator::Sort {
                input: Box::new(source_op),
                row_columns,
                order_by: select.order_by,
                projections: select.projections,
            }
        };

        if select.distinct {
            op = PhysicalOperator::Distinct {
                input: Box::new(op),
            };
        }

        if let Some(limit) = select.limit {
            op = PhysicalOperator::Limit {
                input: Box::new(op),
                limit,
                offset: select.offset,
            };
        }
        if !subqueries.is_empty() {
            op = PhysicalOperator::SubqueryScope {
                input: Box::new(op),
                subqueries: Self::compile_subqueries(subqueries, stats),
            };
        }
        op
    }

    fn plan_simple_single_table(
        mut select: SelectPlan,
        stats: &DatabaseStats,
    ) -> (PhysicalOperator, Vec<LogicalSubquery>) {
        let mut conjuncts = Vec::new();
        if let Some(ref filter) = select.filter {
            flatten_and(filter, &mut conjuncts);
        }

        let rowid_cand = select_rowid_candidate(&select, &conjuncts);
        let chosen = select_best_index(&select, &conjuncts, stats);
        let subqueries = std::mem::take(&mut select.subqueries);
        let prefer_rowid = match (&rowid_cand, &chosen) {
            (Some(rc), Some(idx)) => {
                if rc.eq_expr.is_some() {
                    !idx.covering || idx.eq_prefix.is_empty()
                } else {
                    (rc.range_lower.is_some() || rc.range_upper.is_some())
                        && !idx.covering
                        && idx.eq_prefix.is_empty()
                }
            }
            (Some(_), None) => true,
            _ => false,
        };

        let (mut op, skip_sort) = if prefer_rowid && let Some(rc) = rowid_cand {
            let residual_expr = combine_conjuncts(&rc.residual);
            let mut scan = PhysicalOperator::RowidScan {
                schema: select.schema.clone(),
                eq_expr: rc.eq_expr,
                range_lower: rc.range_lower,
                range_upper: rc.range_upper,
                reverse: rc.reverse,
            };
            if let Some(predicate) = residual_expr {
                scan = PhysicalOperator::Filter {
                    input: Box::new(scan),
                    row_columns: select.output_columns.clone(),
                    predicate,
                };
            }
            (scan, rc.order_by_eliminated)
        } else if let Some(candidate) = chosen {
            let residual_expr = combine_conjuncts(&candidate.residual);
            let mut scan = PhysicalOperator::IndexRangeScan {
                schema: select.schema.clone(),
                index: candidate.index,
                eq_prefix: candidate.eq_prefix,
                range_lower: candidate.range_lower,
                range_upper: candidate.range_upper,
                in_list: candidate.in_list,
                reverse: candidate.reverse,
                covering: candidate.covering,
            };
            if let Some(predicate) = residual_expr {
                scan = PhysicalOperator::Filter {
                    input: Box::new(scan),
                    row_columns: select.output_columns.clone(),
                    predicate,
                };
            }
            (scan, candidate.order_by_eliminated)
        } else {
            let mut scan = PhysicalOperator::TableScan {
                schema: select.schema.clone(),
            };
            if let Some(predicate) = select.filter {
                scan = PhysicalOperator::Filter {
                    input: Box::new(scan),
                    row_columns: select.output_columns.clone(),
                    predicate,
                };
            }
            (scan, false)
        };

        if select.order_by.is_empty() || skip_sort {
            op = PhysicalOperator::Projection {
                input: Box::new(op),
                row_columns: select.output_columns,
                columns: select.projections,
            };
        } else {
            op = PhysicalOperator::Sort {
                input: Box::new(op),
                row_columns: select.output_columns,
                order_by: select.order_by,
                projections: select.projections,
            };
        }

        if let Some(limit) = select.limit {
            op = PhysicalOperator::Limit {
                input: Box::new(op),
                limit,
                offset: select.offset,
            };
        }
        (op, subqueries)
    }
}

/// Formats a [`PhysicalPlan`] into detail rows for `EXPLAIN QUERY PLAN`.
#[must_use]
pub fn explain_physical_plan(plan: &PhysicalPlan) -> Vec<Vec<Value>> {
    let mut lines = Vec::new();
    match plan {
        PhysicalPlan::Query(op) => collect_op_lines(op, &mut lines),
        PhysicalPlan::ExplainQueryPlan(inner) => {
            lines.push("EXPLAIN QUERY PLAN".to_owned());
            return explain_physical_plan(inner);
        }
        PhysicalPlan::CreateTableAs { name, .. } | PhysicalPlan::CreateTable { name, .. } => {
            lines.push(format!("CREATE TABLE {name}"));
        }
        PhysicalPlan::CreateIndex { name, table, .. } => {
            lines.push(format!("CREATE INDEX {name} ON {table}"));
        }
        PhysicalPlan::Reindex { target } => match target {
            Some(t) => lines.push(format!("REINDEX {t}")),
            None => lines.push("REINDEX".to_owned()),
        },
        PhysicalPlan::CreateView { name, .. } => lines.push(format!("CREATE VIEW {name}")),
        PhysicalPlan::CreateTrigger(def) => lines.push(format!("CREATE TRIGGER {}", def.name)),
        PhysicalPlan::DropTrigger { name, .. } => lines.push(format!("DROP TRIGGER {name}")),
        PhysicalPlan::DropTable { name, .. } => lines.push(format!("DROP TABLE {name}")),
        PhysicalPlan::DropIndex { name, .. } => lines.push(format!("DROP INDEX {name}")),
        PhysicalPlan::DropView { name, .. } => lines.push(format!("DROP VIEW {name}")),
        PhysicalPlan::AlterTable { table, .. } => lines.push(format!("ALTER TABLE {table}")),
        PhysicalPlan::TableInsert(p) => lines.push(format!("INSERT INTO {}", p.target.schema.name)),
        PhysicalPlan::TableUpdate { plan, access, .. } => {
            lines.push(format!("UPDATE {}", plan.schema.name));
            lines.push(format_dml_access_line(&plan.schema, access));
        }
        PhysicalPlan::TableDelete { plan, access } => {
            lines.push(format!("DELETE FROM {}", plan.schema.name));
            lines.push(format_dml_access_line(&plan.schema, access));
        }
        PhysicalPlan::TransactionControl(op) => lines.push(format!("TRANSACTION {op:?}")),
        PhysicalPlan::Analyze { target } => match target {
            Some(name) => lines.push(format!("ANALYZE {name}")),
            None => lines.push("ANALYZE".to_owned()),
        },
        PhysicalPlan::Pragma { name, .. } => lines.push(format!("PRAGMA {name}")),
        PhysicalPlan::Vacuum { .. } => lines.push("VACUUM".to_owned()),
    }
    lines
        .into_iter()
        .map(|line| vec![Value::Text(line)])
        .collect()
}

#[allow(clippy::too_many_lines)]
fn collect_op_lines(op: &PhysicalOperator, out: &mut Vec<String>) {
    match op {
        PhysicalOperator::ConstantRow => out.push("SCAN CONSTANT ROW".to_owned()),
        PhysicalOperator::TableScan { schema } => {
            out.push(format!("SCAN TABLE {}", schema.name));
        }
        PhysicalOperator::RowidScan {
            schema,
            eq_expr,
            range_lower,
            range_upper,
            ..
        } => {
            if eq_expr.is_some() {
                out.push(format!(
                    "SEARCH TABLE {} USING INTEGER PRIMARY KEY (rowid=?)",
                    schema.name
                ));
            } else if range_lower.is_some() || range_upper.is_some() {
                out.push(format!(
                    "SEARCH TABLE {} USING INTEGER PRIMARY KEY (rowid_lower={}, rowid_upper={})",
                    schema.name,
                    range_lower.is_some(),
                    range_upper.is_some(),
                ));
            } else {
                out.push(format!("SCAN TABLE {}", schema.name));
            }
        }
        PhysicalOperator::IndexRangeScan {
            schema,
            index,
            eq_prefix,
            range_lower,
            range_upper,
            in_list,
            reverse,
            covering,
        } => {
            out.push(format_index_scan_line(
                schema,
                index,
                eq_prefix.len(),
                range_lower.is_some() || range_upper.is_some(),
                in_list.as_ref().map_or(0, Vec::len),
                *reverse,
                *covering,
            ));
        }
        PhysicalOperator::NestedLoopJoin {
            left,
            right,
            join_type,
            ..
        } => {
            collect_op_lines(left, out);
            collect_op_lines(right, out);
            let prefix = match join_type {
                JoinType::Inner => "INNER JOIN",
                JoinType::Left => "LEFT JOIN",
                JoinType::Right => "RIGHT JOIN",
                JoinType::Full => "FULL JOIN",
            };
            out.push(format!("{prefix} (NESTED LOOP)"));
        }
        PhysicalOperator::IndexNestedLoopJoin {
            left,
            right_schema,
            right_index,
            join_type,
            lookup_keys,
            covering,
            ..
        } => {
            collect_op_lines(left, out);
            out.push(format_index_join_line(
                right_schema,
                right_index.as_ref(),
                *join_type,
                lookup_keys.len(),
                *covering,
            ));
        }
        PhysicalOperator::HashJoin {
            left,
            right,
            join_type,
            ..
        } => {
            collect_op_lines(left, out);
            collect_op_lines(right, out);
            let prefix = match join_type {
                JoinType::Inner => "INNER HASH JOIN",
                JoinType::Left => "LEFT HASH JOIN",
                JoinType::Right => "RIGHT HASH JOIN",
                JoinType::Full => "FULL HASH JOIN",
            };
            if let Some(tbl) = op_table_name(right) {
                out.push(format!("{prefix} TABLE {tbl}"));
            } else {
                out.push(prefix.to_owned());
            }
        }
        PhysicalOperator::Filter { input, .. } => {
            collect_op_lines(input, out);
            out.push("FILTER".to_owned());
        }
        PhysicalOperator::Aggregate {
            input,
            group_by,
            having,
            order_by,
            ..
        } => {
            collect_op_lines(input, out);
            if group_by.is_empty() {
                out.push("AGGREGATE".to_owned());
            } else {
                out.push("USE TEMP B-TREE FOR GROUP BY".to_owned());
            }
            if having.is_some() {
                out.push("HAVING FILTER".to_owned());
            }
            if !order_by.is_empty() {
                out.push("USE TEMP B-TREE FOR ORDER BY".to_owned());
            }
        }
        PhysicalOperator::Window {
            input,
            aggregate,
            order_by,
            ..
        } => {
            collect_op_lines(input, out);
            if let Some(agg) = aggregate {
                if agg.group_by.is_empty() {
                    out.push("AGGREGATE".to_owned());
                } else {
                    out.push("USE TEMP B-TREE FOR GROUP BY".to_owned());
                }
                if agg.having.is_some() {
                    out.push("HAVING FILTER".to_owned());
                }
            }
            out.push("WINDOW".to_owned());
            if !order_by.is_empty() {
                out.push("USE TEMP B-TREE FOR ORDER BY".to_owned());
            }
        }
        PhysicalOperator::Distinct { input } => {
            collect_op_lines(input, out);
            out.push("USE TEMP B-TREE FOR DISTINCT".to_owned());
        }
        PhysicalOperator::Sort { input, .. } => {
            collect_op_lines(input, out);
            out.push("USE TEMP B-TREE FOR ORDER BY".to_owned());
        }
        PhysicalOperator::Projection { input, .. } => {
            collect_op_lines(input, out);
        }
        PhysicalOperator::SubqueryScope { input, subqueries } => {
            collect_op_lines(input, out);
            for sq in subqueries {
                let label = if sq.is_correlated {
                    "CORRELATED SUBQUERY"
                } else {
                    "SUBQUERY"
                };
                out.push(label.to_owned());
                collect_op_lines(&sq.op, out);
            }
        }
        PhysicalOperator::Limit {
            input,
            limit,
            offset,
        } => {
            if let PhysicalOperator::Sort {
                input: sort_input, ..
            } = input.as_ref()
                && let Expr::Literal(Literal::Integer(n)) = limit
                && *n >= 0
            {
                collect_op_lines(sort_input, out);
                out.push(format!("USE TEMP B-TREE FOR ORDER BY (TOP-N LIMIT {n})"));
            } else {
                collect_op_lines(input, out);
            }
            if offset.is_some() {
                out.push("LIMIT WITH OFFSET".to_owned());
            } else {
                out.push("LIMIT".to_owned());
            }
        }
        PhysicalOperator::Compound {
            left, op, right, ..
        } => {
            collect_op_lines(left, out);
            collect_op_lines(right, out);
            let op_name = match op {
                CompoundOp::Union => "UNION",
                CompoundOp::UnionAll => "UNION ALL",
                CompoundOp::Intersect => "INTERSECT",
                CompoundOp::Except => "EXCEPT",
            };
            out.push(format!("Compound ({op_name})"));
        }
        PhysicalOperator::SubqueryScan {
            input, qualifier, ..
        } => {
            collect_op_lines(input, out);
            out.push(format!("SubqueryScan {qualifier}"));
        }
        PhysicalOperator::Rows(src) => {
            out.push(format!("SCAN {}", src.name.as_deref().unwrap_or("VALUES")));
        }
        PhysicalOperator::CteScan { cte_name, .. } => {
            out.push(format!("CteScan {cte_name}"));
        }
        PhysicalOperator::WithCtes { ctes, input } => {
            for cte in ctes {
                collect_op_lines(&cte.op, out);
                if cte.recursive {
                    out.push(format!("RecursiveCte {}", cte.name));
                }
            }
            collect_op_lines(input, out);
        }
    }
}

fn op_table_name(op: &PhysicalOperator) -> Option<&str> {
    match op {
        PhysicalOperator::TableScan { schema }
        | PhysicalOperator::RowidScan { schema, .. }
        | PhysicalOperator::IndexRangeScan { schema, .. } => Some(&schema.name),
        PhysicalOperator::Filter { input, .. } => op_table_name(input),
        _ => None,
    }
}

fn format_index_scan_line(
    schema: &TableSchema,
    index: &IndexSchema,
    eq_len: usize,
    has_range: bool,
    in_len: usize,
    reverse: bool,
    covering: bool,
) -> String {
    let range_cnt = usize::from(has_range);
    let dir = if reverse { "REVERSE" } else { "FORWARD" };
    let kind = if covering { "COVERING INDEX" } else { "INDEX" };
    if in_len > 0 {
        format!(
            "SEARCH TABLE {} USING {kind} {} (eq={eq_len}, range={range_cnt}, in={in_len}, dir={dir}, covering={covering})",
            schema.name, index.name
        )
    } else {
        format!(
            "SEARCH TABLE {} USING {kind} {} (eq={eq_len}, range={range_cnt}, dir={dir}, covering={covering})",
            schema.name, index.name
        )
    }
}

fn format_index_join_line(
    right_schema: &TableSchema,
    right_index: Option<&IndexSchema>,
    join_type: JoinType,
    eq_len: usize,
    covering: bool,
) -> String {
    let kind = match join_type {
        JoinType::Inner => "INNER JOIN",
        JoinType::Left => "LEFT JOIN",
        JoinType::Right => "RIGHT JOIN",
        JoinType::Full => "FULL JOIN",
    };
    match right_index {
        Some(idx) => {
            let mode = if covering { "COVERING INDEX" } else { "INDEX" };
            format!(
                "{kind} TABLE {} USING {mode} {} (eq={eq_len})",
                right_schema.name, idx.name
            )
        }
        None => format!(
            "{kind} TABLE {} USING INTEGER PRIMARY KEY",
            right_schema.name
        ),
    }
}

fn format_dml_access_line(schema: &TableSchema, access: &DmlAccessPlan) -> String {
    match access {
        DmlAccessPlan::RowidEq { .. } => {
            format!(
                "SEARCH TABLE {} USING INTEGER PRIMARY KEY (rowid=?)",
                schema.name
            )
        }
        DmlAccessPlan::RowidRange { lower, upper } => format!(
            "SEARCH TABLE {} USING INTEGER PRIMARY KEY (rowid_lower={}, rowid_upper={})",
            schema.name,
            lower.is_some(),
            upper.is_some()
        ),
        DmlAccessPlan::IndexSeek {
            index,
            eq_prefix,
            range_lower,
            range_upper,
        } => format_index_scan_line(
            schema,
            index,
            eq_prefix.len(),
            range_lower.is_some() || range_upper.is_some(),
            0,
            false,
            false,
        ),
        DmlAccessPlan::TableScan => format!("SCAN TABLE {}", schema.name),
    }
}

fn select_dml_access_plan(
    schema: &TableSchema,
    indexes: &[IndexSchema],
    filter: Option<&Expr>,
    stats: &DatabaseStats,
) -> DmlAccessPlan {
    let Some(predicate) = filter else {
        return DmlAccessPlan::TableScan;
    };
    let mut conjuncts = Vec::new();
    flatten_and(predicate, &mut conjuncts);

    if let Some(pk_idx) = schema.rowid_alias_index() {
        let pk_name = &schema.columns[pk_idx].name;
        let used = vec![false; conjuncts.len()];
        if let Some((_, expr)) = find_eq_conjunct(&conjuncts, &used, pk_name, None, None) {
            return DmlAccessPlan::RowidEq { expr };
        }
        let mut lower = None;
        let mut upper = None;
        for conj in &conjuncts {
            let _ = try_apply_range_conjunct(conj, pk_name, None, None, &mut lower, &mut upper);
        }
        if lower.is_some() || upper.is_some() {
            return DmlAccessPlan::RowidRange { lower, upper };
        }
    }

    if !indexes.is_empty() {
        let dummy_select = SelectPlan {
            schema: schema.clone(),
            indexes: indexes.to_vec(),
            from_qualifier: schema.name.clone(),
            from_source: TableSource::BaseTable,
            joins: Vec::new(),
            output_columns: Vec::new(),
            distinct: false,
            projections: Vec::new(),
            filter: Some(predicate.clone()),
            group_by: Vec::new(),
            having: None,
            aggregates: Vec::new(),
            windows: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: None,
            subqueries: Vec::new(),
        };
        if let Some(cand) = select_best_index(&dummy_select, &conjuncts, stats) {
            return DmlAccessPlan::IndexSeek {
                index: cand.index,
                eq_prefix: cand.eq_prefix,
                range_lower: cand.range_lower,
                range_upper: cand.range_upper,
            };
        }
    }

    DmlAccessPlan::TableScan
}

#[allow(clippy::too_many_lines)]
pub(crate) fn plan_table_source_costed(
    table: &TableBinding,
    conjuncts: &[Expr],
    full_select: &SelectPlan,
    stats: &DatabaseStats,
) -> (PhysicalOperator, f64, f64, bool) {
    let table_cols = BoundColumn::from_table(&table.qualifier, &table.schema);
    match &table.source {
        TableSource::Rows(src) => {
            let mut op = PhysicalOperator::Rows(src.clone());
            if let Some(predicate) = combine_conjuncts(conjuncts) {
                op = PhysicalOperator::Filter {
                    input: Box::new(op),
                    row_columns: table_cols,
                    predicate,
                };
            }
            return (op, 100.0, 100.0, false);
        }
        TableSource::Subquery(sub_plan) => {
            let sub_op = PhysicalPlanner::plan_query_op((**sub_plan).clone(), stats);
            let (mut est_rows, est_cost) = estimate_physical_op_cardinality(&sub_op, stats);
            if !conjuncts.is_empty() {
                est_rows = (est_rows * 0.25).max(1.0);
            }
            let mut op = PhysicalOperator::SubqueryScan {
                input: Box::new(sub_op),
                qualifier: table.qualifier.clone(),
                columns: table_cols.clone(),
            };
            if let Some(pred) = combine_conjuncts(conjuncts) {
                op = PhysicalOperator::Filter {
                    input: Box::new(op),
                    row_columns: table_cols,
                    predicate: pred,
                };
            }
            return (op, est_rows, est_cost, false);
        }
        TableSource::Cte(cte_name) => {
            let mut op = PhysicalOperator::CteScan {
                cte_name: cte_name.clone(),
                qualifier: table.qualifier.clone(),
                columns: table_cols.clone(),
            };
            if let Some(pred) = combine_conjuncts(conjuncts) {
                op = PhysicalOperator::Filter {
                    input: Box::new(op),
                    row_columns: table_cols,
                    predicate: pred,
                };
            }
            return (op, 100.0, 100.0, false);
        }
        TableSource::BaseTable => {}
    }
    let order_by_for_table = if !full_select.joins.is_empty()
        && !full_select.order_by.is_empty()
        && full_select.group_by.is_empty()
        && full_select.aggregates.is_empty()
        && full_select.order_by.iter().all(|item| {
            matches!(
                crate::planner::join::referenced_qualifiers(
                    &item.expr,
                    &full_select.output_columns,
                ),
                crate::planner::join::QualifierRefs::Resolved(ref refs)
                    if refs.len() == 1 && refs[0].eq_ignore_ascii_case(&table.qualifier)
            )
        }) {
        full_select.order_by.clone()
    } else {
        Vec::new()
    };

    let single_select = SelectPlan {
        schema: table.schema.clone(),
        indexes: table.indexes.clone(),
        from_qualifier: table.qualifier.clone(),
        from_source: table.source.clone(),
        joins: Vec::new(),
        output_columns: table_cols.clone(),
        distinct: false,
        projections: if full_select.joins.is_empty() {
            full_select.projections.clone()
        } else {
            Vec::new()
        },
        filter: combine_conjuncts(conjuncts),
        group_by: if full_select.joins.is_empty() {
            full_select.group_by.clone()
        } else {
            Vec::new()
        },
        having: if full_select.joins.is_empty() {
            full_select.having.clone()
        } else {
            None
        },
        aggregates: Vec::new(),
        windows: Vec::new(),
        order_by: order_by_for_table,
        limit: None,
        offset: None,
        subqueries: if full_select.joins.is_empty() {
            full_select.subqueries.clone()
        } else {
            Vec::new()
        },
    };
    let seq_cost = CostModel::estimate_table_scan_cost(&single_select, stats, conjuncts.len());
    let (table_rows, _) = CostModel::estimate_table_size(&table.schema, stats);
    let rowid_cand = select_rowid_candidate(&single_select, conjuncts).map(|rc| {
        let eq_slice = rc.eq_expr.as_slice();
        let rowid_rows = CostModel::estimate_index_rows(
            table_rows,
            None,
            eq_slice,
            rc.range_lower.is_some(),
            rc.range_upper.is_some(),
            false,
            false,
        );
        let est = CostModel::estimate_index_scan_cost(
            &single_select,
            table_rows,
            rowid_rows,
            rc.residual.len(),
            true,
            rc.order_by_eliminated,
        );
        (rc, est)
    });
    let chosen = select_best_index(&single_select, conjuncts, stats);

    let prefer_rowid = match (&rowid_cand, &chosen) {
        (Some((_, r_est)), Some(i_cand)) => {
            r_est.total_cost <= i_cand.estimated_cost && r_est.total_cost < seq_cost.total_cost
        }
        (Some((rc, r_est)), None) => {
            rc.order_by_eliminated || r_est.total_cost < seq_cost.total_cost
        }
        _ => false,
    };

    if prefer_rowid && let Some((rc, r_est)) = rowid_cand {
        let residual_expr = combine_conjuncts(&rc.residual);
        let order_satisfied = rc.order_by_eliminated;
        let mut op = PhysicalOperator::RowidScan {
            schema: table.schema.clone(),
            eq_expr: rc.eq_expr,
            range_lower: rc.range_lower,
            range_upper: rc.range_upper,
            reverse: rc.reverse,
        };
        if let Some(predicate) = residual_expr {
            op = PhysicalOperator::Filter {
                input: Box::new(op),
                row_columns: table_cols,
                predicate,
            };
        }
        return (op, r_est.scan_rows, r_est.total_cost, order_satisfied);
    }

    if let Some(cand) = chosen {
        let covering = full_select.joins.is_empty() && cand.covering;
        let residual_expr = combine_conjuncts(&cand.residual);
        let order_satisfied = cand.order_by_eliminated;
        let mut op = PhysicalOperator::IndexRangeScan {
            schema: table.schema.clone(),
            index: cand.index,
            eq_prefix: cand.eq_prefix,
            range_lower: cand.range_lower,
            range_upper: cand.range_upper,
            in_list: cand.in_list,
            reverse: cand.reverse,
            covering,
        };
        if let Some(predicate) = residual_expr {
            op = PhysicalOperator::Filter {
                input: Box::new(op),
                row_columns: table_cols,
                predicate,
            };
        }
        return (
            op,
            cand.estimated_rows,
            cand.estimated_cost,
            order_satisfied,
        );
    }

    let mut op = PhysicalOperator::TableScan {
        schema: table.schema.clone(),
    };
    if let Some(predicate) = single_select.filter {
        op = PhysicalOperator::Filter {
            input: Box::new(op),
            row_columns: table_cols,
            predicate,
        };
    }
    (op, seq_cost.scan_rows, seq_cost.total_cost, false)
}

#[allow(clippy::too_many_lines)]
fn estimate_physical_op_cardinality(op: &PhysicalOperator, stats: &DatabaseStats) -> (f64, f64) {
    match op {
        PhysicalOperator::TableScan { schema } => CostModel::estimate_table_size(schema, stats),
        PhysicalOperator::RowidScan {
            schema,
            eq_expr,
            range_lower,
            range_upper,
            ..
        } => {
            let (rows, pages) = CostModel::estimate_table_size(schema, stats);
            let eq_slice = eq_expr.as_slice();
            let est = CostModel::estimate_index_rows(
                rows,
                None,
                eq_slice,
                range_lower.is_some(),
                range_upper.is_some(),
                false,
                false,
            );
            (est, pages.min(est).max(1.0))
        }
        PhysicalOperator::IndexRangeScan {
            schema,
            index,
            eq_prefix,
            range_lower,
            range_upper,
            ..
        } => {
            let (rows, pages) = CostModel::estimate_table_size(schema, stats);
            let ist = stats.index(&schema.name, &index.name);
            let est = CostModel::estimate_index_rows(
                rows,
                ist,
                eq_prefix,
                range_lower.is_some(),
                range_upper.is_some(),
                false,
                false,
            );
            (est, pages.min(est).max(1.0))
        }
        PhysicalOperator::Filter { input, .. } => {
            let (r, c) = estimate_physical_op_cardinality(input, stats);
            ((r * 0.25).max(1.0), c)
        }
        PhysicalOperator::Projection { input, .. }
        | PhysicalOperator::Sort { input, .. }
        | PhysicalOperator::Distinct { input, .. }
        | PhysicalOperator::SubqueryScope { input, .. }
        | PhysicalOperator::SubqueryScan { input, .. }
        | PhysicalOperator::WithCtes { input, .. } => {
            estimate_physical_op_cardinality(input, stats)
        }
        PhysicalOperator::Limit { input, limit, .. } => {
            let (r, c) = estimate_physical_op_cardinality(input, stats);
            if let Expr::Literal(Literal::Integer(n)) = limit {
                #[allow(clippy::cast_precision_loss)]
                let lim = (*n).max(0) as f64;
                (r.min(lim), c.min(lim.max(1.0)))
            } else {
                (r, c)
            }
        }
        PhysicalOperator::Aggregate {
            group_by, input, ..
        } => {
            let (r, c) = estimate_physical_op_cardinality(input, stats);
            if group_by.is_empty() {
                (1.0, c)
            } else {
                ((r * 0.2).max(1.0), c)
            }
        }
        PhysicalOperator::Window {
            aggregate, input, ..
        } => {
            let (r, c) = estimate_physical_op_cardinality(input, stats);
            if let Some(agg) = aggregate {
                if agg.group_by.is_empty() {
                    (1.0, c)
                } else {
                    ((r * 0.2).max(1.0), c)
                }
            } else {
                (r, c)
            }
        }
        PhysicalOperator::HashJoin { left, right, .. }
        | PhysicalOperator::NestedLoopJoin { left, right, .. } => {
            let (lr, lc) = estimate_physical_op_cardinality(left, stats);
            let (rr, rc) = estimate_physical_op_cardinality(right, stats);
            ((lr.max(rr) * 0.5).max(1.0), lc + rc)
        }
        PhysicalOperator::IndexNestedLoopJoin {
            left, right_schema, ..
        } => {
            let (lr, lc) = estimate_physical_op_cardinality(left, stats);
            let (_, rc) = CostModel::estimate_table_size(right_schema, stats);
            (lr, lc + rc)
        }
        _ => (100.0, 100.0),
    }
}

struct IndexCandidate {
    index: IndexSchema,
    eq_prefix: Vec<Expr>,
    range_lower: Option<RangeBoundExpr>,
    range_upper: Option<RangeBoundExpr>,
    in_list: Option<Vec<Expr>>,
    reverse: bool,
    order_by_eliminated: bool,
    covering: bool,
    residual: Vec<Expr>,
    estimated_rows: f64,
    estimated_cost: f64,
}

struct RowidCandidate {
    eq_expr: Option<Expr>,
    range_lower: Option<RangeBoundExpr>,
    range_upper: Option<RangeBoundExpr>,
    reverse: bool,
    order_by_eliminated: bool,
    residual: Vec<Expr>,
}

fn select_rowid_candidate(select: &SelectPlan, conjuncts: &[Expr]) -> Option<RowidCandidate> {
    let pk_idx = select.schema.rowid_alias_index()?;
    let pk_name = &select.schema.columns[pk_idx].name;
    let mut used = vec![false; conjuncts.len()];
    let outer_scope = Some(OuterBoundScope {
        table_cols: &select.output_columns,
        table_qualifier: &select.from_qualifier,
    });

    let eq_expr = if let Some((c_idx, rhs)) =
        find_eq_conjunct(conjuncts, &used, pk_name, outer_scope, None)
    {
        used[c_idx] = true;
        Some(rhs)
    } else {
        None
    };

    let mut range_lower = None;
    let mut range_upper = None;
    if eq_expr.is_none() {
        for (c_idx, conj) in conjuncts.iter().enumerate() {
            if !used[c_idx]
                && try_apply_range_conjunct(
                    conj,
                    pk_name,
                    outer_scope,
                    None,
                    &mut range_lower,
                    &mut range_upper,
                )
            {
                used[c_idx] = true;
            }
        }
    }

    let (order_by_eliminated, reverse) = if eq_expr.is_some() {
        let only_pk = select.order_by.iter().all(|item| {
            matches!(
                resolve_order_by_target(&select.schema, &select.projections, &item.expr),
                Some((OrderByTarget::Col(col_idx), None)) if col_idx == pk_idx
            )
        });
        (!select.order_by.is_empty() && only_pk, false)
    } else if select.order_by.len() == 1 {
        if let Some((OrderByTarget::Col(col_idx), explicit_col)) = resolve_order_by_target(
            &select.schema,
            &select.projections,
            &select.order_by[0].expr,
        ) && col_idx == pk_idx
            && explicit_col.is_none_or(|c| c == Collation::Binary)
        {
            (true, select.order_by[0].direction == SortDirection::Desc)
        } else {
            (false, false)
        }
    } else {
        (false, false)
    };

    if eq_expr.is_none() && range_lower.is_none() && range_upper.is_none() && !order_by_eliminated {
        return None;
    }

    let residual = conjuncts
        .iter()
        .enumerate()
        .filter(|(i, _)| !used[*i])
        .map(|(_, e)| e.clone())
        .collect();
    Some(RowidCandidate {
        eq_expr,
        range_lower,
        range_upper,
        reverse,
        order_by_eliminated,
        residual,
    })
}

fn select_best_index(
    select: &SelectPlan,
    conjuncts: &[Expr],
    stats: &DatabaseStats,
) -> Option<IndexCandidate> {
    let seq_cost = CostModel::estimate_table_scan_cost(select, stats, conjuncts.len());
    let (table_rows, _) = CostModel::estimate_table_size(&select.schema, stats);
    let mut best: Option<IndexCandidate> = None;
    for index in &select.indexes {
        if let Some(cand) = evaluate_index_candidate(select, index, conjuncts, stats, table_rows)
            && cand.estimated_cost < seq_cost.total_cost
            && best
                .as_ref()
                .is_none_or(|b| cand.estimated_cost < b.estimated_cost)
        {
            best = Some(cand);
        }
    }
    best
}

fn split_and_conjuncts_list(expr: &Expr, out: &mut Vec<Expr>) {
    if let Expr::Binary {
        left,
        op: BinaryOp::And,
        right,
    } = expr
    {
        split_and_conjuncts_list(left, out);
        split_and_conjuncts_list(right, out);
    } else {
        out.push(expr.clone());
    }
}

pub(crate) fn expr_implies_partial_predicate(query_conjuncts: &[Expr], index_pred: &Expr) -> bool {
    if query_conjuncts.is_empty() {
        return false;
    }
    let mut required = Vec::new();
    split_and_conjuncts_list(index_pred, &mut required);
    required
        .iter()
        .all(|req| query_conjuncts.iter().any(|q| expr_implies_single(q, req)))
}

fn expr_implies_single(premise: &Expr, target: &Expr) -> bool {
    if expr_structurally_equiv(premise, target) {
        return true;
    }
    // Check `col IS NOT NULL` implied by `col = non_null`, `col > lit`, `col >= lit`, `col < lit`, `col <= lit`, `col LIKE lit`, `col GLOB lit`.
    if let Expr::Unary {
        op: UnaryOp::IsNotNull,
        expr: target_inner,
    } = target
    {
        match premise {
            Expr::Binary {
                left,
                op: BinaryOp::Eq | BinaryOp::Gt | BinaryOp::Gte | BinaryOp::Lt | BinaryOp::Lte,
                right,
            } => {
                if expr_structurally_equiv(left, target_inner) && is_non_null_literal(right) {
                    return true;
                }
                if expr_structurally_equiv(right, target_inner) && is_non_null_literal(left) {
                    return true;
                }
            }
            Expr::Like {
                expr: like_inner,
                pattern,
                negated: false,
                ..
            } => {
                if expr_structurally_equiv(like_inner, target_inner) && is_non_null_literal(pattern)
                {
                    return true;
                }
            }
            Expr::InList {
                expr: in_inner,
                list,
                negated: false,
            } if expr_structurally_equiv(in_inner, target_inner)
                && !list.is_empty()
                && list.iter().all(is_non_null_literal) =>
            {
                return true;
            }
            _ => {}
        }
    }
    // Check numeric range strengthening: `col = k` / `col > k` / `col >= k` / `col < k` / `col <= k`.
    if let (
        Expr::Binary {
            left: p_l,
            op: p_op,
            right: p_r,
        },
        Expr::Binary {
            left: t_l,
            op: t_op,
            right: t_r,
        },
    ) = (premise, target)
        && expr_structurally_equiv(p_l, t_l)
        && let (Some(pv), Some(tv)) = (literal_as_f64(p_r), literal_as_f64(t_r))
    {
        return match (p_op, t_op) {
            (BinaryOp::Eq, BinaryOp::Gt) => pv > tv,
            (BinaryOp::Eq | BinaryOp::Gt | BinaryOp::Gte, BinaryOp::Gte)
            | (BinaryOp::Gt, BinaryOp::Gt) => pv >= tv,
            (BinaryOp::Gte, BinaryOp::Gt) | (BinaryOp::Eq | BinaryOp::Lte, BinaryOp::Lt) => {
                if *p_op == BinaryOp::Gte {
                    pv > tv
                } else {
                    pv < tv
                }
            }
            (BinaryOp::Eq | BinaryOp::Lt | BinaryOp::Lte, BinaryOp::Lte)
            | (BinaryOp::Lt, BinaryOp::Lt) => pv <= tv,
            _ => false,
        };
    }
    false
}

fn is_non_null_literal(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal(Literal::Integer(_) | Literal::Real(_) | Literal::Text(_) | Literal::Blob(_))
    )
}

#[allow(clippy::cast_precision_loss)]
fn literal_as_f64(expr: &Expr) -> Option<f64> {
    match expr {
        Expr::Literal(Literal::Integer(i)) => Some(*i as f64),
        Expr::Literal(Literal::Real(f)) if f.is_finite() => Some(*f),
        _ => None,
    }
}

fn expr_structurally_equiv(a: &Expr, b: &Expr) -> bool {
    match (a, b) {
        (Expr::Literal(la), Expr::Literal(lb)) => la == lb,
        (
            Expr::Column {
                table: ta,
                name: na,
            },
            Expr::Column {
                table: tb,
                name: nb,
            },
        ) => {
            na.eq_ignore_ascii_case(nb)
                && match (ta, tb) {
                    (Some(x), Some(y)) => x.eq_ignore_ascii_case(y),
                    (None | Some(_), None) | (None, Some(_)) => true,
                }
        }
        (Expr::Unary { op: oa, expr: ea }, Expr::Unary { op: ob, expr: eb }) => {
            oa == ob && expr_structurally_equiv(ea, eb)
        }
        (
            Expr::Binary {
                left: la,
                op: oa,
                right: ra,
            },
            Expr::Binary {
                left: lb,
                op: ob,
                right: rb,
            },
        ) => {
            if oa == ob && expr_structurally_equiv(la, lb) && expr_structurally_equiv(ra, rb) {
                return true;
            }
            let flipped = match oa {
                BinaryOp::Eq => Some(BinaryOp::Eq),
                BinaryOp::Neq => Some(BinaryOp::Neq),
                BinaryOp::Lt => Some(BinaryOp::Gt),
                BinaryOp::Lte => Some(BinaryOp::Gte),
                BinaryOp::Gt => Some(BinaryOp::Lt),
                BinaryOp::Gte => Some(BinaryOp::Lte),
                BinaryOp::Add => Some(BinaryOp::Add),
                BinaryOp::Mul => Some(BinaryOp::Mul),
                _ => None,
            };
            flipped.is_some_and(|f| {
                f == *ob && expr_structurally_equiv(la, rb) && expr_structurally_equiv(ra, lb)
            })
        }
        (
            Expr::Function {
                name: na,
                args: aa,
                wildcard: wa,
                distinct: da,
                filter: fa,
            },
            Expr::Function {
                name: nb,
                args: ab,
                wildcard: wb,
                distinct: db,
                filter: fb,
            },
        ) => {
            na.eq_ignore_ascii_case(nb)
                && wa == wb
                && da == db
                && aa.len() == ab.len()
                && aa
                    .iter()
                    .zip(ab.iter())
                    .all(|(x, y)| expr_structurally_equiv(x, y))
                && match (fa, fb) {
                    (Some(x), Some(y)) => expr_structurally_equiv(x, y),
                    (None, None) => true,
                    _ => false,
                }
        }
        _ => false,
    }
}

#[allow(clippy::too_many_lines)]
fn evaluate_index_candidate(
    select: &SelectPlan,
    index: &IndexSchema,
    conjuncts: &[Expr],
    stats: &DatabaseStats,
    table_rows: f64,
) -> Option<IndexCandidate> {
    if let Some(ref pred) = index.where_clause
        && !expr_implies_partial_predicate(conjuncts, pred)
    {
        return None;
    }
    let mut used = vec![false; conjuncts.len()];
    let mut eq_prefix = Vec::new();
    let outer_scope = Some(OuterBoundScope {
        table_cols: &select.output_columns,
        table_qualifier: &select.from_qualifier,
    });

    for idx_col in &index.columns {
        if let Some(col_idx) = idx_col.column_index {
            let order = SeekOrder {
                declared: select.schema.columns[col_idx].collation,
                index: idx_col.collation,
            };
            let col_name = &select.schema.columns[col_idx].name;
            if let Some((c_idx, rhs)) =
                find_eq_conjunct(conjuncts, &used, col_name, outer_scope, Some(order))
            {
                used[c_idx] = true;
                eq_prefix.push(rhs);
            } else {
                break;
            }
        } else if let Some(ref idx_expr) = idx_col.expr {
            if let Some((c_idx, rhs)) = find_expr_eq_conjunct(conjuncts, &used, idx_expr) {
                used[c_idx] = true;
                eq_prefix.push(rhs);
            } else {
                break;
            }
        } else {
            break;
        }
    }

    let mut range_lower: Option<RangeBoundExpr> = None;
    let mut range_upper: Option<RangeBoundExpr> = None;
    let mut in_list: Option<Vec<Expr>> = None;
    if eq_prefix.len() < index.columns.len() {
        let range_col = &index.columns[eq_prefix.len()];
        if let Some(col_idx) = range_col.column_index {
            let col_name = &select.schema.columns[col_idx].name;
            for (c_idx, conj) in conjuncts.iter().enumerate() {
                if used[c_idx] {
                    continue;
                }
                if try_apply_range_conjunct(
                    conj,
                    col_name,
                    outer_scope,
                    Some(SeekOrder {
                        declared: select.schema.columns[col_idx].collation,
                        index: range_col.collation,
                    }),
                    &mut range_lower,
                    &mut range_upper,
                ) {
                    used[c_idx] = true;
                }
            }
            if range_lower.is_none()
                && range_upper.is_none()
                && col_is_index_compatible(&select.schema, col_idx, range_col.collation)
            {
                for (c_idx, conj) in conjuncts.iter().enumerate() {
                    if used[c_idx] {
                        continue;
                    }
                    if let Expr::InList {
                        expr,
                        list,
                        negated: false,
                    } = conj
                        && let Expr::Column { name, .. } = expr.as_ref()
                        && name.eq_ignore_ascii_case(col_name)
                        && !list.is_empty()
                        && list.iter().all(is_bind_constant_expr)
                    {
                        used[c_idx] = true;
                        in_list = Some(list.clone());
                        break;
                    }
                }
            }
        } else if let Some(ref idx_expr) = range_col.expr {
            for (c_idx, conj) in conjuncts.iter().enumerate() {
                if used[c_idx] {
                    continue;
                }
                if try_apply_expr_range_conjunct(conj, idx_expr, &mut range_lower, &mut range_upper)
                {
                    used[c_idx] = true;
                }
            }
        }
    }

    let has_bounds = !eq_prefix.is_empty()
        || range_lower.is_some()
        || range_upper.is_some()
        || in_list.is_some();
    let (order_by_eliminated, reverse) = check_order_by_alignment(
        &select.schema,
        index,
        eq_prefix.len(),
        in_list.as_deref(),
        &select.order_by,
        &select.projections,
    );

    let can_eliminate_sort = !select.order_by.is_empty() && order_by_eliminated;
    if !has_bounds && !can_eliminate_sort {
        return None;
    }

    let residual: Vec<Expr> = conjuncts
        .iter()
        .enumerate()
        .filter(|(i, _)| !used[*i])
        .map(|(_, e)| e.clone())
        .collect();

    let covering = is_covering_index(&select.schema, index, select, &residual);
    let idx_stats = stats.index(&select.schema.name, &index.name);
    let lower_null = range_lower
        .as_ref()
        .is_some_and(|b| matches!(b.expr, Expr::Literal(Literal::Null)));
    let upper_null = range_upper
        .as_ref()
        .is_some_and(|b| matches!(b.expr, Expr::Literal(Literal::Null)));
    let est_rows = {
        let base = CostModel::estimate_index_rows(
            table_rows,
            idx_stats,
            &eq_prefix,
            range_lower.is_some(),
            range_upper.is_some(),
            lower_null,
            upper_null,
        );
        if let Some(ref list) = in_list {
            let list_len = f64::from(u32::try_from(list.len()).unwrap_or(u32::MAX));
            (base * list_len * 0.05).clamp(1.0, table_rows)
        } else {
            base
        }
    };
    let est = CostModel::estimate_index_scan_cost(
        select,
        table_rows,
        est_rows,
        residual.len(),
        covering,
        order_by_eliminated,
    );

    Some(IndexCandidate {
        index: index.clone(),
        eq_prefix,
        range_lower,
        range_upper,
        in_list,
        reverse,
        order_by_eliminated,
        covering,
        residual,
        estimated_rows: est.scan_rows,
        estimated_cost: est.total_cost,
    })
}

pub(crate) fn col_is_index_compatible(
    schema: &TableSchema,
    col_idx: usize,
    collation: Collation,
) -> bool {
    schema
        .columns
        .get(col_idx)
        .is_some_and(|col| col.collation == collation)
}

fn expr_matches_index_key(a: &Expr, b: &Expr) -> bool {
    match (a, b) {
        (Expr::Column { name: na, .. }, Expr::Column { name: nb, .. }) => {
            na.eq_ignore_ascii_case(nb)
        }
        (
            Expr::Function {
                name: na,
                args: aa,
                wildcard: wa,
                distinct: da,
                filter: fa,
            },
            Expr::Function {
                name: nb,
                args: ab,
                wildcard: wb,
                distinct: db,
                filter: fb,
            },
        ) => {
            na.eq_ignore_ascii_case(nb)
                && wa == wb
                && da == db
                && aa.len() == ab.len()
                && aa.iter().zip(ab).all(|(x, y)| expr_matches_index_key(x, y))
                && match (fa.as_deref(), fb.as_deref()) {
                    (None, None) => true,
                    (Some(x), Some(y)) => expr_matches_index_key(x, y),
                    _ => false,
                }
        }
        (
            Expr::Binary {
                left: la,
                op: oa,
                right: ra,
            },
            Expr::Binary {
                left: lb,
                op: ob,
                right: rb,
            },
        ) => oa == ob && expr_matches_index_key(la, lb) && expr_matches_index_key(ra, rb),
        (Expr::Unary { op: oa, expr: ea }, Expr::Unary { op: ob, expr: eb }) => {
            oa == ob && expr_matches_index_key(ea, eb)
        }
        (
            Expr::Cast {
                expr: ea,
                type_name: ta,
            },
            Expr::Cast {
                expr: eb,
                type_name: tb,
            },
        ) => ta.eq_ignore_ascii_case(tb) && expr_matches_index_key(ea, eb),
        (
            Expr::Collate {
                expr: ea,
                collation: ca,
            },
            Expr::Collate {
                expr: eb,
                collation: cb,
            },
        ) => ca.eq_ignore_ascii_case(cb) && expr_matches_index_key(ea, eb),
        _ => a == b,
    }
}

fn find_expr_eq_conjunct(
    conjuncts: &[Expr],
    used: &[bool],
    idx_expr: &Expr,
) -> Option<(usize, Expr)> {
    for (idx, expr) in conjuncts.iter().enumerate() {
        if used[idx] {
            continue;
        }
        if let Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = expr
        {
            if expr_matches_index_key(left, idx_expr) && is_bind_constant_expr(right) {
                return Some((idx, (**right).clone()));
            }
            if expr_matches_index_key(right, idx_expr) && is_bind_constant_expr(left) {
                return Some((idx, (**left).clone()));
            }
        }
    }
    None
}

fn try_apply_expr_range_conjunct(
    expr: &Expr,
    idx_expr: &Expr,
    range_lower: &mut Option<RangeBoundExpr>,
    range_upper: &mut Option<RangeBoundExpr>,
) -> bool {
    if let Expr::Binary { left, op, right } = expr {
        let mut set_lower = |val: &Expr, inclusive: bool| -> bool {
            if !is_bind_constant_expr(val) || range_lower.is_some() {
                return false;
            }
            *range_lower = Some(RangeBoundExpr {
                expr: val.clone(),
                inclusive,
            });
            true
        };
        let mut set_upper = |val: &Expr, inclusive: bool| -> bool {
            if !is_bind_constant_expr(val) || range_upper.is_some() {
                return false;
            }
            *range_upper = Some(RangeBoundExpr {
                expr: val.clone(),
                inclusive,
            });
            true
        };
        if expr_matches_index_key(left, idx_expr) {
            return match op {
                BinaryOp::Gt => set_lower(right, false),
                BinaryOp::Gte => set_lower(right, true),
                BinaryOp::Lt => set_upper(right, false),
                BinaryOp::Lte => set_upper(right, true),
                _ => false,
            };
        }
        if expr_matches_index_key(right, idx_expr) {
            return match op {
                BinaryOp::Lt => set_lower(left, false),
                BinaryOp::Lte => set_lower(left, true),
                BinaryOp::Gt => set_upper(left, false),
                BinaryOp::Gte => set_upper(left, true),
                _ => false,
            };
        }
    }
    false
}

#[derive(Clone, Copy)]
struct OuterBoundScope<'a> {
    table_cols: &'a [BoundColumn],
    table_qualifier: &'a str,
}

fn col_matches_target(
    table: Option<&str>,
    name: &str,
    col_name: &str,
    outer_scope: Option<OuterBoundScope<'_>>,
) -> bool {
    name.eq_ignore_ascii_case(col_name)
        && match (table, outer_scope) {
            (Some(q), Some(scope)) => q.eq_ignore_ascii_case(scope.table_qualifier),
            _ => true,
        }
}

// Explicit COLLATE on either operand overrides the declared column
// collation. Strip it only after verifying the actual index ordering.
#[derive(Clone, Copy)]
struct SeekOrder {
    declared: Collation,
    index: Collation,
}
fn seek_operands<'a>(
    lhs: &'a Expr,
    rhs: &'a Expr,
    order: Option<SeekOrder>,
) -> Option<(&'a Expr, &'a Expr)> {
    let Some(order) = order else {
        return Some((lhs, rhs));
    };
    let strip = |expr: &'a Expr| match expr {
        Expr::Collate { expr, collation } => (expr.as_ref(), Some(collation)),
        _ => (expr, None),
    };
    let (l, lc) = strip(lhs);
    let (r, rc) = strip(rhs);
    let actual = match lc.or(rc) {
        Some(c) => parse_collation_name(c)?,
        None => order.declared,
    };
    (actual == order.index).then_some((l, r))
}

fn find_eq_conjunct(
    conjuncts: &[Expr],
    used: &[bool],
    col_name: &str,
    outer_scope: Option<OuterBoundScope<'_>>,
    order: Option<SeekOrder>,
) -> Option<(usize, Expr)> {
    for (idx, expr) in conjuncts.iter().enumerate() {
        if used[idx] {
            continue;
        }
        if let Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = expr
        {
            let Some(pair) = seek_operands(left, right, order) else {
                continue;
            };
            match pair {
                (Expr::Column { table, name }, val)
                    if col_matches_target(table.as_deref(), name, col_name, outer_scope)
                        && is_seek_bound_expr(val, outer_scope) =>
                {
                    return Some((idx, val.clone()));
                }
                (val, Expr::Column { table, name })
                    if col_matches_target(table.as_deref(), name, col_name, outer_scope)
                        && is_seek_bound_expr(val, outer_scope) =>
                {
                    return Some((idx, val.clone()));
                }
                _ => {}
            }
        } else if let Expr::Unary {
            op: crate::sql::UnaryOp::IsNull,
            expr: inner,
        } = expr
            && order.is_none_or(|o| o.index == o.declared)
            && let Expr::Column { table, name } = inner.as_ref()
            && col_matches_target(table.as_deref(), name, col_name, outer_scope)
        {
            return Some((
                idx,
                Expr::Unary {
                    op: crate::sql::UnaryOp::IsNull,
                    expr: Box::new(Expr::Literal(Literal::Null)),
                },
            ));
        }
    }
    None
}

fn try_apply_range_conjunct(
    expr: &Expr,
    col_name: &str,
    outer_scope: Option<OuterBoundScope<'_>>,
    order: Option<SeekOrder>,
    range_lower: &mut Option<RangeBoundExpr>,
    range_upper: &mut Option<RangeBoundExpr>,
) -> bool {
    if let Expr::Between {
        expr: sub,
        low,
        high,
        negated: false,
    } = expr
        && order.is_none_or(|o| o.index == o.declared)
        && !matches!(low.as_ref(), Expr::Collate { .. })
        && !matches!(high.as_ref(), Expr::Collate { .. })
        && let Expr::Column { table, name } = sub.as_ref()
        && col_matches_target(table.as_deref(), name, col_name, outer_scope)
        && is_seek_bound_expr(low, outer_scope)
        && is_seek_bound_expr(high, outer_scope)
        && range_lower.is_none()
        && range_upper.is_none()
    {
        *range_lower = Some(RangeBoundExpr {
            expr: (**low).clone(),
            inclusive: true,
        });
        *range_upper = Some(RangeBoundExpr {
            expr: (**high).clone(),
            inclusive: true,
        });
        return true;
    }

    let Expr::Binary { left, op, right } = expr else {
        return false;
    };

    let Some((left, right)) = seek_operands(left, right, order) else {
        return false;
    };
    let (bound_is_lower, inclusive, val_expr) = match (left, op, right) {
        (Expr::Column { table, name }, BinaryOp::Gt, val)
            if col_matches_target(table.as_deref(), name, col_name, outer_scope)
                && is_seek_bound_expr(val, outer_scope) =>
        {
            (true, false, val.clone())
        }
        (Expr::Column { table, name }, BinaryOp::Gte, val)
            if col_matches_target(table.as_deref(), name, col_name, outer_scope)
                && is_seek_bound_expr(val, outer_scope) =>
        {
            (true, true, val.clone())
        }
        (Expr::Column { table, name }, BinaryOp::Lt, val)
            if col_matches_target(table.as_deref(), name, col_name, outer_scope)
                && is_seek_bound_expr(val, outer_scope) =>
        {
            (false, false, val.clone())
        }
        (Expr::Column { table, name }, BinaryOp::Lte, val)
            if col_matches_target(table.as_deref(), name, col_name, outer_scope)
                && is_seek_bound_expr(val, outer_scope) =>
        {
            (false, true, val.clone())
        }
        (val, BinaryOp::Lt, Expr::Column { table, name })
            if col_matches_target(table.as_deref(), name, col_name, outer_scope)
                && is_seek_bound_expr(val, outer_scope) =>
        {
            (true, false, val.clone())
        }
        (val, BinaryOp::Lte, Expr::Column { table, name })
            if col_matches_target(table.as_deref(), name, col_name, outer_scope)
                && is_seek_bound_expr(val, outer_scope) =>
        {
            (true, true, val.clone())
        }
        (val, BinaryOp::Gt, Expr::Column { table, name })
            if col_matches_target(table.as_deref(), name, col_name, outer_scope)
                && is_seek_bound_expr(val, outer_scope) =>
        {
            (false, false, val.clone())
        }
        (val, BinaryOp::Gte, Expr::Column { table, name })
            if col_matches_target(table.as_deref(), name, col_name, outer_scope)
                && is_seek_bound_expr(val, outer_scope) =>
        {
            (false, true, val.clone())
        }
        _ => return false,
    };

    if bound_is_lower && range_lower.is_none() {
        *range_lower = Some(RangeBoundExpr {
            expr: val_expr,
            inclusive,
        });
        true
    } else if !bound_is_lower && range_upper.is_none() {
        *range_upper = Some(RangeBoundExpr {
            expr: val_expr,
            inclusive,
        });
        true
    } else {
        false
    }
}

fn parse_collation_name(name: &str) -> Option<Collation> {
    if name.eq_ignore_ascii_case("BINARY") {
        Some(Collation::Binary)
    } else if name.eq_ignore_ascii_case("NOCASE") {
        Some(Collation::NoCase)
    } else if name.eq_ignore_ascii_case("RTRIM") {
        Some(Collation::Rtrim)
    } else {
        crate::udf::collation(name)
    }
}

#[derive(Clone)]
enum OrderByTarget<'a> {
    Col(usize),
    Expr(&'a Expr),
}

fn resolve_order_by_target<'a>(
    schema: &TableSchema,
    projections: &'a [ProjectedColumn],
    expr: &'a Expr,
) -> Option<(OrderByTarget<'a>, Option<Collation>)> {
    let (inner, explicit_collation) = match expr {
        Expr::Collate { expr, collation } => {
            (expr.as_ref(), Some(parse_collation_name(collation)?))
        }
        other => (other, None),
    };
    if let Expr::Column { table, name } = inner {
        let resolved_expr = if table.is_none()
            && let Some(proj) = projections
                .iter()
                .find(|p| p.name.eq_ignore_ascii_case(name))
        {
            &proj.expr
        } else {
            inner
        };
        if let Expr::Column { name: col_name, .. } = resolved_expr {
            return schema
                .column_index(col_name)
                .map(|idx| (OrderByTarget::Col(idx), explicit_collation));
        }
        return Some((OrderByTarget::Expr(resolved_expr), explicit_collation));
    }
    Some((OrderByTarget::Expr(inner), explicit_collation))
}

fn check_order_by_alignment(
    schema: &TableSchema,
    index: &IndexSchema,
    eq_len: usize,
    in_list: Option<&[Expr]>,
    order_by: &[OrderByItem],
    projections: &[ProjectedColumn],
) -> (bool, bool) {
    if order_by.is_empty() {
        return (false, false);
    }

    let mut suffix_terms = Vec::with_capacity(order_by.len());
    for item in order_by {
        let Some((target, explicit_collation)) =
            resolve_order_by_target(schema, projections, &item.expr)
        else {
            return (false, false);
        };
        let fixed_by_eq =
            index.columns[..eq_len]
                .iter()
                .any(|c| match (&target, c.column_index, &c.expr) {
                    (OrderByTarget::Col(col_idx), Some(ic_idx), _) => *col_idx == ic_idx,
                    (OrderByTarget::Expr(e), None, Some(ic_expr)) => {
                        expr_matches_index_key(e, ic_expr)
                    }
                    _ => false,
                });
        if fixed_by_eq {
            continue;
        }
        if !item.nulls_match_default() {
            return (false, false);
        }
        suffix_terms.push((
            target,
            explicit_collation,
            item.direction == SortDirection::Desc,
        ));
    }

    if suffix_terms.is_empty() {
        return (true, false);
    }

    if in_list.is_some_and(|list| list.len() > 1) && suffix_terms.len() > 1 {
        return (false, false);
    }

    let remaining_index = &index.columns[eq_len..];
    if suffix_terms.len() > remaining_index.len() {
        return (false, false);
    }

    let mut all_forward = true;
    let mut all_reverse = true;
    for (idx_col, (target, explicit_col, ord_desc)) in remaining_index.iter().zip(&suffix_terms) {
        let matches = match (target, idx_col.column_index, &idx_col.expr) {
            (OrderByTarget::Col(ord_col), Some(ic_idx), _) => {
                *ord_col == ic_idx
                    && (explicit_col.is_some()
                        || col_is_index_compatible(schema, ic_idx, idx_col.collation))
            }
            (OrderByTarget::Expr(e), None, Some(ic_expr)) => expr_matches_index_key(e, ic_expr),
            _ => false,
        };
        if !matches || explicit_col.is_some_and(|c| c != idx_col.collation) {
            return (false, false);
        }
        if idx_col.descending == *ord_desc {
            all_reverse = false;
        } else {
            all_forward = false;
        }
    }

    if all_forward {
        (true, false)
    } else if all_reverse {
        (true, true)
    } else {
        (false, false)
    }
}

fn is_covering_index(
    schema: &TableSchema,
    index: &IndexSchema,
    select: &SelectPlan,
    residual: &[Expr],
) -> bool {
    let rowid_alias = schema.rowid_alias_index();
    let mut needed_cols = Vec::new();
    for proj in &select.projections {
        collect_expr_col_indices(&proj.expr, schema, &mut needed_cols);
    }
    for expr in residual {
        collect_expr_col_indices(expr, schema, &mut needed_cols);
    }
    for gb in &select.group_by {
        collect_expr_col_indices(gb, schema, &mut needed_cols);
    }
    if let Some(ref having) = select.having {
        collect_expr_col_indices(having, schema, &mut needed_cols);
    }
    for item in &select.order_by {
        collect_expr_col_indices(&item.expr, schema, &mut needed_cols);
    }
    for sq in &select.subqueries {
        if sq.is_correlated {
            collect_logical_plan_col_indices(
                &sq.plan,
                schema,
                Some(select.from_qualifier.as_str()),
                &mut needed_cols,
            );
        }
    }

    needed_cols.into_iter().all(|col_idx| {
        Some(col_idx) == rowid_alias
            || index
                .columns
                .iter()
                .any(|ic| ic.column_index == Some(col_idx))
    })
}

fn collect_logical_plan_col_indices(
    plan: &LogicalPlan,
    schema: &TableSchema,
    qualifier: Option<&str>,
    out: &mut Vec<usize>,
) {
    match plan {
        LogicalPlan::Select(sel) => {
            for proj in &sel.projections {
                collect_subquery_expr_col_indices(&proj.expr, schema, qualifier, out);
            }
            if let Some(ref f) = sel.filter {
                collect_subquery_expr_col_indices(f, schema, qualifier, out);
            }
            for join in &sel.joins {
                if let Some(ref on) = join.on {
                    collect_subquery_expr_col_indices(on, schema, qualifier, out);
                }
            }
            for gb in &sel.group_by {
                collect_subquery_expr_col_indices(gb, schema, qualifier, out);
            }
            if let Some(ref h) = sel.having {
                collect_subquery_expr_col_indices(h, schema, qualifier, out);
            }
            for item in &sel.order_by {
                collect_subquery_expr_col_indices(&item.expr, schema, qualifier, out);
            }
            for sq in &sel.subqueries {
                collect_logical_plan_col_indices(&sq.plan, schema, qualifier, out);
            }
        }
        LogicalPlan::ConstantSelect(sel) => {
            for proj in &sel.projections {
                collect_subquery_expr_col_indices(&proj.expr, schema, qualifier, out);
            }
            for sq in &sel.subqueries {
                collect_logical_plan_col_indices(&sq.plan, schema, qualifier, out);
            }
        }
        LogicalPlan::CompoundSelect(comp) => {
            collect_logical_plan_col_indices(&comp.left, schema, qualifier, out);
            collect_logical_plan_col_indices(&comp.right, schema, qualifier, out);
            for item in &comp.order_by {
                collect_subquery_expr_col_indices(&item.expr, schema, qualifier, out);
            }
        }
        LogicalPlan::WithQuery(wq) => {
            for cte in &wq.ctes {
                collect_logical_plan_col_indices(&cte.query, schema, qualifier, out);
            }
            collect_logical_plan_col_indices(&wq.body, schema, qualifier, out);
        }
        _ => {}
    }
}

fn collect_subquery_expr_col_indices(
    expr: &Expr,
    schema: &TableSchema,
    qualifier: Option<&str>,
    out: &mut Vec<usize>,
) {
    visit_expr(expr, &mut |e| {
        if let Expr::Column { table, name } = e {
            let matches_table = match table.as_deref() {
                Some(q) => {
                    qualifier.is_some_and(|qual| q.eq_ignore_ascii_case(qual))
                        || q.eq_ignore_ascii_case(&schema.name)
                }
                None => true,
            };
            if matches_table
                && let Some(idx) = schema.column_index(name)
                && !out.contains(&idx)
            {
                out.push(idx);
            }
        }
    });
}

fn collect_expr_col_indices(expr: &Expr, schema: &TableSchema, out: &mut Vec<usize>) {
    visit_expr(expr, &mut |e| {
        if let Expr::Column { name, .. } = e
            && let Some(idx) = schema.column_index(name)
            && !out.contains(&idx)
        {
            out.push(idx);
        }
    });
}

fn is_pure_factorable_expr(expr: &Expr) -> bool {
    try_visit_expr(expr, &mut |e| match e {
        Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Window(_)
        | Expr::Raise(_) => Err(()),
        Expr::Function { name, .. }
            if matches!(
                name.to_ascii_lowercase().as_str(),
                "random" | "randomblob" | "changes" | "total_changes" | "last_insert_rowid"
            ) =>
        {
            Err(())
        }
        _ => Ok(true),
    })
    .is_ok()
}

fn flatten_or_branches(expr: &Expr, out: &mut Vec<Expr>) {
    if let Expr::Binary {
        left,
        op: BinaryOp::Or,
        right,
    } = expr
    {
        flatten_or_branches(left, out);
        flatten_or_branches(right, out);
    } else {
        out.push(factor_or_conjuncts(expr));
    }
}

fn conjuncts_match(a: &Expr, b: &Expr) -> bool {
    if a == b {
        return true;
    }
    if let (
        Expr::Binary {
            left: l1,
            op: BinaryOp::Eq,
            right: r1,
        },
        Expr::Binary {
            left: l2,
            op: BinaryOp::Eq,
            right: r2,
        },
    ) = (a, b)
    {
        return (l1 == l2 && r1 == r2) || (l1 == r2 && r1 == l2);
    }
    false
}

/// Factors identical pure `AND` conjuncts shared across every branch of an `OR` tree:
/// `(A AND B1) OR (A AND B2)` -> `A AND (B1 OR B2)` (3VL-equivalent in Kleene logic).
pub(crate) fn factor_or_conjuncts(expr: &Expr) -> Expr {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => Expr::Binary {
            left: Box::new(factor_or_conjuncts(left)),
            op: BinaryOp::And,
            right: Box::new(factor_or_conjuncts(right)),
        },
        Expr::Binary {
            op: BinaryOp::Or, ..
        } => {
            let mut branches = Vec::new();
            flatten_or_branches(expr, &mut branches);
            let mut branch_conjs: Vec<Vec<Expr>> = Vec::with_capacity(branches.len());
            for b in &branches {
                let mut conjs = Vec::new();
                flatten_and(b, &mut conjs);
                branch_conjs.push(conjs);
            }
            if branch_conjs.len() < 2 {
                return branches.into_iter().next().unwrap_or_else(|| expr.clone());
            }
            let mut common = Vec::new();
            let first = branch_conjs[0].clone();
            for cand in first {
                if !is_pure_factorable_expr(&cand) {
                    continue;
                }
                if branch_conjs
                    .iter()
                    .all(|b| b.iter().any(|e| conjuncts_match(e, &cand)))
                {
                    for b in &mut branch_conjs {
                        if let Some(pos) = b.iter().position(|e| conjuncts_match(e, &cand)) {
                            b.remove(pos);
                        }
                    }
                    common.push(cand);
                }
            }
            if common.is_empty() {
                let mut iter = branches.into_iter();
                let head = iter.next().expect("non-empty branches");
                return iter.fold(head, |acc, next| Expr::Binary {
                    left: Box::new(acc),
                    op: BinaryOp::Or,
                    right: Box::new(next),
                });
            }
            let rebuilt_branches: Vec<Expr> = branch_conjs
                .into_iter()
                .map(|conjs| {
                    combine_conjuncts(&conjs).unwrap_or(Expr::Literal(Literal::Integer(1)))
                })
                .collect();
            let mut iter = rebuilt_branches.into_iter();
            let or_head = iter.next().expect("non-empty branches");
            let or_expr = iter.fold(or_head, |acc, next| Expr::Binary {
                left: Box::new(acc),
                op: BinaryOp::Or,
                right: Box::new(next),
            });
            common.push(or_expr);
            combine_conjuncts(&common).expect("non-empty common + or")
        }
        _ => expr.clone(),
    }
}

pub(crate) fn flatten_and(expr: &Expr, out: &mut Vec<Expr>) {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            flatten_and(left, out);
            flatten_and(right, out);
        }
        Expr::Binary {
            op: BinaryOp::Or, ..
        } => {
            let factored = factor_or_conjuncts(expr);
            if let Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } = factored
            {
                flatten_and(&left, out);
                flatten_and(&right, out);
            } else {
                out.push(factored);
            }
        }
        _ => out.push(expr.clone()),
    }
}

pub(crate) fn combine_conjuncts(conjuncts: &[Expr]) -> Option<Expr> {
    let mut iter = conjuncts.iter().cloned();
    let first = iter.next()?;
    Some(iter.fold(first, |acc, next| Expr::Binary {
        left: Box::new(acc),
        op: BinaryOp::And,
        right: Box::new(next),
    }))
}

fn is_seek_bound_expr(expr: &Expr, outer_scope: Option<OuterBoundScope<'_>>) -> bool {
    try_visit_expr(expr, &mut |e| match e {
        Expr::Column { table, name } => match outer_scope {
            Some(scope) => {
                let is_outer = match table.as_deref() {
                    Some(q) => !q.eq_ignore_ascii_case(scope.table_qualifier),
                    None => {
                        !matches!(
                            name.to_ascii_lowercase().as_str(),
                            "rowid" | "_rowid_" | "oid"
                        ) && !scope
                            .table_cols
                            .iter()
                            .any(|c| c.column.name.eq_ignore_ascii_case(name))
                    }
                };
                if is_outer { Ok(true) } else { Err(()) }
            }
            None => Err(()),
        },
        Expr::Function { .. }
        | Expr::Window(_)
        | Expr::Collate { .. }
        | Expr::InSubquery { .. }
        | Expr::Exists { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Raise(_) => Err(()),
        _ => Ok(true),
    })
    .is_ok()
}

fn is_bind_constant_expr(expr: &Expr) -> bool {
    is_seek_bound_expr(expr, None)
}
