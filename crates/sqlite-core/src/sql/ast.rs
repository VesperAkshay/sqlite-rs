//! SQL Abstract Syntax Tree types.

/// Lock acquisition policy for an explicit SQL transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum TransactionMode {
    /// Wait until the first database access.
    #[default]
    Deferred,
    /// Reserve the writer slot immediately.
    Immediate,
    /// Also exclude readers in rollback journal mode.
    Exclusive,
}

/// A parsed top-level SQL statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    /// `CREATE TABLE [IF NOT EXISTS] <name> (<columns...>, [<constraints...>])`
    CreateTableAs {
        /// Skip existing targets.
        if_not_exists: bool,
        /// Table name.
        name: String,
        /// Source query.
        query: Box<QueryExpr>,
    },
    /// Create a table with explicit column definitions.
    CreateTable {
        /// Whether `IF NOT EXISTS` was specified.
        if_not_exists: bool,
        /// Table name.
        name: String,
        /// Declared columns.
        columns: Vec<ColumnDef>,
        /// Table-level constraints in declaration order.
        constraints: Vec<TableConstraint>,
        /// Whether `STRICT` table mode is enabled.
        strict: bool,
        /// Whether `WITHOUT ROWID` clustered primary-key mode is enabled.
        without_rowid: bool,
        /// Original `CREATE TABLE` DDL snippet stored in `sqlite_schema.sql`.
        raw_sql: String,
    },
    /// `CREATE [UNIQUE] INDEX [IF NOT EXISTS] <name> ON <table> (<columns...>) [WHERE <expr>]`
    CreateIndex {
        /// Whether `IF NOT EXISTS` was specified.
        if_not_exists: bool,
        /// Index name.
        name: String,
        /// Target table name.
        table: String,
        /// Whether `UNIQUE` constraint enforcement was declared.
        unique: bool,
        /// Ordered indexed key columns.
        columns: Vec<IndexColumnDef>,
        /// Optional partial-index `WHERE` predicate.
        where_clause: Option<Expr>,
        /// Original `CREATE [UNIQUE] INDEX` DDL snippet stored in `sqlite_schema.sql`.
        raw_sql: String,
    },
    /// `CREATE VIEW [IF NOT EXISTS] <name> [(<columns...>)] AS <query>`
    CreateView {
        /// Whether `IF NOT EXISTS` was specified.
        if_not_exists: bool,
        /// View name.
        name: String,
        /// Optional explicit column name list.
        columns: Option<Vec<String>>,
        /// Underlying `SELECT` / compound query definition.
        query: Box<QueryExpr>,
        /// Original `CREATE VIEW` DDL snippet stored in `sqlite_schema.sql`.
        raw_sql: String,
    },
    /// `DROP TABLE [IF EXISTS] <name>`
    DropTable {
        /// Target table name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
    },
    /// `DROP INDEX [IF EXISTS] <name>`
    DropIndex {
        /// Target index name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
    },
    /// `DROP VIEW [IF EXISTS] <name>`
    DropView {
        /// Target view name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
    },
    /// `CREATE TRIGGER [IF NOT EXISTS] <name> [BEFORE|AFTER] <event> ON <table> [FOR EACH ROW] [WHEN <expr>] BEGIN <stmts>; END`
    CreateTrigger(Box<TriggerDef>),
    /// `DROP TRIGGER [IF EXISTS] <name>`
    DropTrigger {
        /// Trigger name.
        name: String,
        /// Whether `IF EXISTS` was specified.
        if_exists: bool,
    },
    /// `REINDEX [<table_or_index_name>]`
    Reindex {
        /// Optional target table or index name (`None` = reindex all).
        target: Option<String>,
    },
    /// `ALTER TABLE <table> RENAME ... | ADD [COLUMN] ...`
    AlterTable {
        /// Target table name.
        table: String,
        /// Specific schema alteration.
        action: AlterTableAction,
    },
    /// `[WITH ...] INSERT [OR <action>] INTO <table> [AS <alias>] [(columns...)] VALUES ... | SELECT ... | DEFAULT VALUES [ON CONFLICT ...] [RETURNING ...]`
    Insert {
        /// Optional `WITH` CTE clause.
        with: Option<WithClause>,
        /// Conflict resolution policy (`ABORT` by default).
        conflict_action: ConflictAction,
        /// Target table name.
        table: String,
        /// Optional target table alias for `ON CONFLICT ... DO UPDATE`.
        alias: Option<String>,
        /// Optional explicit target column list.
        columns: Option<Vec<String>>,
        /// Row source (`VALUES`, `SELECT`, or `DEFAULT VALUES`).
        source: InsertSource,
        /// Optional `ON CONFLICT` clauses in declaration order.
        on_conflict: Vec<UpsertClause>,
        /// Optional `RETURNING` projection list.
        returning: Vec<SelectItem>,
    },
    /// `UPDATE [OR <action>] <table> SET col = expr, ... [WHERE <expr>] [RETURNING ...]`
    Update {
        /// Optional `WITH` CTE clause.
        with: Option<WithClause>,
        /// Conflict resolution policy (`ABORT` by default).
        conflict_action: ConflictAction,
        /// Target table name.
        table: String,
        /// Optional target table alias.
        alias: Option<String>,
        /// Column assignments `(column_name, value_expr)`.
        assignments: Vec<(String, Expr)>,
        /// Optional `FROM` source table or subquery.
        from: Option<TableRef>,
        /// Optional `JOIN` clauses in `FROM`.
        joins: Vec<JoinClause>,
        /// Optional `WHERE` predicate.
        filter: Option<Expr>,
        /// Optional `RETURNING` projection list.
        returning: Vec<SelectItem>,
    },
    /// `[WITH ...] DELETE FROM <table> [WHERE <expr>] [RETURNING ...]`
    Delete {
        /// Optional `WITH` CTE clause.
        with: Option<WithClause>,
        /// Target table name.
        table: String,
        /// Optional `WHERE` predicate.
        filter: Option<Expr>,
        /// Optional `RETURNING` projection list.
        returning: Vec<SelectItem>,
    },
    /// `[WITH ...] SELECT ...` (including compound `UNION`/`INTERSECT`/`EXCEPT` queries).
    Select(Box<QueryExpr>),
    /// `BEGIN [TRANSACTION]`
    Begin(TransactionMode),
    /// `COMMIT [TRANSACTION]`
    Commit,
    /// `ROLLBACK [TRANSACTION]`
    Rollback,
    /// `SAVEPOINT <name>`
    Savepoint {
        /// Savepoint identifier.
        name: String,
    },
    /// `RELEASE [SAVEPOINT] <name>`
    Release {
        /// Savepoint identifier.
        name: String,
    },
    /// `ROLLBACK [TRANSACTION] TO [SAVEPOINT] <name>`
    RollbackTo {
        /// Savepoint identifier.
        name: String,
    },
    /// `EXPLAIN QUERY PLAN <statement>`
    ExplainQueryPlan(Box<Statement>),
    /// `ANALYZE [table_or_index]`
    Analyze {
        /// Optional target table or index name (`None` = entire database).
        target: Option<String>,
    },
    /// `PRAGMA [schema.]<name>[ = <arg> | (<arg>)]`
    Pragma {
        /// Optional schema qualifier (e.g. `main`).
        schema: Option<String>,
        /// Pragma name.
        name: String,
        /// Optional pragma value or argument.
        arg: Option<PragmaArg>,
    },
    /// `VACUUM [schema]`
    Vacuum {
        /// Optional output path expression.
        into: Option<Expr>,
        /// Optional target schema qualifier (`main`).
        schema: Option<String>,
    },
}

/// Argument or value passed to a `PRAGMA` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PragmaArg {
    /// Unquoted identifier or keyword (e.g. `delete`, `full`, `table_name`).
    Ident(String),
    /// Single-quoted string literal (e.g. `'table_name'`).
    String(String),
    /// Signed 64-bit integer literal.
    Integer(i64),
}

/// Single indexed column or expression specification inside a `CREATE INDEX` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexColumnDef {
    /// Column name on the target table (empty when `expr` is `Some`).
    pub column: String,
    /// Optional indexed expression (`None` for plain column keys).
    pub expr: Option<Expr>,
    /// Optional collation name (`BINARY`, `NOCASE`, `RTRIM`).
    pub collation: Option<String>,
    /// Sort direction (`ASC` default, or `DESC`).
    pub direction: SortDirection,
}

/// Trigger firing timing (`BEFORE` or `AFTER`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerTiming {
    /// Fires before the triggering DML row mutation (`BEFORE`, default).
    Before,
    /// Fires after the triggering DML row mutation (`AFTER`).
    After,
    /// Replaces DML on a view (`INSTEAD OF`).
    InsteadOf,
}

/// Trigger DML event (`INSERT`, `DELETE`, or `UPDATE [OF <cols>]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerEvent {
    /// `INSERT`.
    Insert,
    /// `DELETE`.
    Delete,
    /// `UPDATE` (empty `columns`) or `UPDATE OF <col1>, ...`.
    Update {
        /// Optional column list from `UPDATE OF ...`.
        columns: Vec<String>,
    },
}

/// Parsed `CREATE TRIGGER` definition.
#[derive(Debug, Clone, PartialEq)]
pub struct TriggerDef {
    /// Whether `IF NOT EXISTS` was specified.
    pub if_not_exists: bool,
    /// Trigger name.
    pub name: String,
    /// Firing timing (`BEFORE` or `AFTER`).
    pub timing: TriggerTiming,
    /// Firing event (`INSERT`, `DELETE`, or `UPDATE [OF ...]`).
    pub event: TriggerEvent,
    /// Target table name.
    pub table: String,
    /// Optional `WHEN <expr>` guard evaluated per row.
    pub when: Option<Expr>,
    /// Ordered DML statements inside `BEGIN ... END`.
    pub body: Vec<Statement>,
    /// Original `CREATE TRIGGER ... END` SQL persisted in `sqlite_schema.sql`.
    pub raw_sql: String,
}

/// Action inside a trigger `RAISE(...)` expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaiseAction {
    /// `RAISE(IGNORE)`.
    Ignore,
    /// `RAISE(ROLLBACK, <msg>)`.
    Rollback(String),
    /// `RAISE(ABORT, <msg>)`.
    Abort(String),
    /// `RAISE(FAIL, <msg>)`.
    Fail(String),
}

/// Action inside an `ALTER TABLE` statement.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum AlterTableAction {
    /// `RENAME TO <new_name>`
    RenameTable {
        /// New table name.
        new_name: String,
    },
    /// `RENAME [COLUMN] <old_name> TO <new_name>`
    RenameColumn {
        /// Existing column name.
        old_name: String,
        /// New column name.
        new_name: String,
    },
    /// `ADD [COLUMN] <column_def>`
    AddColumn {
        /// Parsed column definition.
        column: ColumnDef,
        /// Original SQL fragment for the added column definition.
        raw_col_def: String,
    },
    /// `DROP [COLUMN] <column_name>`
    DropColumn {
        /// Column name to drop.
        name: String,
    },
}

/// Storage mode for a `GENERATED ALWAYS AS (...)` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GeneratedKind {
    /// Computed on read and omitted from on-disk table record payloads (`VIRTUAL`, default).
    Virtual,
    /// Computed on write and stored in on-disk table record payloads (`STORED`).
    Stored,
}

/// Generated column expression and storage mode (`[GENERATED ALWAYS] AS (<expr>) [VIRTUAL|STORED]`).
#[derive(Debug, Clone, PartialEq)]
pub struct GeneratedColumnDef {
    /// Expression evaluated for this generated column.
    pub expr: Expr,
    /// `VIRTUAL` (default) or `STORED`.
    pub kind: GeneratedKind,
}

/// Column definition inside a `CREATE TABLE` or `ALTER TABLE ... ADD COLUMN` statement.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::struct_excessive_bools)]
pub struct ColumnDef {
    /// Column name.
    pub name: String,
    /// Declared type string (e.g. `"INTEGER"`, `"TEXT"`), empty if omitted.
    pub data_type: String,
    /// Whether `PRIMARY KEY` was specified on this column.
    pub primary_key: bool,
    /// Whether `DESC` was specified on a column-level `PRIMARY KEY`.
    pub pk_desc: bool,
    /// Whether `AUTOINCREMENT` was specified on this `PRIMARY KEY` column.
    pub autoincrement: bool,
    /// 1-based ordinal within the table's `PRIMARY KEY` (`0` if not in PK).
    pub pk_ordinal: u16,
    /// Whether `NOT NULL` was specified on this column.
    pub not_null: bool,
    /// Whether `UNIQUE` was specified on this column.
    pub unique: bool,
    /// Optional constant `DEFAULT` literal specified on this column.
    pub default_value: Option<Literal>,
    /// Uncoerced SQL representation of the `DEFAULT` value for `PRAGMA table_info.dflt_value`.
    pub default_sql: Option<String>,
    /// Non-literal default evaluated for each inserted row.
    pub default_expr: Option<Box<Expr>>,
    /// Optional column collation (`BINARY`, `NOCASE`, `RTRIM`).
    pub collation: Option<String>,
    /// Column-level `CHECK (<expr>)` constraints.
    pub checks: Vec<Expr>,
    /// Column-level `REFERENCES ...` foreign key constraints.
    pub foreign_keys: Vec<ForeignKeyDef>,
    /// Optional `GENERATED ALWAYS AS (...) [VIRTUAL | STORED]` definition.
    pub generated: Option<GeneratedColumnDef>,
}

/// Referential action for `ON DELETE` or `ON UPDATE` in a `FOREIGN KEY` constraint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ForeignKeyAction {
    /// `NO ACTION` (default).
    #[default]
    NoAction,
    /// `RESTRICT`.
    Restrict,
    /// `SET NULL`.
    SetNull,
    /// `SET DEFAULT`.
    SetDefault,
    /// `CASCADE`.
    Cascade,
}

impl ForeignKeyAction {
    /// Returns the SQLite `PRAGMA foreign_key_list` string representation.
    #[must_use]
    pub const fn as_pragma_str(self) -> &'static str {
        match self {
            Self::NoAction => "NO ACTION",
            Self::Restrict => "RESTRICT",
            Self::SetNull => "SET NULL",
            Self::SetDefault => "SET DEFAULT",
            Self::Cascade => "CASCADE",
        }
    }
}

/// Parsed `REFERENCES <parent_table> [(<parent_cols...>)] [ON DELETE ...] [ON UPDATE ...]` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyDef {
    /// Referenced parent table name.
    pub parent_table: String,
    /// Referenced parent column names (`None` = parent `PRIMARY KEY`).
    pub parent_columns: Option<Vec<String>>,
    /// Action taken on parent row deletion.
    pub on_delete: ForeignKeyAction,
    /// Action taken on parent key update.
    pub on_update: ForeignKeyAction,
    /// Parsed `MATCH <name>` clause (`NONE` if omitted).
    pub match_clause: String,
    /// Whether the constraint is `DEFERRABLE` (false by default / `NOT DEFERRABLE`).
    pub deferrable: bool,
    /// Whether `INITIALLY DEFERRED` was specified.
    pub initially_deferred: bool,
}

/// Table-level constraint inside a `CREATE TABLE` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum TableConstraint {
    /// `[CONSTRAINT <name>] PRIMARY KEY (col [COLLATE ...] [ASC|DESC], ...)`
    PrimaryKey {
        /// Optional constraint name.
        name: Option<String>,
        /// Ordered key columns.
        columns: Vec<IndexColumnDef>,
    },
    /// `[CONSTRAINT <name>] UNIQUE (col [COLLATE ...] [ASC|DESC], ...)`
    Unique {
        /// Optional constraint name.
        name: Option<String>,
        /// Ordered unique columns.
        columns: Vec<IndexColumnDef>,
    },
    /// `[CONSTRAINT <name>] CHECK (<expr>)`
    Check {
        /// Optional constraint name.
        name: Option<String>,
        /// Boolean check expression.
        expr: Expr,
    },
    /// `[CONSTRAINT <name>] FOREIGN KEY (cols...) REFERENCES ...`
    ForeignKey {
        /// Optional constraint name.
        name: Option<String>,
        /// Child table column names.
        columns: Vec<String>,
        /// Target parent table and referential actions.
        fk: ForeignKeyDef,
    },
}

/// SQLite `ON CONFLICT` / `INSERT OR ...` / `UPDATE OR ...` resolution policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConflictAction {
    /// Statement-atomic rollback on constraint violation (default).
    #[default]
    Abort,
    /// Keep prior rows in statement, stop and error on failing row.
    Fail,
    /// Skip conflicting row and continue.
    Ignore,
    /// Delete conflicting rows and insert/update replacement row.
    Replace,
    /// Roll back the entire active transaction on constraint violation.
    Rollback,
}

/// Row source for an `INSERT` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum InsertSource {
    /// `VALUES (...), ...`
    Values(Vec<Vec<Expr>>),
    /// `SELECT ...` (including `WITH` and compound queries).
    Select(Box<QueryExpr>),
    /// `DEFAULT VALUES`
    DefaultValues,
}

/// Single `ON CONFLICT` upsert clause on an `INSERT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct UpsertClause {
    /// Optional conflict target (`None` only valid with `DO NOTHING`).
    pub target: Option<UpsertTarget>,
    /// Conflict resolution action.
    pub action: UpsertAction,
}

/// Conflict target specification inside `ON CONFLICT (<cols...>) [WHERE <expr>]`.
#[derive(Debug, Clone, PartialEq)]
pub struct UpsertTarget {
    /// Target indexed columns.
    pub columns: Vec<UpsertTargetColumn>,
    /// Optional partial-index `WHERE` predicate.
    pub where_clause: Option<Expr>,
}

/// Single column in an `ON CONFLICT` target list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpsertTargetColumn {
    /// Column name.
    pub name: String,
    /// Optional explicit collation override.
    pub collation: Option<String>,
}

/// Action to execute on an `ON CONFLICT` match.
#[derive(Debug, Clone, PartialEq)]
pub enum UpsertAction {
    /// `DO NOTHING`
    DoNothing,
    /// `DO UPDATE SET col = expr, ... [WHERE <expr>]`
    DoUpdate {
        /// Column assignments `(column_name, value_expr)`.
        assignments: Vec<(String, Expr)>,
        /// Optional `WHERE` predicate controlling whether the update applies.
        where_clause: Option<Expr>,
    },
}

/// Compound set operator between two `SELECT` arms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompoundOp {
    /// `UNION` (deduplicating).
    Union,
    /// `UNION ALL` (preserving duplicates).
    UnionAll,
    /// `INTERSECT` (deduplicating).
    Intersect,
    /// `EXCEPT` (deduplicating).
    Except,
}

/// Body of a query expression: either a single `SELECT` or a left-associative compound tree.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryBody {
    /// Single `SELECT` arm.
    Select(Box<SelectStatement>),
    /// Left-associative compound query `(left <op> right)`.
    Compound {
        /// Left-hand query body.
        left: Box<QueryBody>,
        /// Compound set operator.
        op: CompoundOp,
        /// Right-hand `SELECT` arm.
        right: Box<SelectStatement>,
    },
}

/// Single Common Table Expression definition in a `WITH` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct CteDef {
    /// CTE name.
    pub name: String,
    /// Optional explicit column rename list.
    pub columns: Option<Vec<String>>,
    /// Optional materialization hint (`Some(true)` = `MATERIALIZED`, `Some(false)` = `NOT MATERIALIZED`).
    pub materialized: Option<bool>,
    /// CTE body query.
    pub query: Box<QueryExpr>,
}

/// `WITH [RECURSIVE] cte1 AS (...), ...` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct WithClause {
    /// Whether `RECURSIVE` was specified.
    pub recursive: bool,
    /// Ordered CTE definitions.
    pub ctes: Vec<CteDef>,
}

/// Full query expression with optional `WITH` clause, body, and trailing `ORDER BY`/`LIMIT`/`OFFSET`.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryExpr {
    /// Optional `WITH` clause.
    pub with: Option<WithClause>,
    /// Single `SELECT` or compound query body.
    pub body: QueryBody,
    /// Compound-level `ORDER BY` (empty for single `SELECT`, where `SelectStatement::order_by` is used).
    pub order_by: Vec<OrderByItem>,
    /// Compound-level `LIMIT`.
    pub limit: Option<Expr>,
    /// Compound-level `OFFSET`.
    pub offset: Option<Expr>,
}

/// Parsed body of a `SELECT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectStatement {
    /// Whether `DISTINCT` duplicate elimination is active.
    pub distinct: bool,
    /// Projected columns or wildcards.
    pub columns: Vec<SelectItem>,
    /// Primary `FROM` table reference (`None` for tableless `SELECT <expr>`).
    pub from: Option<TableRef>,
    /// Optional `JOIN` clauses.
    pub joins: Vec<JoinClause>,
    /// Optional `WHERE` predicate.
    pub filter: Option<Expr>,
    /// Optional `GROUP BY` expressions.
    pub group_by: Vec<Expr>,
    /// Optional `HAVING` post-aggregation predicate.
    pub having: Option<Expr>,
    /// Optional named `WINDOW <name> AS (...)` definitions.
    pub windows: Vec<NamedWindowDef>,
    /// Optional `ORDER BY` sort keys.
    pub order_by: Vec<OrderByItem>,
    /// Optional `LIMIT` row count expression.
    pub limit: Option<Expr>,
    /// Optional `OFFSET` row skip expression.
    pub offset: Option<Expr>,
}

/// Table or derived-table reference with optional alias in a `FROM` or `JOIN` clause.
#[derive(Debug, Clone, PartialEq)]
pub enum TableRef {
    /// A named table function with one argument list, or anonymous VALUES rows.
    Rows {
        /// Registered function, absent for VALUES.
        name: Option<String>,
        /// Expressions in source order.
        rows: Vec<Vec<Expr>>,
        /// Optional range variable.
        alias: Option<String>,
    },
    /// Named catalog table or CTE.
    Table {
        /// Catalog table or CTE name.
        name: String,
        /// Optional correlation alias (e.g., `d` in `departments d`).
        alias: Option<String>,
    },
    /// Derived table subquery `(SELECT ...) [[AS] alias]`.
    Subquery {
        /// Subquery expression.
        query: Box<QueryExpr>,
        /// Optional alias.
        alias: Option<String>,
    },
}

/// Supported SQL join variants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    /// `INNER JOIN` (or bare `JOIN`).
    Inner,
    /// `LEFT [OUTER] JOIN`.
    Left,
    /// RIGHT [OUTER] JOIN.
    Right,
    /// FULL [OUTER] JOIN.
    Full,
}

impl JoinType {
    pub(crate) const fn preserves_left(self) -> bool {
        matches!(self, Self::Left | Self::Full)
    }
    pub(crate) const fn preserves_right(self) -> bool {
        matches!(self, Self::Right | Self::Full)
    }
}

/// Column matching requested by a join.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoinColumns {
    /// Match all shared column names.
    Natural,
    /// Explicit USING list.
    Using(Vec<String>),
}

/// Single `JOIN` clause attached to a `SELECT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinClause {
    /// Optional merged output columns.
    pub columns: Option<JoinColumns>,
    /// CROSS JOIN is a join-order barrier.
    pub cross: bool,
    /// Join flavor.
    pub join_type: JoinType,
    /// Joined right-hand table reference.
    pub table: TableRef,
    /// Optional `ON` join predicate.
    pub on: Option<Expr>,
}

/// Projection item inside a `SELECT` list.
#[derive(Debug, Clone, PartialEq)]
pub enum SelectItem {
    /// `SELECT *` or `SELECT table.*`
    Wildcard {
        /// Optional table/alias qualifier (`None` = `*`, `Some(t)` = `t.*`).
        table: Option<String>,
    },
    /// Expression with optional `AS alias`.
    Expr {
        /// Expression to evaluate.
        expr: Expr,
        /// Optional output column alias.
        alias: Option<String>,
    },
}

/// Sort direction for `ORDER BY`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDirection {
    /// Ascending order (`ASC`, default).
    Asc,
    /// Descending order (`DESC`).
    Desc,
}

/// Null ordering for `ORDER BY`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullsOrder {
    /// `NULL` values sort before non-`NULL` values (`NULLS FIRST`).
    First,
    /// `NULL` values sort after non-`NULL` values (`NULLS LAST`).
    Last,
}

/// Single `ORDER BY` clause term.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderByItem {
    /// Expression to sort by.
    pub expr: Expr,
    /// Sort direction.
    pub direction: SortDirection,
    /// Explicit null ordering (`None` uses SQLite's default: `FIRST` for `ASC`, `LAST` for `DESC`).
    pub nulls: Option<NullsOrder>,
}

impl OrderByItem {
    /// Returns the effective null ordering (`NullsOrder::First` for `ASC` by default,
    /// `NullsOrder::Last` for `DESC` by default).
    #[must_use]
    pub const fn effective_nulls(&self) -> NullsOrder {
        match self.nulls {
            Some(nulls) => nulls,
            None => match self.direction {
                SortDirection::Asc => NullsOrder::First,
                SortDirection::Desc => NullsOrder::Last,
            },
        }
    }

    /// Returns `true` when the effective null ordering matches SQLite's native index order
    /// (`ASC` -> `NULLS FIRST`, `DESC` -> `NULLS LAST`).
    #[must_use]
    pub const fn nulls_match_default(&self) -> bool {
        match (self.direction, self.nulls) {
            (_, None)
            | (SortDirection::Asc, Some(NullsOrder::First))
            | (SortDirection::Desc, Some(NullsOrder::Last)) => true,
            (SortDirection::Asc, Some(NullsOrder::Last))
            | (SortDirection::Desc, Some(NullsOrder::First)) => false,
        }
    }
}

/// Frame unit for a window specification (`ROWS`, `RANGE`, or `GROUPS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFrameUnits {
    /// Physical row offset frame (`ROWS`).
    Rows,
    /// Logical value-range frame (`RANGE`).
    Range,
    /// Peer-group offset frame (`GROUPS`).
    Groups,
}

/// Single frame boundary inside a window frame specification.
#[derive(Debug, Clone, PartialEq)]
pub enum WindowFrameBound {
    /// `UNBOUNDED PRECEDING`.
    UnboundedPreceding,
    /// `<expr> PRECEDING`.
    Preceding(Box<Expr>),
    /// `CURRENT ROW`.
    CurrentRow,
    /// `<expr> FOLLOWING`.
    Following(Box<Expr>),
    /// `UNBOUNDED FOLLOWING`.
    UnboundedFollowing,
}

/// Frame exclusion mode (`EXCLUDE ...`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFrameExclude {
    /// `EXCLUDE NO OTHERS` (default).
    NoOthers,
    /// `EXCLUDE CURRENT ROW`.
    CurrentRow,
    /// `EXCLUDE GROUP`.
    Group,
    /// `EXCLUDE TIES`.
    Ties,
}

/// Window frame clause (`ROWS|RANGE|GROUPS ...`).
#[derive(Debug, Clone, PartialEq)]
pub struct WindowFrame {
    /// Frame unit (`ROWS`, `RANGE`, `GROUPS`).
    pub units: WindowFrameUnits,
    /// Starting frame bound.
    pub start: WindowFrameBound,
    /// Ending frame bound (defaults to `CURRENT ROW` when `BETWEEN` is omitted).
    pub end: WindowFrameBound,
    /// Frame exclusion mode.
    pub exclude: WindowFrameExclude,
}

/// Window specification inside `OVER (...)` or `WINDOW w AS (...)`.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowSpec {
    /// Optional base window name for chaining (`OVER (w1 ORDER BY ...)`).
    pub base_window: Option<String>,
    /// `PARTITION BY` expressions.
    pub partition_by: Vec<Expr>,
    /// `ORDER BY` items.
    pub order_by: Vec<OrderByItem>,
    /// Optional explicit frame specification.
    pub frame: Option<WindowFrame>,
}

/// Target of an `OVER` clause (`OVER w` or `OVER (...)`).
#[derive(Debug, Clone, PartialEq)]
pub enum WindowRef {
    /// Named window reference (`OVER w`).
    Named(String),
    /// Inline window specification (`OVER (...)`).
    Inline(WindowSpec),
}

/// Named window definition (`WINDOW w AS (...)`) on a `SELECT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct NamedWindowDef {
    /// Window identifier.
    pub name: String,
    /// Window specification.
    pub spec: WindowSpec,
}

/// Window function call (`fn(...) [FILTER (WHERE ...)] OVER ...`).
#[derive(Debug, Clone, PartialEq)]
pub struct WindowCall {
    /// Function name (ranking, value, or aggregate).
    pub name: String,
    /// Argument expressions (`empty` when `wildcard` is `true`).
    pub args: Vec<Expr>,
    /// `true` for `COUNT(*)`.
    pub wildcard: bool,
    /// `true` when `DISTINCT` modifier was supplied inside arguments.
    pub distinct: bool,
    /// Optional `FILTER (WHERE <expr>)` predicate.
    pub filter: Option<Box<Expr>>,
    /// `OVER` window reference or inline specification.
    pub over: WindowRef,
}

/// SQL expression AST node.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// Literal constant (`NULL`, integer, float, or text).
    Literal(Literal),
    /// Bound SQL parameter placeholder (`0`-based slot index).
    Parameter {
        /// Zero-based index into bound parameters slice.
        index: usize,
        /// Optional named parameter (`:a`, `@a`, `$a`) preserving its prefix.
        name: Option<String>,
    },
    /// Unqualified or qualified column reference (`col` or `table.col`).
    Column {
        /// Optional table qualifier.
        table: Option<String>,
        /// Column name.
        name: String,
    },
    /// Function or aggregate invocation (e.g. `COUNT(*)`, `COUNT(DISTINCT col) FILTER (WHERE ...)`).
    Function {
        /// Function name (e.g., `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `COALESCE`).
        name: String,
        /// Argument expressions (`empty` when `wildcard` is `true`).
        args: Vec<Expr>,
        /// `true` for `COUNT(*)`.
        wildcard: bool,
        /// `true` when `DISTINCT` modifier was supplied inside arguments.
        distinct: bool,
        /// Optional aggregate `FILTER (WHERE <expr>)` predicate.
        filter: Option<Box<Expr>>,
    },
    /// Window function invocation (`fn(...) [FILTER (...)] OVER ...`).
    Window(Box<WindowCall>),
    /// Trigger `RAISE(...)` control-flow expression.
    Raise(RaiseAction),
    /// Unary prefix/postfix expression.
    Unary {
        /// Unary operator.
        op: UnaryOp,
        /// Operand expression.
        expr: Box<Expr>,
    },
    /// Postfix collation override (`<expr> COLLATE <collation>`).
    Collate {
        /// Operand expression.
        expr: Box<Expr>,
        /// Collation name (`BINARY`, `NOCASE`, `RTRIM`).
        collation: String,
    },
    /// Binary expression.
    Binary {
        /// Left operand.
        left: Box<Expr>,
        /// Binary operator.
        op: BinaryOp,
        /// Right operand.
        right: Box<Expr>,
    },
    /// `[NOT] BETWEEN low AND high`
    Between {
        /// Subject expression.
        expr: Box<Expr>,
        /// Lower bound expression.
        low: Box<Expr>,
        /// Upper bound expression.
        high: Box<Expr>,
        /// `true` for `NOT BETWEEN`, `false` for `BETWEEN`.
        negated: bool,
    },
    /// `<expr> [NOT] IN (<list...>)`
    InList {
        /// Subject expression.
        expr: Box<Expr>,
        /// Candidate expressions inside `(...)`.
        list: Vec<Expr>,
        /// `true` for `NOT IN (...)`, `false` for `IN (...)`.
        negated: bool,
    },
    /// `<expr> [NOT] IN (<subquery>)`
    InSubquery {
        /// Subject expression.
        expr: Box<Expr>,
        /// Subquery returning a single column.
        query: Box<QueryExpr>,
        /// `true` for `NOT IN (...)`, `false` for `IN (...)`.
        negated: bool,
    },
    /// `[NOT] EXISTS (<subquery>)`
    Exists {
        /// Subquery to test for non-emptiness.
        query: Box<QueryExpr>,
        /// `true` for `NOT EXISTS (...)`, `false` for `EXISTS (...)`.
        negated: bool,
    },
    /// Scalar subquery `(<subquery>)`
    ScalarSubquery(Box<QueryExpr>),
    /// Row-value constructor `(<e1>, <e2>, ...)` (2+ elements).
    RowValue(Vec<Expr>),
    /// `CASE [operand] WHEN <cond> THEN <result> ... [ELSE <default>] END`
    Case {
        /// Optional simple-CASE operand (`None` for searched `CASE`).
        operand: Option<Box<Expr>>,
        /// `(when_expr, then_expr)` branches in order.
        when_clauses: Vec<(Expr, Expr)>,
        /// Optional `ELSE` fallback expression.
        else_clause: Option<Box<Expr>>,
    },
    /// `CAST(<expr> AS <type_name>)`
    Cast {
        /// Expression to cast.
        expr: Box<Expr>,
        /// Target SQLite type name.
        type_name: String,
    },
    /// `<expr> [NOT] LIKE <pattern> [ESCAPE <escape>]` or `<expr> [NOT] GLOB <pattern>`
    Like {
        /// Subject expression.
        expr: Box<Expr>,
        /// Pattern expression.
        pattern: Box<Expr>,
        /// Optional `ESCAPE` expression (only valid for `LIKE`).
        escape: Option<Box<Expr>>,
        /// `true` for `NOT LIKE` / `NOT GLOB`.
        negated: bool,
        /// `true` for `GLOB`, `false` for `LIKE`.
        is_glob: bool,
    },
}

/// Literal value inside an SQL expression.
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    /// `NULL`
    Null,
    /// Signed 64-bit integer literal.
    Integer(i64),
    /// IEEE-754 floating-point literal.
    Real(f64),
    /// UTF-8 string literal.
    Text(String),
    /// Binary blob literal (`X'...'`).
    Blob(Vec<u8>),
}

/// Unary SQL operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    /// Arithmetic negation (`-x`).
    Negate,
    /// SQL bitwise complement.
    BitNot,

    /// Logical negation (`NOT x`).
    Not,
    /// `x IS NULL`
    IsNull,
    /// `x IS NOT NULL`
    IsNotNull,
}

/// Binary SQL operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    /// `=`
    Eq,
    /// `!=` or `<>`
    Neq,
    /// `<`
    Lt,
    /// `<=`
    Lte,
    /// `>`
    Gt,
    /// `>=`
    Gte,
    /// `IS` (null-safe equality)
    Is,
    /// `IS NOT` (null-safe inequality)
    IsNot,
    /// `AND`
    And,
    /// `OR`
    Or,
    /// `+`
    Add,
    /// `-`
    Sub,
    /// `*`
    Mul,
    /// `/`
    Div,
    /// SQL remainder.
    Rem,
    /// SQL bitwise AND.
    BitAnd,
    /// SQL bitwise OR.
    BitOr,
    /// SQL left shift.
    ShiftLeft,
    /// SQL right shift.
    ShiftRight,

    /// `||` (string concatenation)
    Concat,
}

/// Visits `expr` and its child `Expr` nodes in pre-order.
///
/// The visitor returns:
/// - `Ok(true)` to continue descending into child `Expr` nodes,
/// - `Ok(false)` to skip child `Expr` nodes of the current node and continue siblings,
/// - `Err(err)` to abort traversal immediately and return `Err(err)`.
///
/// # Errors
/// Returns the first error returned by `visitor`.
#[allow(clippy::too_many_lines)]
pub fn try_visit_expr<E, F>(expr: &Expr, visitor: &mut F) -> Result<(), E>
where
    F: FnMut(&Expr) -> Result<bool, E>,
{
    if !visitor(expr)? {
        return Ok(());
    }
    match expr {
        Expr::Literal(_)
        | Expr::Parameter { .. }
        | Expr::Column { .. }
        | Expr::Exists { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Raise(_) => Ok(()),
        Expr::Function { args, filter, .. } => {
            for arg in args {
                try_visit_expr(arg, visitor)?;
            }
            if let Some(f) = filter {
                try_visit_expr(f, visitor)?;
            }
            Ok(())
        }
        Expr::Window(call) => {
            for arg in &call.args {
                try_visit_expr(arg, visitor)?;
            }
            if let Some(f) = &call.filter {
                try_visit_expr(f, visitor)?;
            }
            if let WindowRef::Inline(spec) = &call.over {
                for expr in &spec.partition_by {
                    try_visit_expr(expr, visitor)?;
                }
                for item in &spec.order_by {
                    try_visit_expr(&item.expr, visitor)?;
                }
                if let Some(frame) = &spec.frame {
                    for bound in [&frame.start, &frame.end] {
                        if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) =
                            bound
                        {
                            try_visit_expr(e, visitor)?;
                        }
                    }
                }
            }
            Ok(())
        }
        Expr::Unary { expr: inner, .. }
        | Expr::Collate { expr: inner, .. }
        | Expr::Cast { expr: inner, .. }
        | Expr::InSubquery { expr: inner, .. } => try_visit_expr(inner, visitor),
        Expr::Binary { left, right, .. } => {
            try_visit_expr(left, visitor)?;
            try_visit_expr(right, visitor)
        }
        Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            try_visit_expr(inner, visitor)?;
            try_visit_expr(low, visitor)?;
            try_visit_expr(high, visitor)
        }
        Expr::InList {
            expr: inner, list, ..
        } => {
            try_visit_expr(inner, visitor)?;
            for item in list {
                try_visit_expr(item, visitor)?;
            }
            Ok(())
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op) = operand {
                try_visit_expr(op, visitor)?;
            }
            for (w, t) in when_clauses {
                try_visit_expr(w, visitor)?;
                try_visit_expr(t, visitor)?;
            }
            if let Some(el) = else_clause {
                try_visit_expr(el, visitor)?;
            }
            Ok(())
        }
        Expr::Like {
            expr: inner,
            pattern,
            escape,
            ..
        } => {
            try_visit_expr(inner, visitor)?;
            try_visit_expr(pattern, visitor)?;
            if let Some(esc) = escape {
                try_visit_expr(esc, visitor)?;
            }
            Ok(())
        }
        Expr::RowValue(items) => {
            for item in items {
                try_visit_expr(item, visitor)?;
            }
            Ok(())
        }
    }
}

/// Visits `expr` and all of its child `Expr` nodes in pre-order.
pub fn visit_expr<F>(expr: &Expr, visitor: &mut F)
where
    F: FnMut(&Expr),
{
    let _ = try_visit_expr::<(), _>(expr, &mut |e| {
        visitor(e);
        Ok(true)
    });
}
