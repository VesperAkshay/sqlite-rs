//! SQL Abstract Syntax Tree types.

/// A parsed top-level SQL statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    /// `CREATE TABLE <name> (<columns...>)`
    CreateTable {
        /// Table name.
        name: String,
        /// Declared columns.
        columns: Vec<ColumnDef>,
        /// Original `CREATE TABLE` DDL snippet stored in `sqlite_schema.sql`.
        raw_sql: String,
    },
    /// `CREATE [UNIQUE] INDEX <name> ON <table> (<columns...>)`
    CreateIndex {
        /// Index name.
        name: String,
        /// Target table name.
        table: String,
        /// Whether `UNIQUE` constraint enforcement was declared.
        unique: bool,
        /// Ordered indexed key columns.
        columns: Vec<IndexColumnDef>,
        /// Original `CREATE [UNIQUE] INDEX` DDL snippet stored in `sqlite_schema.sql`.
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
    /// `ALTER TABLE <table> RENAME ... | ADD [COLUMN] ...`
    AlterTable {
        /// Target table name.
        table: String,
        /// Specific schema alteration.
        action: AlterTableAction,
    },
    /// `INSERT INTO <table> [(columns...)] VALUES (...), ...`
    Insert {
        /// Target table name.
        table: String,
        /// Optional explicit target column list.
        columns: Option<Vec<String>>,
        /// Row value expressions.
        values: Vec<Vec<Expr>>,
    },
    /// `UPDATE <table> SET col = expr, ... [WHERE <expr>]`
    Update {
        /// Target table name.
        table: String,
        /// Column assignments `(column_name, value_expr)`.
        assignments: Vec<(String, Expr)>,
        /// Optional `WHERE` predicate.
        filter: Option<Expr>,
    },
    /// `DELETE FROM <table> [WHERE <expr>]`
    Delete {
        /// Target table name.
        table: String,
        /// Optional `WHERE` predicate.
        filter: Option<Expr>,
    },
    /// `SELECT [DISTINCT] <items> FROM <table> [JOIN ...] [WHERE <expr>] [GROUP BY ...] [HAVING <expr>] [ORDER BY ...] [LIMIT <expr> [OFFSET <expr>]]`
    Select(Box<SelectStatement>),
    /// `BEGIN [TRANSACTION]`
    Begin,
    /// `COMMIT [TRANSACTION]`
    Commit,
    /// `ROLLBACK [TRANSACTION]`
    Rollback,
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

/// Single indexed column specification inside a `CREATE INDEX` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexColumnDef {
    /// Column name on the target table.
    pub column: String,
    /// Optional collation name (`BINARY`, `NOCASE`, `RTRIM`).
    pub collation: Option<String>,
    /// Sort direction (`ASC` default, or `DESC`).
    pub direction: SortDirection,
}

/// Action inside an `ALTER TABLE` statement.
#[derive(Debug, Clone, PartialEq)]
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
}

/// Column definition inside a `CREATE TABLE` or `ALTER TABLE ... ADD COLUMN` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
    /// Column name.
    pub name: String,
    /// Declared type string (e.g. `"INTEGER"`, `"TEXT"`), empty if omitted.
    pub data_type: String,
    /// Whether `PRIMARY KEY` was specified on this column.
    pub primary_key: bool,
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
    /// Optional column collation (`BINARY`, `NOCASE`, `RTRIM`).
    pub collation: Option<String>,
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
    /// Optional `ORDER BY` sort keys.
    pub order_by: Vec<OrderByItem>,
    /// Optional `LIMIT` row count expression.
    pub limit: Option<Expr>,
    /// Optional `OFFSET` row skip expression.
    pub offset: Option<Expr>,
}

/// Table reference with optional alias in a `FROM` or `JOIN` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRef {
    /// Catalog table name.
    pub name: String,
    /// Optional correlation alias (e.g., `d` in `departments d`).
    pub alias: Option<String>,
}

/// Supported SQL join variants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    /// `INNER JOIN` (or bare `JOIN`).
    Inner,
    /// `LEFT [OUTER] JOIN`.
    Left,
}

/// Single `JOIN` clause attached to a `SELECT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinClause {
    /// Join flavor (`Inner` or `Left`).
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

/// Single `ORDER BY` clause term.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderByItem {
    /// Expression to sort by.
    pub expr: Expr,
    /// Sort direction.
    pub direction: SortDirection,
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
    /// Function or aggregate invocation (e.g. `COUNT(*)`, `COUNT(DISTINCT col)`, `AVG(x)`).
    Function {
        /// Function name (e.g., `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`).
        name: String,
        /// Argument expressions (`empty` when `wildcard` is `true`).
        args: Vec<Expr>,
        /// `true` for `COUNT(*)`.
        wildcard: bool,
        /// `true` when `DISTINCT` modifier was supplied inside arguments.
        distinct: bool,
    },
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
}
