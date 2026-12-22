//! Logical and physical query planning from SQL AST nodes against the schema catalog.

pub mod cost;
pub(crate) mod dml_cte;
mod join;
mod join_columns;
pub mod physical;
pub mod plan;

use std::fmt;

pub use cost::CostModel;
pub use physical::{
    DmlAccessPlan, HashJoinKey, PhysicalCte, PhysicalInsertPlan, PhysicalInsertSource,
    PhysicalOperator, PhysicalPlan, PhysicalPlanner, PhysicalSubquery, RangeBoundExpr, TxControlOp,
    WindowAggregateSpec, explain_physical_plan,
};
pub use plan::{
    CompoundSelectPlan, ConstantSelectPlan, DeletePlan, InsertPlanCache, LogicalCte, LogicalPlan,
    LogicalSubquery, PlanBuilder, PlannedInsertSource, PlannedUpsertAction, PlannedUpsertClause,
    PlannedWindow, ProjectedColumn, ResolvedInsertTarget, SelectPlan, TableBinding, TableSource,
    UpdatePlan, UpsertConflictTarget, WithQueryPlan, validate_insert_values,
};

/// Errors produced while validating and planning SQL statements.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PlanError {
    /// Referenced table does not exist in the catalog.
    TableNotFound(String),
    /// Referenced column does not exist on the target table.
    UnknownColumn {
        /// Table name.
        table: String,
        /// Referenced column name.
        column: String,
    },
    /// Unqualified column name matched more than one table in scope.
    AmbiguousColumn(String),
    /// Duplicate table name or alias in `FROM` / `JOIN`.
    DuplicateTableAlias(String),
    /// Column appeared more than once in an `INSERT` column list.
    DuplicateColumn {
        /// Table name.
        table: String,
        /// Duplicate column name.
        column: String,
    },
    /// Number of supplied `VALUES` entries does not match the target column count.
    ColumnCountMismatch {
        /// Expected column count.
        expected: usize,
        /// Actual expression count supplied in `VALUES`.
        actual: usize,
    },
    /// Column reference appeared inside a context requiring a constant expression (e.g. `VALUES`).
    ColumnNotAllowedInValues(String),
    /// Qualified table name in `table.col` does not match any table/alias in scope.
    UnknownTableQualifier {
        /// Qualifier used in the expression.
        qualifier: String,
        /// Actual table(s) in scope.
        expected: String,
    },
    /// Attempted to write to a read-only system table such as `sqlite_schema`.
    ReadOnlyTable(String),
    /// Function name is not supported.
    UnsupportedFunction(String),
    /// Function arguments are invalid (e.g. wrong argument count or `SUM(*)`).
    InvalidFunctionArgs {
        /// Function name.
        name: String,
        /// Reason details.
        message: String,
    },
    /// Aggregate function appeared where aggregates are disallowed (e.g. `WHERE`, `ON`, nested).
    AggregateNotAllowed(String),
    /// Invalid `ON CONFLICT` / `UPSERT` specification.
    InvalidUpsert(String),
    /// Invalid `CHECK` or table constraint expression.
    InvalidConstraint(String),
    /// Invalid subquery, compound `SELECT`, or CTE construct.
    InvalidQuery(String),
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TableNotFound(name) => write!(f, "no such table: {name}"),
            Self::UnknownColumn { table, column } => {
                write!(f, "table {table} has no column named {column}")
            }
            Self::AmbiguousColumn(col) => write!(f, "ambiguous column name: {col}"),
            Self::DuplicateTableAlias(alias) => {
                write!(f, "duplicate table alias in FROM clause: {alias}")
            }
            Self::DuplicateColumn { table, column } => {
                write!(f, "duplicate column name {column} in INSERT into {table}")
            }
            Self::ColumnCountMismatch { expected, actual } => {
                write!(f, "expected {expected} values, found {actual}")
            }
            Self::ColumnNotAllowedInValues(col) => {
                write!(f, "column reference '{col}' is not allowed in VALUES")
            }
            Self::UnknownTableQualifier {
                qualifier,
                expected,
            } => write!(
                f,
                "unknown table qualifier '{qualifier}' (expected '{expected}')"
            ),
            Self::ReadOnlyTable(name) => write!(f, "table {name} may not be modified"),
            Self::UnsupportedFunction(name) => write!(f, "no such function: {name}"),
            Self::InvalidFunctionArgs { name, message } => {
                write!(f, "wrong number/kind of arguments to {name}: {message}")
            }
            Self::AggregateNotAllowed(msg) => write!(f, "misuse of aggregate: {msg}"),
            Self::InvalidUpsert(msg) | Self::InvalidConstraint(msg) | Self::InvalidQuery(msg) => {
                write!(f, "{msg}")
            }
        }
    }
}

impl std::error::Error for PlanError {}
