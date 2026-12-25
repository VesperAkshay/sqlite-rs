//! Pure SQL frontend: lexer, AST, and recursive-descent parser.

pub mod ast;
pub mod error;
pub mod lexer;
pub(crate) mod namespace;
pub mod parser;

pub use ast::{
    AlterTableAction, BinaryOp, ColumnDef, CompoundOp, ConflictAction, Expr, ForeignKeyAction,
    ForeignKeyDef, GeneratedColumnDef, GeneratedKind, IndexColumnDef, InsertSource, JoinType,
    Literal, NamedWindowDef, NullsOrder, OrderByItem, PragmaArg, QueryBody, QueryExpr, RaiseAction,
    SelectItem, SelectStatement, SortDirection, Statement, TableConstraint, TableRef, TriggerDef,
    TriggerEvent, TriggerTiming, UnaryOp, UpsertAction, UpsertClause, WindowCall, WindowFrame,
    WindowFrameBound, WindowFrameExclude, WindowFrameUnits, WindowRef, WindowSpec, WithClause,
    try_visit_expr, visit_expr,
};
pub use error::SqlError;
pub use lexer::{Keyword, Token, TokenKind, tokenize};
pub use parser::{parse_statement, parse_statement_for_prepare, parse_statements};
