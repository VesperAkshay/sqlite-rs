//! Pure SQL frontend: lexer, AST, and recursive-descent parser.

pub mod ast;
pub mod error;
pub mod lexer;
pub mod parser;

pub use ast::{
    AlterTableAction, BinaryOp, ColumnDef, CompoundOp, ConflictAction, CteDef, Expr,
    ForeignKeyAction, ForeignKeyDef, IndexColumnDef, InsertSource, JoinClause, JoinType, Literal,
    OrderByItem, PragmaArg, QueryBody, QueryExpr, SelectItem, SelectStatement, SortDirection,
    Statement, TableConstraint, TableRef, UnaryOp, UpsertAction, UpsertClause, UpsertTarget,
    UpsertTargetColumn, WithClause, try_visit_expr, visit_expr,
};
pub use error::SqlError;
pub use lexer::{Keyword, ParameterToken, Token, TokenKind, tokenize};
pub use parser::{
    PreparedParseResult, parse_statement, parse_statement_for_prepare, parse_statements,
};
