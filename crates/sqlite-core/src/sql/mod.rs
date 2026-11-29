//! Pure SQL frontend: lexer, AST, and recursive-descent parser.

pub mod ast;
pub mod error;
pub mod lexer;
pub mod parser;

pub use ast::{
    AlterTableAction, BinaryOp, ColumnDef, Expr, IndexColumnDef, JoinClause, JoinType, Literal,
    OrderByItem, PragmaArg, SelectItem, SelectStatement, SortDirection, Statement, TableRef,
    UnaryOp,
};
pub use error::SqlError;
pub use lexer::{Keyword, ParameterToken, Token, TokenKind, tokenize};
pub use parser::{
    PreparedParseResult, parse_statement, parse_statement_for_prepare, parse_statements,
};
