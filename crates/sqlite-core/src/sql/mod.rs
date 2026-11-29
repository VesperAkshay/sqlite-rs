//! Pure SQL frontend: lexer, AST, and recursive-descent parser.

pub mod ast;
pub mod error;
pub mod lexer;
pub mod parser;

pub use ast::{
    BinaryOp, ColumnDef, Expr, IndexColumnDef, JoinClause, JoinType, Literal, OrderByItem,
    SelectItem, SelectStatement, SortDirection, Statement, TableRef, UnaryOp,
};
pub use error::SqlError;
pub use lexer::{Keyword, Token, TokenKind, tokenize};
pub use parser::{parse_statement, parse_statements};
