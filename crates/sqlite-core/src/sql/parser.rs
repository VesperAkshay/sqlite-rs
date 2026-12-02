//! Recursive-descent SQL parser producing [`Statement`] ASTs.

use crate::sql::ast::{
    AlterTableAction, BinaryOp, ColumnDef, Expr, IndexColumnDef, JoinClause, JoinType, Literal,
    OrderByItem, PragmaArg, SelectItem, SelectStatement, SortDirection, Statement, TableRef,
    UnaryOp,
};
use crate::sql::error::SqlError;
use crate::sql::lexer::{Keyword, ParameterToken, Token, TokenKind, tokenize};

/// Maximum 1-based parameter slot index allowed by SQLite and `sqlite-rs`.
pub const MAX_VARIABLE_NUMBER: usize = 32_766;

/// Result of parsing a single SQL statement for [`crate::PreparedStatement`].
#[derive(Debug, Clone, PartialEq)]
pub struct PreparedParseResult {
    /// Parsed top-level SQL statement AST.
    pub statement: Statement,
    /// Total parameter slot count (`1 + max_slot_index` if any parameters exist, else `0`).
    pub parameter_count: usize,
    /// Ordered `(prefixed_name, zero_based_slot)` table for named parameters.
    pub named_slots: Vec<(String, usize)>,
}

/// Parses a semicolon-delimited sequence of SQL statements.
///
/// # Errors
///
/// Returns [`SqlError`] on lexical or syntax errors.
pub fn parse_statements(sql: &str) -> Result<Vec<Statement>, SqlError> {
    let tokens = tokenize(sql)?;
    let mut parser = Parser {
        sql,
        tokens: &tokens,
        pos: 0,
        param_count: 0,
        named_slots: Vec::new(),
    };

    let mut statements = Vec::new();
    while !parser.is_eof() {
        while parser.consume_kind(&TokenKind::Semicolon) {}
        if parser.is_eof() {
            break;
        }

        parser.param_count = 0;
        parser.named_slots.clear();
        let stmt = parser.parse_statement()?;
        statements.push(stmt);

        if !parser.is_eof() && !parser.consume_kind(&TokenKind::Semicolon) {
            return Err(parser.error_here("expected ';' between statements"));
        }
    }

    Ok(statements)
}

/// Parses a single SQL statement (ignoring an optional trailing semicolon) and returns
/// parameter slot metadata for prepared execution.
///
/// # Errors
///
/// Returns [`SqlError`] if the input does not contain exactly one valid statement or
/// exceeds [`MAX_VARIABLE_NUMBER`].
pub fn parse_statement_for_prepare(sql: &str) -> Result<PreparedParseResult, SqlError> {
    let tokens = tokenize(sql)?;
    let mut parser = Parser {
        sql,
        tokens: &tokens,
        pos: 0,
        param_count: 0,
        named_slots: Vec::new(),
    };

    while parser.consume_kind(&TokenKind::Semicolon) {}
    if parser.is_eof() {
        return Err(SqlError::new(0, "expected 1 SQL statement, found 0"));
    }

    let statement = parser.parse_statement()?;
    while parser.consume_kind(&TokenKind::Semicolon) {}
    if !parser.is_eof() {
        return Err(parser.error_here("prepared statement must contain a single SQL statement"));
    }

    Ok(PreparedParseResult {
        statement,
        parameter_count: parser.param_count,
        named_slots: parser.named_slots,
    })
}

/// Parses a single SQL statement (ignoring an optional trailing semicolon).
///
/// # Errors
///
/// Returns [`SqlError`] if the input does not contain exactly one valid statement.
pub fn parse_statement(sql: &str) -> Result<Statement, SqlError> {
    let mut stmts = parse_statements(sql)?;
    if stmts.len() != 1 {
        return Err(SqlError::new(
            0,
            format!("expected 1 SQL statement, found {}", stmts.len()),
        ));
    }
    Ok(stmts.remove(0))
}

struct Parser<'a> {
    sql: &'a str,
    tokens: &'a [Token],
    pos: usize,
    param_count: usize,
    named_slots: Vec<(String, usize)>,
}

impl Parser<'_> {
    const fn is_eof(&self) -> bool {
        self.pos >= self.tokens.len()
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn current_offset(&self) -> usize {
        self.peek().map_or(self.sql.len(), |t| t.start)
    }

    fn error_here(&self, msg: impl Into<String>) -> SqlError {
        SqlError::new(self.current_offset(), msg)
    }

    fn advance(&mut self) -> Option<&Token> {
        let tok = self.tokens.get(self.pos)?;
        self.pos += 1;
        Some(tok)
    }

    fn peek_keyword(&self, kw: Keyword) -> bool {
        matches!(self.peek(), Some(Token { kind: TokenKind::Keyword(k), .. }) if *k == kw)
    }

    fn consume_keyword(&mut self, kw: Keyword) -> bool {
        if self.peek_keyword(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_keyword(&mut self, kw: Keyword) -> Result<(), SqlError> {
        if self.consume_keyword(kw) {
            Ok(())
        } else {
            Err(self.error_here(format!("expected keyword {kw:?}")))
        }
    }

    fn consume_kind(&mut self, expected: &TokenKind) -> bool {
        if self.peek().is_some_and(|t| &t.kind == expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_kind(&mut self, expected: &TokenKind) -> Result<(), SqlError> {
        if self.consume_kind(expected) {
            Ok(())
        } else {
            Err(self.error_here(format!("expected {expected:?}")))
        }
    }

    fn expect_identifier(&mut self) -> Result<String, SqlError> {
        let offset = self.current_offset();
        let sql = self.sql;
        match self.advance() {
            Some(tok) => match &tok.kind {
                TokenKind::Identifier(name) => Ok(name.clone()),
                TokenKind::Keyword(kw) if kw.is_non_reserved_ident() => {
                    Ok(sql[tok.start..tok.end].to_owned())
                }
                _ => Err(SqlError::new(offset, "expected identifier")),
            },
            None => Err(SqlError::new(offset, "expected identifier")),
        }
    }

    fn parse_statement(&mut self) -> Result<Statement, SqlError> {
        let start_byte = self.current_offset();
        if self.consume_keyword(Keyword::Create) {
            self.parse_create(start_byte)
        } else if self.consume_keyword(Keyword::Drop) {
            self.parse_drop()
        } else if self.consume_keyword(Keyword::Alter) {
            self.parse_alter()
        } else if self.consume_keyword(Keyword::Pragma) {
            self.parse_pragma()
        } else if self.consume_keyword(Keyword::Insert) {
            self.parse_insert()
        } else if self.consume_keyword(Keyword::Update) {
            self.parse_update()
        } else if self.consume_keyword(Keyword::Delete) {
            self.parse_delete()
        } else if self.consume_keyword(Keyword::Select) {
            self.parse_select()
        } else if self.consume_keyword(Keyword::Begin) {
            let _ = self.consume_keyword(Keyword::Transaction);
            Ok(Statement::Begin)
        } else if self.consume_keyword(Keyword::Commit) {
            let _ = self.consume_keyword(Keyword::Transaction);
            Ok(Statement::Commit)
        } else if self.consume_keyword(Keyword::Rollback) {
            let _ = self.consume_keyword(Keyword::Transaction);
            Ok(Statement::Rollback)
        } else if self.consume_keyword(Keyword::Explain) {
            self.expect_keyword(Keyword::Query)?;
            self.expect_keyword(Keyword::Plan)?;
            let inner = self.parse_statement()?;
            Ok(Statement::ExplainQueryPlan(Box::new(inner)))
        } else if self.consume_keyword(Keyword::Analyze) {
            let target = match self.peek() {
                Some(Token {
                    kind: TokenKind::Identifier(_),
                    ..
                }) => Some(self.expect_identifier()?),
                Some(Token {
                    kind: TokenKind::Keyword(kw),
                    ..
                }) if kw.is_non_reserved_ident() => Some(self.expect_identifier()?),
                _ => None,
            };
            Ok(Statement::Analyze { target })
        } else if self.consume_keyword(Keyword::Vacuum) {
            let schema = match self.peek() {
                Some(Token {
                    kind: TokenKind::Identifier(_),
                    ..
                }) => Some(self.expect_identifier()?),
                Some(Token {
                    kind: TokenKind::Keyword(kw),
                    ..
                }) if kw.is_non_reserved_ident() => Some(self.expect_identifier()?),
                _ => None,
            };
            Ok(Statement::Vacuum { schema })
        } else {
            Err(self.error_here("unsupported or invalid SQL statement"))
        }
    }

    fn parse_create(&mut self, start_byte: usize) -> Result<Statement, SqlError> {
        if self.consume_keyword(Keyword::Unique) {
            self.expect_keyword(Keyword::Index)?;
            return self.parse_create_index(start_byte, true);
        }
        if self.consume_keyword(Keyword::Index) {
            return self.parse_create_index(start_byte, false);
        }
        self.parse_create_table(start_byte)
    }

    fn parse_drop(&mut self) -> Result<Statement, SqlError> {
        let is_table = if self.consume_keyword(Keyword::Table) {
            true
        } else if self.consume_keyword(Keyword::Index) {
            false
        } else {
            return Err(self.error_here("expected TABLE or INDEX after DROP"));
        };
        let if_exists = if self.consume_keyword(Keyword::If) {
            self.expect_keyword(Keyword::Exists)?;
            true
        } else {
            false
        };
        let name = self.expect_identifier()?;
        Ok(if is_table {
            Statement::DropTable { name, if_exists }
        } else {
            Statement::DropIndex { name, if_exists }
        })
    }

    fn parse_alter(&mut self) -> Result<Statement, SqlError> {
        self.expect_keyword(Keyword::Table)?;
        let table = self.expect_identifier()?;

        if self.consume_keyword(Keyword::Rename) {
            if self.consume_keyword(Keyword::To) {
                let new_name = self.expect_identifier()?;
                return Ok(Statement::AlterTable {
                    table,
                    action: AlterTableAction::RenameTable { new_name },
                });
            }
            let _ = self.consume_keyword(Keyword::Column);
            let old_name = self.expect_identifier()?;
            self.expect_keyword(Keyword::To)?;
            let new_name = self.expect_identifier()?;
            return Ok(Statement::AlterTable {
                table,
                action: AlterTableAction::RenameColumn { old_name, new_name },
            });
        }

        if self.consume_keyword(Keyword::Add) {
            let _ = self.consume_keyword(Keyword::Column);
            let (column, raw_col_def) = self.parse_column_def()?;
            return Ok(Statement::AlterTable {
                table,
                action: AlterTableAction::AddColumn {
                    column,
                    raw_col_def,
                },
            });
        }

        Err(self.error_here("expected RENAME or ADD after ALTER TABLE"))
    }

    fn parse_create_index(
        &mut self,
        start_byte: usize,
        unique: bool,
    ) -> Result<Statement, SqlError> {
        let name = self.expect_identifier()?;
        self.expect_keyword(Keyword::On)?;
        let table = self.expect_identifier()?;
        self.expect_kind(&TokenKind::LParen)?;

        let mut columns = Vec::new();
        loop {
            let column = self.expect_identifier()?;
            let collation = if self.consume_keyword(Keyword::Collate) {
                Some(self.expect_identifier()?)
            } else {
                None
            };
            let direction = if self.consume_keyword(Keyword::Desc) {
                SortDirection::Desc
            } else {
                let _ = self.consume_keyword(Keyword::Asc);
                SortDirection::Asc
            };
            columns.push(IndexColumnDef {
                column,
                collation,
                direction,
            });
            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }

        self.expect_kind(&TokenKind::RParen)?;
        let end_byte = self
            .pos
            .checked_sub(1)
            .and_then(|idx| self.tokens.get(idx))
            .map_or(self.sql.len(), |t| t.end);
        let raw_sql = self.sql[start_byte..end_byte].trim().to_owned();

        Ok(Statement::CreateIndex {
            name,
            table,
            unique,
            columns,
            raw_sql,
        })
    }

    fn parse_create_table(&mut self, start_byte: usize) -> Result<Statement, SqlError> {
        self.expect_keyword(Keyword::Table)?;
        let name = self.expect_identifier()?;
        self.expect_kind(&TokenKind::LParen)?;

        let mut columns: Vec<ColumnDef> = Vec::new();
        loop {
            if self.consume_keyword(Keyword::Primary) {
                self.expect_keyword(Keyword::Key)?;
                let target_cols = self.parse_parenthesized_ident_list()?;
                let single_col_pk = target_cols.len() == 1;
                for (ord, col_ref) in target_cols.into_iter().enumerate() {
                    if let Some(col) = columns
                        .iter_mut()
                        .find(|c| c.name.eq_ignore_ascii_case(&col_ref))
                    {
                        col.pk_ordinal = u16::try_from(ord + 1).unwrap_or(u16::MAX);
                        if single_col_pk {
                            col.primary_key = true;
                        }
                    }
                }
            } else if self.consume_keyword(Keyword::Unique) {
                let target_cols = self.parse_parenthesized_ident_list()?;
                for col_ref in target_cols {
                    if let Some(col) = columns
                        .iter_mut()
                        .find(|c| c.name.eq_ignore_ascii_case(&col_ref))
                    {
                        col.unique = true;
                    }
                }
            } else {
                let (col, _) = self.parse_column_def()?;
                columns.push(col);
            }

            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }

        if columns.is_empty() {
            return Err(self.error_here("CREATE TABLE requires at least one column"));
        }

        self.expect_kind(&TokenKind::RParen)?;
        let end_byte = self
            .pos
            .checked_sub(1)
            .and_then(|idx| self.tokens.get(idx))
            .map_or(self.sql.len(), |t| t.end);
        let raw_sql = self.sql[start_byte..end_byte].trim().to_owned();

        Ok(Statement::CreateTable {
            name,
            columns,
            raw_sql,
        })
    }

    fn parse_parenthesized_ident_list(&mut self) -> Result<Vec<String>, SqlError> {
        self.expect_kind(&TokenKind::LParen)?;
        let mut names = Vec::new();
        loop {
            names.push(self.expect_identifier()?);
            if self.consume_keyword(Keyword::Collate) {
                let _ = self.expect_identifier()?;
            }
            let _ = self.consume_keyword(Keyword::Asc) || self.consume_keyword(Keyword::Desc);
            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }
        self.expect_kind(&TokenKind::RParen)?;
        Ok(names)
    }

    fn parse_column_def(&mut self) -> Result<(ColumnDef, String), SqlError> {
        let start_byte = self.current_offset();
        let col_name = self.expect_identifier()?;
        let mut type_parts = Vec::new();
        let mut primary_key = false;
        let mut not_null = false;
        let mut unique = false;
        let mut default_value = None;
        let mut default_sql = None;
        let mut collation = None;

        while let Some(tok) = self.peek() {
            match &tok.kind {
                TokenKind::Comma | TokenKind::RParen | TokenKind::Semicolon => break,
                TokenKind::Keyword(Keyword::Primary) => {
                    self.advance();
                    self.expect_keyword(Keyword::Key)?;
                    let _ =
                        self.consume_keyword(Keyword::Asc) || self.consume_keyword(Keyword::Desc);
                    primary_key = true;
                }
                TokenKind::Keyword(Keyword::Collate) => {
                    self.advance();
                    collation = Some(self.expect_identifier()?);
                }
                TokenKind::Keyword(Keyword::Not) => {
                    self.advance();
                    self.expect_keyword(Keyword::Null)?;
                    not_null = true;
                }
                TokenKind::Keyword(Keyword::Unique) => {
                    self.advance();
                    unique = true;
                }
                TokenKind::Keyword(Keyword::Default) => {
                    self.advance();
                    let (lit, raw_dflt) = self.parse_default_literal()?;
                    default_value = Some(lit);
                    default_sql = Some(raw_dflt);
                }
                TokenKind::Identifier(part) => {
                    type_parts.push(part.clone());
                    self.advance();
                }
                TokenKind::LParen => {
                    // Consume optional type parameters like VARCHAR(255) or DECIMAL(10, 2).
                    self.advance();
                    let mut params = String::from("(");
                    while let Some(inner) = self.peek() {
                        if inner.kind == TokenKind::RParen {
                            self.advance();
                            params.push(')');
                            break;
                        }
                        match &inner.kind {
                            TokenKind::Integer(n) => params.push_str(&n.to_string()),
                            TokenKind::Comma => params.push(','),
                            _ => {
                                return Err(self.error_here("unexpected token in column type"));
                            }
                        }
                        self.advance();
                    }
                    if let Some(last) = type_parts.last_mut() {
                        last.push_str(&params);
                    }
                }
                _ => {
                    return Err(self.error_here("unexpected token in column definition"));
                }
            }
        }

        let end_byte = self
            .pos
            .checked_sub(1)
            .and_then(|idx| self.tokens.get(idx))
            .map_or(self.sql.len(), |t| t.end);
        let raw_col_def = self.sql[start_byte..end_byte].trim().to_owned();

        Ok((
            ColumnDef {
                name: col_name,
                data_type: type_parts.join(" "),
                primary_key,
                pk_ordinal: u16::from(primary_key),
                not_null,
                unique,
                default_value,
                default_sql,
                collation,
            },
            raw_col_def,
        ))
    }

    fn parse_default_literal(&mut self) -> Result<(Literal, String), SqlError> {
        let wrapped = self.consume_kind(&TokenKind::LParen);
        let inner_start = self.current_offset();
        let offset = inner_start;
        let lit = match self.advance().map(|t| t.kind.clone()) {
            Some(TokenKind::Keyword(Keyword::Null)) => Literal::Null,
            Some(TokenKind::Keyword(Keyword::True)) => Literal::Integer(1),
            Some(TokenKind::Keyword(Keyword::False)) => Literal::Integer(0),
            Some(TokenKind::Integer(n)) => Literal::Integer(n),
            Some(TokenKind::Real(f)) => Literal::Real(f),
            Some(TokenKind::String(s)) => Literal::Text(s),
            Some(TokenKind::Blob(b)) => Literal::Blob(b),
            Some(TokenKind::Plus) => match self.advance().map(|t| t.kind.clone()) {
                Some(TokenKind::Integer(n)) => Literal::Integer(n),
                Some(TokenKind::Real(f)) => Literal::Real(f),
                _ => {
                    return Err(SqlError::new(
                        offset,
                        "Cannot add a column with non-constant default",
                    ));
                }
            },
            Some(TokenKind::Minus) => match self.advance().map(|t| t.kind.clone()) {
                Some(TokenKind::Integer(n)) => {
                    let negated = n.checked_neg().ok_or_else(|| {
                        SqlError::new(offset, "integer default literal out of i64 range")
                    })?;
                    Literal::Integer(negated)
                }
                Some(TokenKind::Real(f)) => Literal::Real(-f),
                _ => {
                    return Err(SqlError::new(
                        offset,
                        "Cannot add a column with non-constant default",
                    ));
                }
            },
            _ => {
                return Err(SqlError::new(
                    offset,
                    "Cannot add a column with non-constant default",
                ));
            }
        };
        let inner_end = self
            .pos
            .checked_sub(1)
            .and_then(|idx| self.tokens.get(idx))
            .map_or(self.sql.len(), |t| t.end);
        let raw_dflt = self.sql[inner_start..inner_end].trim().to_owned();
        if wrapped {
            self.expect_kind(&TokenKind::RParen)?;
        }
        Ok((lit, raw_dflt))
    }

    fn expect_pragma_ident(&mut self) -> Result<String, SqlError> {
        let offset = self.current_offset();
        let sql = self.sql;
        match self.advance() {
            Some(tok) => match &tok.kind {
                TokenKind::Identifier(name) => Ok(name.clone()),
                TokenKind::Keyword(_) => Ok(sql[tok.start..tok.end].to_owned()),
                _ => Err(SqlError::new(offset, "expected pragma identifier")),
            },
            None => Err(SqlError::new(offset, "expected pragma identifier")),
        }
    }

    fn parse_pragma(&mut self) -> Result<Statement, SqlError> {
        let first = self.expect_pragma_ident()?;
        let (schema, name) = if self.consume_kind(&TokenKind::Dot) {
            (Some(first), self.expect_pragma_ident()?)
        } else {
            (None, first)
        };

        let arg = if self.consume_kind(&TokenKind::Eq) {
            Some(self.parse_pragma_arg()?)
        } else if self.consume_kind(&TokenKind::LParen) {
            let val = self.parse_pragma_arg()?;
            self.expect_kind(&TokenKind::RParen)?;
            Some(val)
        } else {
            None
        };

        Ok(Statement::Pragma { schema, name, arg })
    }

    fn parse_pragma_arg(&mut self) -> Result<PragmaArg, SqlError> {
        let offset = self.current_offset();
        let sql = self.sql;
        let Some(tok) = self.advance() else {
            return Err(SqlError::new(offset, "expected PRAGMA value"));
        };
        let start = tok.start;
        let end = tok.end;
        match tok.kind.clone() {
            TokenKind::Parameter(_) => Err(SqlError::new(
                offset,
                "parameter placeholders are not allowed in PRAGMA",
            )),
            TokenKind::Integer(n) => Ok(PragmaArg::Integer(n)),
            TokenKind::Plus => match self.advance().map(|t| t.kind.clone()) {
                Some(TokenKind::Integer(n)) => Ok(PragmaArg::Integer(n)),
                _ => Err(SqlError::new(
                    offset,
                    "expected integer after '+' in PRAGMA",
                )),
            },
            TokenKind::Minus => match self.advance().map(|t| t.kind.clone()) {
                Some(TokenKind::Integer(n)) => {
                    let negated = n
                        .checked_neg()
                        .ok_or_else(|| SqlError::new(offset, "PRAGMA integer out of i64 range"))?;
                    Ok(PragmaArg::Integer(negated))
                }
                _ => Err(SqlError::new(
                    offset,
                    "expected integer after '-' in PRAGMA",
                )),
            },
            TokenKind::String(s) => Ok(PragmaArg::String(s)),
            TokenKind::Identifier(s) => Ok(PragmaArg::Ident(s)),
            TokenKind::Keyword(_) => Ok(PragmaArg::Ident(sql[start..end].to_owned())),
            _ => Err(SqlError::new(offset, "invalid PRAGMA argument")),
        }
    }

    fn parse_insert(&mut self) -> Result<Statement, SqlError> {
        self.expect_keyword(Keyword::Into)?;
        let table = self.expect_identifier()?;

        let columns = if self.consume_kind(&TokenKind::LParen) {
            let mut cols = Vec::new();
            loop {
                cols.push(self.expect_identifier()?);
                if !self.consume_kind(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect_kind(&TokenKind::RParen)?;
            Some(cols)
        } else {
            None
        };

        self.expect_keyword(Keyword::Values)?;
        let mut values = Vec::new();
        loop {
            self.expect_kind(&TokenKind::LParen)?;
            let mut row = Vec::new();
            loop {
                row.push(self.parse_expr()?);
                if !self.consume_kind(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect_kind(&TokenKind::RParen)?;
            values.push(row);

            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }

        Ok(Statement::Insert {
            table,
            columns,
            values,
        })
    }

    fn parse_select(&mut self) -> Result<Statement, SqlError> {
        let distinct = self.consume_keyword(Keyword::Distinct);

        let mut columns = Vec::new();
        loop {
            if self.consume_kind(&TokenKind::Star) {
                columns.push(SelectItem::Wildcard { table: None });
            } else if let Some(qualifier) = self.consume_qualified_wildcard() {
                columns.push(SelectItem::Wildcard {
                    table: Some(qualifier),
                });
            } else {
                let expr = self.parse_expr()?;
                let alias = self.parse_optional_alias()?;
                columns.push(SelectItem::Expr { expr, alias });
            }

            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }

        let from = if self.consume_keyword(Keyword::From) {
            Some(self.parse_table_ref()?)
        } else {
            None
        };

        let joins = if from.is_some() {
            self.parse_joins()?
        } else {
            Vec::new()
        };

        let filter = if self.consume_keyword(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let mut group_by = Vec::new();
        if self.consume_keyword(Keyword::Group) {
            self.expect_keyword(Keyword::By)?;
            loop {
                group_by.push(self.parse_expr()?);
                if !self.consume_kind(&TokenKind::Comma) {
                    break;
                }
            }
        }

        let having = if self.consume_keyword(Keyword::Having) {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let mut order_by = Vec::new();
        if self.consume_keyword(Keyword::Order) {
            self.expect_keyword(Keyword::By)?;
            loop {
                let expr = self.parse_expr()?;
                let direction = if self.consume_keyword(Keyword::Desc) {
                    SortDirection::Desc
                } else {
                    let _ = self.consume_keyword(Keyword::Asc);
                    SortDirection::Asc
                };
                order_by.push(OrderByItem { expr, direction });
                if !self.consume_kind(&TokenKind::Comma) {
                    break;
                }
            }
        }

        let limit = if self.consume_keyword(Keyword::Limit) {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let offset = if limit.is_some() && self.consume_keyword(Keyword::Offset) {
            Some(self.parse_expr()?)
        } else {
            None
        };

        Ok(Statement::Select(Box::new(SelectStatement {
            distinct,
            columns,
            from,
            joins,
            filter,
            group_by,
            having,
            order_by,
            limit,
            offset,
        })))
    }

    fn parse_joins(&mut self) -> Result<Vec<JoinClause>, SqlError> {
        let mut joins = Vec::new();
        while let Some(join_type) = self.consume_join_prefix()? {
            let table = self.parse_table_ref()?;
            let on = if join_type == JoinType::Left {
                self.expect_keyword(Keyword::On)?;
                Some(self.parse_expr()?)
            } else if self.consume_keyword(Keyword::On) {
                Some(self.parse_expr()?)
            } else {
                None
            };
            joins.push(JoinClause {
                join_type,
                table,
                on,
            });
        }
        Ok(joins)
    }

    fn consume_qualified_wildcard(&mut self) -> Option<String> {
        let is_match = matches!(
            (
                self.tokens.get(self.pos),
                self.tokens.get(self.pos + 1),
                self.tokens.get(self.pos + 2)
            ),
            (
                Some(Token {
                    kind: TokenKind::Identifier(_),
                    ..
                }),
                Some(Token {
                    kind: TokenKind::Dot,
                    ..
                }),
                Some(Token {
                    kind: TokenKind::Star,
                    ..
                }),
            )
        );
        if !is_match {
            return None;
        }
        let Some(Token {
            kind: TokenKind::Identifier(table),
            ..
        }) = self.tokens.get(self.pos)
        else {
            return None;
        };
        let table = table.clone();
        self.pos += 3;
        Some(table)
    }

    fn parse_optional_alias(&mut self) -> Result<Option<String>, SqlError> {
        if self.consume_keyword(Keyword::As)
            || matches!(
                self.peek(),
                Some(Token {
                    kind: TokenKind::Identifier(_),
                    ..
                })
            )
        {
            Ok(Some(self.expect_identifier()?))
        } else {
            Ok(None)
        }
    }

    fn parse_table_ref(&mut self) -> Result<TableRef, SqlError> {
        let name = self.expect_identifier()?;
        let alias = self.parse_optional_alias()?;
        Ok(TableRef { name, alias })
    }

    fn consume_join_prefix(&mut self) -> Result<Option<JoinType>, SqlError> {
        if self.consume_keyword(Keyword::Inner) {
            self.expect_keyword(Keyword::Join)?;
            return Ok(Some(JoinType::Inner));
        }
        if self.consume_keyword(Keyword::Left) {
            let _ = self.consume_keyword(Keyword::Outer);
            self.expect_keyword(Keyword::Join)?;
            return Ok(Some(JoinType::Left));
        }
        if self.consume_keyword(Keyword::Join) {
            return Ok(Some(JoinType::Inner));
        }
        Ok(None)
    }

    fn parse_update(&mut self) -> Result<Statement, SqlError> {
        let table = self.expect_identifier()?;
        self.expect_keyword(Keyword::Set)?;

        let mut assignments = Vec::new();
        loop {
            let column = self.expect_identifier()?;
            self.expect_kind(&TokenKind::Eq)?;
            let value = self.parse_expr()?;
            assignments.push((column, value));
            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }

        let filter = if self.consume_keyword(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };

        Ok(Statement::Update {
            table,
            assignments,
            filter,
        })
    }

    fn parse_delete(&mut self) -> Result<Statement, SqlError> {
        self.expect_keyword(Keyword::From)?;
        let table = self.expect_identifier()?;
        let filter = if self.consume_keyword(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        Ok(Statement::Delete { table, filter })
    }

    fn parse_expr(&mut self) -> Result<Expr, SqlError> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<Expr, SqlError> {
        let mut expr = self.parse_and()?;
        while self.consume_keyword(Keyword::Or) {
            let right = self.parse_and()?;
            expr = Expr::Binary {
                left: Box::new(expr),
                op: BinaryOp::Or,
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_and(&mut self) -> Result<Expr, SqlError> {
        let mut expr = self.parse_not()?;
        while self.consume_keyword(Keyword::And) {
            let right = self.parse_not()?;
            expr = Expr::Binary {
                left: Box::new(expr),
                op: BinaryOp::And,
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_not(&mut self) -> Result<Expr, SqlError> {
        if self.consume_keyword(Keyword::Not) {
            let inner = self.parse_not()?;
            Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(inner),
            })
        } else {
            self.parse_comparison()
        }
    }

    fn parse_comparison(&mut self) -> Result<Expr, SqlError> {
        let mut expr = self.parse_additive()?;

        if self.consume_keyword(Keyword::Is) {
            let negated = self.consume_keyword(Keyword::Not);
            let right = self.parse_additive()?;
            return Ok(if matches!(right, Expr::Literal(Literal::Null)) {
                Expr::Unary {
                    op: if negated {
                        UnaryOp::IsNotNull
                    } else {
                        UnaryOp::IsNull
                    },
                    expr: Box::new(expr),
                }
            } else {
                Expr::Binary {
                    left: Box::new(expr),
                    op: if negated {
                        BinaryOp::IsNot
                    } else {
                        BinaryOp::Is
                    },
                    right: Box::new(right),
                }
            });
        }

        let negated = self.consume_keyword(Keyword::Not);
        if self.consume_keyword(Keyword::Between) {
            let low = self.parse_additive()?;
            self.expect_keyword(Keyword::And)?;
            let high = self.parse_additive()?;
            return Ok(Expr::Between {
                expr: Box::new(expr),
                low: Box::new(low),
                high: Box::new(high),
                negated,
            });
        }
        if self.consume_keyword(Keyword::In) {
            self.expect_kind(&TokenKind::LParen)?;
            let mut list = Vec::new();
            if !self.consume_kind(&TokenKind::RParen) {
                loop {
                    list.push(self.parse_expr()?);
                    if !self.consume_kind(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect_kind(&TokenKind::RParen)?;
            }
            expr = Expr::InList {
                expr: Box::new(expr),
                list,
                negated,
            };
        } else if negated {
            return Err(self.error_here("expected BETWEEN or IN after NOT"));
        }

        let op = match self.peek().map(|t| &t.kind) {
            Some(TokenKind::Eq) => Some(BinaryOp::Eq),
            Some(TokenKind::Neq) => Some(BinaryOp::Neq),
            Some(TokenKind::Lt) => Some(BinaryOp::Lt),
            Some(TokenKind::Lte) => Some(BinaryOp::Lte),
            Some(TokenKind::Gt) => Some(BinaryOp::Gt),
            Some(TokenKind::Gte) => Some(BinaryOp::Gte),
            _ => None,
        };

        if let Some(op) = op {
            self.advance();
            let right = self.parse_additive()?;
            expr = Expr::Binary {
                left: Box::new(expr),
                op,
                right: Box::new(right),
            };
        }

        Ok(expr)
    }

    fn parse_additive(&mut self) -> Result<Expr, SqlError> {
        let mut expr = self.parse_multiplicative()?;
        loop {
            let op = match self.peek().map(|t| &t.kind) {
                Some(TokenKind::Plus) => BinaryOp::Add,
                Some(TokenKind::Minus) => BinaryOp::Sub,
                _ => break,
            };
            self.advance();
            let right = self.parse_multiplicative()?;
            expr = Expr::Binary {
                left: Box::new(expr),
                op,
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_multiplicative(&mut self) -> Result<Expr, SqlError> {
        let mut expr = self.parse_unary()?;
        loop {
            let op = match self.peek().map(|t| &t.kind) {
                Some(TokenKind::Star) => BinaryOp::Mul,
                Some(TokenKind::Slash) => BinaryOp::Div,
                _ => break,
            };
            self.advance();
            let right = self.parse_unary()?;
            expr = Expr::Binary {
                left: Box::new(expr),
                op,
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_unary(&mut self) -> Result<Expr, SqlError> {
        let mut expr = if self.consume_kind(&TokenKind::Minus) {
            let inner = self.parse_unary()?;
            Expr::Unary {
                op: UnaryOp::Negate,
                expr: Box::new(inner),
            }
        } else {
            self.parse_primary()?
        };
        while self.consume_keyword(Keyword::Collate) {
            let collation = self.expect_identifier()?;
            expr = Expr::Collate {
                expr: Box::new(expr),
                collation,
            };
        }
        Ok(expr)
    }

    fn parse_primary(&mut self) -> Result<Expr, SqlError> {
        let offset = self.current_offset();
        match self.advance().map(|t| t.kind.clone()) {
            Some(TokenKind::Keyword(Keyword::Null)) => Ok(Expr::Literal(Literal::Null)),
            Some(TokenKind::Keyword(Keyword::True)) => Ok(Expr::Literal(Literal::Integer(1))),
            Some(TokenKind::Keyword(Keyword::False)) => Ok(Expr::Literal(Literal::Integer(0))),
            Some(TokenKind::Integer(n)) => Ok(Expr::Literal(Literal::Integer(n))),
            Some(TokenKind::Real(f)) => Ok(Expr::Literal(Literal::Real(f))),
            Some(TokenKind::String(s)) => Ok(Expr::Literal(Literal::Text(s))),
            Some(TokenKind::Blob(b)) => Ok(Expr::Literal(Literal::Blob(b))),
            Some(TokenKind::Parameter(param)) => self.register_parameter(param, offset),
            Some(TokenKind::Keyword(kw)) if kw.is_non_reserved_ident() => {
                let ident_tok = &self.tokens[self.pos - 1];
                let first = self.sql[ident_tok.start..ident_tok.end].to_owned();
                if self.consume_kind(&TokenKind::Dot) {
                    let col = self.expect_identifier()?;
                    Ok(Expr::Column {
                        table: Some(first),
                        name: col,
                    })
                } else {
                    Ok(Expr::Column {
                        table: None,
                        name: first,
                    })
                }
            }
            Some(TokenKind::Identifier(first)) => {
                if self.consume_kind(&TokenKind::LParen) {
                    if self.consume_kind(&TokenKind::Star) {
                        self.expect_kind(&TokenKind::RParen)?;
                        Ok(Expr::Function {
                            name: first,
                            args: Vec::new(),
                            wildcard: true,
                            distinct: false,
                        })
                    } else {
                        let distinct = self.consume_keyword(Keyword::Distinct);
                        let mut args = Vec::new();
                        if !self.consume_kind(&TokenKind::RParen) {
                            loop {
                                args.push(self.parse_expr()?);
                                if !self.consume_kind(&TokenKind::Comma) {
                                    break;
                                }
                            }
                            self.expect_kind(&TokenKind::RParen)?;
                        }
                        Ok(Expr::Function {
                            name: first,
                            args,
                            wildcard: false,
                            distinct,
                        })
                    }
                } else if self.consume_kind(&TokenKind::Dot) {
                    let col = self.expect_identifier()?;
                    Ok(Expr::Column {
                        table: Some(first),
                        name: col,
                    })
                } else {
                    Ok(Expr::Column {
                        table: None,
                        name: first,
                    })
                }
            }
            Some(TokenKind::LParen) => {
                let inner = self.parse_expr()?;
                self.expect_kind(&TokenKind::RParen)?;
                Ok(inner)
            }
            _ => Err(SqlError::new(offset, "expected expression")),
        }
    }

    fn register_parameter(
        &mut self,
        token: ParameterToken,
        offset: usize,
    ) -> Result<Expr, SqlError> {
        match token {
            ParameterToken::Anonymous => {
                let slot_one_based = self
                    .param_count
                    .checked_add(1)
                    .filter(|&n| n <= MAX_VARIABLE_NUMBER)
                    .ok_or_else(|| {
                        SqlError::new(
                            offset,
                            format!("too many SQL parameters (max {MAX_VARIABLE_NUMBER})"),
                        )
                    })?;
                self.param_count = slot_one_based;
                Ok(Expr::Parameter {
                    index: slot_one_based - 1,
                    name: None,
                })
            }
            ParameterToken::Positional(slot_one_based) => {
                if slot_one_based == 0 || slot_one_based > MAX_VARIABLE_NUMBER {
                    return Err(SqlError::new(
                        offset,
                        format!(
                            "parameter index {slot_one_based} out of range (1..={MAX_VARIABLE_NUMBER})"
                        ),
                    ));
                }
                self.param_count = self.param_count.max(slot_one_based);
                Ok(Expr::Parameter {
                    index: slot_one_based - 1,
                    name: None,
                })
            }
            ParameterToken::Named(name) => {
                if let Some(&(_, existing_idx)) = self.named_slots.iter().find(|(n, _)| n == &name)
                {
                    return Ok(Expr::Parameter {
                        index: existing_idx,
                        name: Some(name),
                    });
                }
                let slot_one_based = self
                    .param_count
                    .checked_add(1)
                    .filter(|&n| n <= MAX_VARIABLE_NUMBER)
                    .ok_or_else(|| {
                        SqlError::new(
                            offset,
                            format!("too many SQL parameters (max {MAX_VARIABLE_NUMBER})"),
                        )
                    })?;
                self.param_count = slot_one_based;
                let zero_based = slot_one_based - 1;
                self.named_slots.push((name.clone(), zero_based));
                Ok(Expr::Parameter {
                    index: zero_based,
                    name: Some(name),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_vertical_slice_script() {
        let sql = "
            CREATE TABLE users (
                id INTEGER PRIMARY KEY,
                name TEXT,
                age INTEGER
            );
            INSERT INTO users VALUES (1, 'Akshay', 23);
            INSERT INTO users VALUES (2, 'Rahul', 24);
            SELECT name, age
            FROM users
            WHERE age > 23
            ORDER BY age DESC;
        ";

        let stmts = parse_statements(sql).unwrap();
        assert_eq!(stmts.len(), 4);
        assert!(matches!(stmts[0], Statement::CreateTable { .. }));
        assert!(matches!(stmts[1], Statement::Insert { .. }));
        assert!(matches!(stmts[2], Statement::Insert { .. }));
        assert!(matches!(
            &stmts[3],
            Statement::Select(sel) if sel.filter.is_some()
        ));
    }
}
