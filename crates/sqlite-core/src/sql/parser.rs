//! Recursive-descent SQL parser producing [`Statement`] ASTs.

use crate::sql::ast::{
    AlterTableAction, BinaryOp, ColumnDef, CompoundOp, ConflictAction, CteDef, Expr,
    GeneratedColumnDef, GeneratedKind, IndexColumnDef, InsertSource, JoinClause, JoinType, Literal,
    NamedWindowDef, NullsOrder, OrderByItem, PragmaArg, QueryBody, QueryExpr, RaiseAction,
    SelectItem, SelectStatement, SortDirection, Statement, TableConstraint, TableRef, TriggerDef,
    TriggerEvent, TriggerTiming, UnaryOp, UpsertAction, UpsertClause, UpsertTarget,
    UpsertTargetColumn, WindowCall, WindowFrame, WindowFrameBound, WindowFrameExclude,
    WindowFrameUnits, WindowRef, WindowSpec, WithClause,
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
/// Returns `SqlError` on lexical or syntax errors.
pub fn parse_statements(sql: &str) -> Result<Vec<Statement>, SqlError> {
    if sql.len() > crate::runtime::limits().max_sql_length {
        return Err(SqlError::new(0, "SQL length limit exceeded"));
    }
    let tokens = tokenize(sql)?;
    check_stack_budget(&tokens)?;
    let mut parser = Parser {
        sql,
        tokens: &tokens,
        pos: 0,
        ctas: false,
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
    if sql.len() > crate::runtime::limits().max_sql_length {
        return Err(SqlError::new(0, "SQL length limit exceeded"));
    }
    let tokens = tokenize(sql)?;
    check_stack_budget(&tokens)?;
    let mut parser = Parser {
        sql,
        tokens: &tokens,
        pos: 0,
        ctas: false,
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
/// Returns `SqlError` if the input does not contain exactly one valid statement.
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
    ctas: bool,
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

    fn peek_ident_eq(&self, expected: &str) -> bool {
        matches!(
            self.peek().map(|t| &t.kind),
            Some(TokenKind::Identifier(ident)) if ident.eq_ignore_ascii_case(expected)
        )
    }

    fn consume_ident_eq(&mut self, expected: &str) -> bool {
        if self.peek_ident_eq(expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_ident_eq(&mut self, expected: &str) -> Result<(), SqlError> {
        if self.consume_ident_eq(expected) {
            Ok(())
        } else {
            Err(self.error_here(format!("expected {expected}")))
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

    #[allow(clippy::too_many_lines)]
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
        } else if self.consume_keyword(Keyword::With) {
            let with = self.parse_with_clause()?;
            if self.consume_keyword(Keyword::Select) || self.peek_keyword(Keyword::Values) {
                Ok(Statement::Select(Box::new(
                    self.parse_query_expr(Some(with))?,
                )))
            } else if self.consume_keyword(Keyword::Insert) {
                self.parse_insert(Some(with), None)
            } else if self.consume_keyword(Keyword::Replace) {
                self.parse_insert(Some(with), Some(ConflictAction::Replace))
            } else if self.consume_keyword(Keyword::Update) {
                self.parse_update(Some(with))
            } else if self.consume_keyword(Keyword::Delete) {
                self.parse_delete(Some(with))
            } else {
                Err(self.error_here("expected SELECT, INSERT, UPDATE, or DELETE after WITH clause"))
            }
        } else if self.consume_keyword(Keyword::Insert) {
            self.parse_insert(None, None)
        } else if self.consume_keyword(Keyword::Replace) {
            self.parse_insert(None, Some(ConflictAction::Replace))
        } else if self.consume_keyword(Keyword::Update) {
            self.parse_update(None)
        } else if self.consume_keyword(Keyword::Delete) {
            self.parse_delete(None)
        } else if self.consume_keyword(Keyword::Select) || self.peek_keyword(Keyword::Values) {
            Ok(Statement::Select(Box::new(self.parse_query_expr(None)?)))
        } else if self.consume_keyword(Keyword::Begin) {
            let mode = if self.consume_keyword(Keyword::Immediate) {
                crate::TransactionMode::Immediate
            } else if self.consume_keyword(Keyword::Exclusive) {
                crate::TransactionMode::Exclusive
            } else {
                self.consume_keyword(Keyword::Deferred);
                crate::TransactionMode::Deferred
            };
            self.consume_keyword(Keyword::Transaction);
            Ok(Statement::Begin(mode))
        } else if self.consume_keyword(Keyword::Commit) {
            let _ = self.consume_keyword(Keyword::Transaction);
            Ok(Statement::Commit)
        } else if self.consume_keyword(Keyword::Rollback) {
            let _ = self.consume_keyword(Keyword::Transaction);
            if self.consume_keyword(Keyword::To) {
                let _ = self.consume_keyword(Keyword::Savepoint);
                let name = self.expect_identifier()?;
                Ok(Statement::RollbackTo { name })
            } else {
                Ok(Statement::Rollback)
            }
        } else if self.consume_keyword(Keyword::Savepoint) {
            let name = self.expect_identifier()?;
            Ok(Statement::Savepoint { name })
        } else if self.consume_keyword(Keyword::Release) {
            let _ = self.consume_keyword(Keyword::Savepoint);
            let name = self.expect_identifier()?;
            Ok(Statement::Release { name })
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
            let into = if self.consume_keyword(Keyword::Into) {
                Some(self.parse_expr()?)
            } else {
                None
            };
            Ok(Statement::Vacuum { schema, into })
        } else if self.consume_ident_eq("REINDEX") {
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
            Ok(Statement::Reindex { target })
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
        if self.consume_keyword(Keyword::View) {
            return self.parse_create_view(start_byte);
        }
        if self.consume_ident_eq("TRIGGER") {
            return self.parse_create_trigger(start_byte);
        }
        self.parse_create_table(start_byte)
    }

    fn parse_create_trigger(&mut self, start_byte: usize) -> Result<Statement, SqlError> {
        let if_not_exists = if self.consume_keyword(Keyword::If) {
            self.expect_keyword(Keyword::Not)?;
            self.expect_keyword(Keyword::Exists)?;
            true
        } else {
            false
        };
        let name = self.expect_identifier()?;
        let timing = if self.consume_ident_eq("BEFORE") {
            TriggerTiming::Before
        } else if self.consume_ident_eq("AFTER") {
            TriggerTiming::After
        } else if self.consume_ident_eq("INSTEAD") {
            self.expect_ident_eq("OF")?;
            TriggerTiming::InsteadOf
        } else {
            TriggerTiming::Before
        };
        let event = if self.consume_keyword(Keyword::Insert) {
            TriggerEvent::Insert
        } else if self.consume_keyword(Keyword::Delete) {
            TriggerEvent::Delete
        } else if self.consume_keyword(Keyword::Update) {
            let mut columns = Vec::new();
            if self.consume_ident_eq("OF") {
                loop {
                    columns.push(self.expect_identifier()?);
                    if !self.consume_kind(&TokenKind::Comma) {
                        break;
                    }
                }
            }
            TriggerEvent::Update { columns }
        } else {
            return Err(self.error_here("expected INSERT, UPDATE, or DELETE in CREATE TRIGGER"));
        };
        self.expect_keyword(Keyword::On)?;
        let table = self.expect_identifier()?;
        if self.consume_ident_eq("FOR") {
            self.expect_ident_eq("EACH")?;
            self.expect_ident_eq("ROW")?;
        }
        let when = if self.consume_keyword(Keyword::When) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        self.expect_keyword(Keyword::Begin)?;
        let mut body = Vec::new();
        while !self.consume_keyword(Keyword::End) {
            let stmt = self.parse_statement()?;
            match &stmt {
                Statement::Insert { .. }
                | Statement::Update { .. }
                | Statement::Delete { .. }
                | Statement::Select(_) => {}
                _ => {
                    return Err(self.error_here(
                        "only INSERT, UPDATE, DELETE, and SELECT are allowed in trigger body",
                    ));
                }
            }
            self.expect_kind(&TokenKind::Semicolon)?;
            body.push(stmt);
        }
        if body.is_empty() {
            return Err(self.error_here("trigger body cannot be empty"));
        }
        let end_byte = self
            .pos
            .checked_sub(1)
            .and_then(|idx| self.tokens.get(idx))
            .map_or(self.sql.len(), |t| t.end);
        let raw_sql = self.sql[start_byte..end_byte].trim().to_owned();
        Ok(Statement::CreateTrigger(Box::new(TriggerDef {
            if_not_exists,
            name,
            timing,
            event,
            table,
            when,
            body,
            raw_sql,
        })))
    }

    fn parse_drop(&mut self) -> Result<Statement, SqlError> {
        enum DropKind {
            Table,
            Index,
            View,
            Trigger,
        }
        let kind = if self.consume_keyword(Keyword::Table) {
            DropKind::Table
        } else if self.consume_keyword(Keyword::Index) {
            DropKind::Index
        } else if self.consume_keyword(Keyword::View) {
            DropKind::View
        } else if self.consume_ident_eq("TRIGGER") {
            DropKind::Trigger
        } else {
            return Err(self.error_here("expected TABLE, INDEX, VIEW, or TRIGGER after DROP"));
        };
        let if_exists = if self.consume_keyword(Keyword::If) {
            self.expect_keyword(Keyword::Exists)?;
            true
        } else {
            false
        };
        let name = self.expect_identifier()?;
        Ok(match kind {
            DropKind::Table => Statement::DropTable { name, if_exists },
            DropKind::Index => Statement::DropIndex { name, if_exists },
            DropKind::View => Statement::DropView { name, if_exists },
            DropKind::Trigger => Statement::DropTrigger { name, if_exists },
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

        if self.consume_keyword(Keyword::Drop) {
            let _ = self.consume_keyword(Keyword::Column);
            let name = self.expect_identifier()?;
            return Ok(Statement::AlterTable {
                table,
                action: AlterTableAction::DropColumn { name },
            });
        }

        Err(self.error_here("expected RENAME, ADD, or DROP after ALTER TABLE"))
    }

    fn parse_create_index(
        &mut self,
        start_byte: usize,
        unique: bool,
    ) -> Result<Statement, SqlError> {
        let if_not_exists = if self.consume_keyword(Keyword::If) {
            self.expect_keyword(Keyword::Not)?;
            self.expect_keyword(Keyword::Exists)?;
            true
        } else {
            false
        };
        let name = self.expect_identifier()?;
        self.expect_keyword(Keyword::On)?;
        let table = self.expect_identifier()?;
        self.expect_kind(&TokenKind::LParen)?;

        let mut columns = Vec::new();
        loop {
            let parsed = self.parse_expr()?;
            let (inner, expr_collation) = match parsed {
                Expr::Collate { expr, collation } => (*expr, Some(collation)),
                other => (other, None),
            };
            let explicit_collation = if self.consume_keyword(Keyword::Collate) {
                Some(self.expect_identifier()?)
            } else {
                None
            };
            let collation = explicit_collation.or(expr_collation);
            let direction = if self.consume_keyword(Keyword::Desc) {
                SortDirection::Desc
            } else {
                let _ = self.consume_keyword(Keyword::Asc);
                SortDirection::Asc
            };
            let (column, expr) = match inner {
                Expr::Column { table: None, name } => (name, None),
                other => (String::new(), Some(other)),
            };
            columns.push(IndexColumnDef {
                column,
                expr,
                collation,
                direction,
            });
            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }

        self.expect_kind(&TokenKind::RParen)?;
        let where_clause = if self.consume_keyword(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let end_byte = self
            .pos
            .checked_sub(1)
            .and_then(|idx| self.tokens.get(idx))
            .map_or(self.sql.len(), |t| t.end);
        let raw_sql = self.sql[start_byte..end_byte].trim().to_owned();

        Ok(Statement::CreateIndex {
            if_not_exists,
            name,
            table,
            unique,
            columns,
            where_clause,
            raw_sql,
        })
    }

    #[allow(clippy::too_many_lines)]
    fn parse_create_table(&mut self, start_byte: usize) -> Result<Statement, SqlError> {
        self.expect_keyword(Keyword::Table)?;
        let if_not_exists = if self.consume_keyword(Keyword::If) {
            self.expect_keyword(Keyword::Not)?;
            self.expect_keyword(Keyword::Exists)?;
            true
        } else {
            false
        };
        let name = self.expect_identifier()?;
        if self.consume_keyword(Keyword::As) {
            self.ctas = true;
            let query = Box::new(self.parse_subquery_expr()?);
            self.ctas = false;
            return Ok(Statement::CreateTableAs {
                if_not_exists,
                name,
                query,
            });
        }
        self.expect_kind(&TokenKind::LParen)?;

        let mut columns: Vec<ColumnDef> = Vec::new();
        let mut constraints: Vec<TableConstraint> = Vec::new();
        loop {
            let is_table_constraint = matches!(
                self.peek().map(|t| &t.kind),
                Some(TokenKind::Keyword(
                    Keyword::Primary
                        | Keyword::Unique
                        | Keyword::Check
                        | Keyword::Foreign
                        | Keyword::Constraint
                ))
            );
            if is_table_constraint {
                let constraint_name = if self.consume_keyword(Keyword::Constraint) {
                    Some(self.expect_identifier()?)
                } else {
                    None
                };
                if self.consume_keyword(Keyword::Primary) {
                    self.expect_keyword(Keyword::Key)?;
                    let target_cols = self.parse_parenthesized_index_col_list()?;
                    let single_col_pk = target_cols.len() == 1;
                    let mut dup_pk = false;
                    for (ord, col_ref) in target_cols.iter().enumerate() {
                        if let Some(col) = columns
                            .iter_mut()
                            .find(|c| c.name.eq_ignore_ascii_case(&col_ref.column))
                        {
                            if col.primary_key || col.pk_ordinal > 0 {
                                dup_pk = true;
                                break;
                            }
                            col.pk_ordinal = u16::try_from(ord + 1).unwrap_or(u16::MAX);
                            if single_col_pk {
                                col.primary_key = true;
                            }
                        }
                    }
                    if dup_pk {
                        return Err(self.error_here("table has multiple PRIMARY KEY declarations"));
                    }
                    constraints.push(TableConstraint::PrimaryKey {
                        name: constraint_name,
                        columns: target_cols,
                    });
                } else if self.consume_keyword(Keyword::Unique) {
                    let target_cols = self.parse_parenthesized_index_col_list()?;
                    constraints.push(TableConstraint::Unique {
                        name: constraint_name,
                        columns: target_cols,
                    });
                } else if self.consume_keyword(Keyword::Check) {
                    self.expect_kind(&TokenKind::LParen)?;
                    let expr = self.parse_expr()?;
                    self.expect_kind(&TokenKind::RParen)?;
                    constraints.push(TableConstraint::Check {
                        name: constraint_name,
                        expr,
                    });
                } else if self.consume_keyword(Keyword::Foreign) {
                    self.expect_keyword(Keyword::Key)?;
                    let fk_cols = self.parse_parenthesized_ident_list()?;
                    self.expect_keyword(Keyword::References)?;
                    let fk = self.parse_foreign_key_def()?;
                    constraints.push(TableConstraint::ForeignKey {
                        name: constraint_name,
                        columns: fk_cols,
                        fk,
                    });
                } else {
                    return Err(self.error_here(
                        "expected PRIMARY KEY, UNIQUE, CHECK, or FOREIGN KEY after CONSTRAINT",
                    ));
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
        let mut strict = false;
        let mut without_rowid = false;
        loop {
            if self.consume_ident_eq("STRICT") {
                if strict {
                    return Err(self.error_here("duplicate STRICT table option"));
                }
                strict = true;
            } else if self.consume_ident_eq("WITHOUT") {
                if !self.consume_ident_eq("ROWID") {
                    return Err(self.error_here("expected ROWID after WITHOUT"));
                }
                if without_rowid {
                    return Err(self.error_here("duplicate WITHOUT ROWID table option"));
                }
                without_rowid = true;
            } else {
                break;
            }
            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
            if !self.peek_ident_eq("STRICT") && !self.peek_ident_eq("WITHOUT") {
                return Err(self.error_here("expected table option after ','"));
            }
        }
        let end_byte = self
            .pos
            .checked_sub(1)
            .and_then(|idx| self.tokens.get(idx))
            .map_or(self.sql.len(), |t| t.end);
        let raw_sql = self.sql[start_byte..end_byte].trim().to_owned();

        Ok(Statement::CreateTable {
            if_not_exists,
            name,
            columns,
            constraints,
            strict,
            without_rowid,
            raw_sql,
        })
    }

    fn parse_parenthesized_index_col_list(&mut self) -> Result<Vec<IndexColumnDef>, SqlError> {
        self.expect_kind(&TokenKind::LParen)?;
        let mut cols = Vec::new();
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
            cols.push(IndexColumnDef {
                column,
                expr: None,
                collation,
                direction,
            });
            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }
        self.expect_kind(&TokenKind::RParen)?;
        Ok(cols)
    }

    #[allow(clippy::too_many_lines)]
    fn parse_column_def(&mut self) -> Result<(ColumnDef, String), SqlError> {
        let start_byte = self.current_offset();
        let col_name = self.expect_identifier()?;
        let mut type_parts = Vec::new();
        let mut primary_key = false;
        let mut pk_desc = false;
        let mut autoincrement = false;
        let mut not_null = false;
        let mut unique = false;
        let mut default_value = None;
        let mut default_expr = None;
        let mut default_sql = None;
        let mut collation = None;
        let mut checks = Vec::new();
        let mut foreign_keys = Vec::new();
        let mut generated = None;

        while let Some(tok) = self.peek() {
            match &tok.kind {
                TokenKind::Comma | TokenKind::RParen | TokenKind::Semicolon => break,
                TokenKind::Keyword(Keyword::Constraint) => {
                    self.advance();
                    let _ = self.expect_identifier()?;
                }
                TokenKind::Keyword(Keyword::Primary) => {
                    self.advance();
                    self.expect_keyword(Keyword::Key)?;
                    if self.consume_keyword(Keyword::Desc) {
                        pk_desc = true;
                    } else {
                        let _ = self.consume_keyword(Keyword::Asc);
                        pk_desc = false;
                    }
                    if self.consume_ident_eq("AUTOINCREMENT") {
                        autoincrement = true;
                    }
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
                TokenKind::Keyword(Keyword::Check) => {
                    self.advance();
                    self.expect_kind(&TokenKind::LParen)?;
                    checks.push(self.parse_expr()?);
                    self.expect_kind(&TokenKind::RParen)?;
                }
                TokenKind::Keyword(Keyword::Default) => {
                    self.advance();
                    let (expr, raw_dflt) = self.parse_default(&col_name)?;
                    (default_value, default_expr) = match expr {
                        Expr::Literal(lit) => (Some(lit), None),
                        other => (None, Some(Box::new(other))),
                    };
                    default_sql = Some(raw_dflt);
                }
                TokenKind::Keyword(Keyword::References) => {
                    self.advance();
                    foreign_keys.push(self.parse_foreign_key_def()?);
                }
                TokenKind::Keyword(Keyword::As) => {
                    self.advance();
                    self.expect_kind(&TokenKind::LParen)?;
                    let expr = self.parse_expr()?;
                    self.expect_kind(&TokenKind::RParen)?;
                    let kind = if self.consume_ident_eq("STORED") {
                        GeneratedKind::Stored
                    } else {
                        let _ = self.consume_ident_eq("VIRTUAL");
                        GeneratedKind::Virtual
                    };
                    generated = Some(GeneratedColumnDef { expr, kind });
                }
                TokenKind::Identifier(part)
                    if part.eq_ignore_ascii_case("GENERATED")
                        && matches!(
                            self.tokens.get(self.pos + 1).map(|t| &t.kind),
                            Some(TokenKind::Identifier(a)) if a.eq_ignore_ascii_case("ALWAYS")
                        )
                        && matches!(
                            self.tokens.get(self.pos + 2).map(|t| &t.kind),
                            Some(TokenKind::Keyword(Keyword::As))
                        ) =>
                {
                    self.pos += 3;
                    self.expect_kind(&TokenKind::LParen)?;
                    let expr = self.parse_expr()?;
                    self.expect_kind(&TokenKind::RParen)?;
                    let kind = if self.consume_ident_eq("STORED") {
                        GeneratedKind::Stored
                    } else {
                        let _ = self.consume_ident_eq("VIRTUAL");
                        GeneratedKind::Virtual
                    };
                    generated = Some(GeneratedColumnDef { expr, kind });
                }
                TokenKind::Identifier(part) => {
                    type_parts.push(part.clone());
                    self.advance();
                }
                TokenKind::Keyword(Keyword::Plan | Keyword::Query) => {
                    type_parts.push(self.sql[tok.start..tok.end].to_owned());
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
                pk_desc,
                autoincrement,
                pk_ordinal: u16::from(primary_key),
                not_null,
                unique,
                default_value,
                default_sql,
                default_expr,
                collation,
                checks,
                foreign_keys,
                generated,
            },
            raw_col_def,
        ))
    }

    fn parse_create_view(&mut self, start_byte: usize) -> Result<Statement, SqlError> {
        let if_not_exists = if self.consume_keyword(Keyword::If) {
            self.expect_keyword(Keyword::Not)?;
            self.expect_keyword(Keyword::Exists)?;
            true
        } else {
            false
        };
        let name = self.expect_identifier()?;
        let columns = if self.peek().is_some_and(|t| t.kind == TokenKind::LParen) {
            Some(self.parse_parenthesized_ident_list()?)
        } else {
            None
        };
        self.expect_keyword(Keyword::As)?;
        let with = if self.consume_keyword(Keyword::With) {
            Some(self.parse_with_clause()?)
        } else {
            None
        };
        if !self.peek_keyword(Keyword::Values) {
            self.expect_keyword(Keyword::Select)?;
        }
        let query = Box::new(self.parse_query_expr(with)?);
        let end_byte = self
            .pos
            .checked_sub(1)
            .and_then(|idx| self.tokens.get(idx))
            .map_or(self.sql.len(), |t| t.end);
        let raw_sql = self.sql[start_byte..end_byte].trim().to_owned();
        Ok(Statement::CreateView {
            if_not_exists,
            name,
            columns,
            query,
            raw_sql,
        })
    }

    fn parse_parenthesized_ident_list(&mut self) -> Result<Vec<String>, SqlError> {
        self.expect_kind(&TokenKind::LParen)?;
        let mut cols = Vec::new();
        loop {
            cols.push(self.expect_identifier()?);
            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }
        self.expect_kind(&TokenKind::RParen)?;
        Ok(cols)
    }

    fn parse_foreign_key_def(&mut self) -> Result<crate::sql::ForeignKeyDef, SqlError> {
        let parent_table = self.expect_identifier()?;
        let parent_columns = if self.peek().is_some_and(|t| t.kind == TokenKind::LParen) {
            Some(self.parse_parenthesized_ident_list()?)
        } else {
            None
        };
        let mut on_delete = crate::sql::ForeignKeyAction::NoAction;
        let mut on_update = crate::sql::ForeignKeyAction::NoAction;
        let mut match_clause = String::from("NONE");
        let mut deferrable = false;
        let mut initially_deferred = false;

        loop {
            if self.consume_keyword(Keyword::On) {
                if self.consume_keyword(Keyword::Delete) {
                    on_delete = self.parse_fk_action()?;
                } else if self.consume_keyword(Keyword::Update) {
                    on_update = self.parse_fk_action()?;
                } else {
                    return Err(self.error_here("expected DELETE or UPDATE after ON"));
                }
            } else if self.consume_keyword(Keyword::Match) {
                match_clause = self.expect_identifier()?.to_ascii_uppercase();
            } else if self.consume_keyword(Keyword::Not) {
                self.expect_keyword(Keyword::Deferrable)?;
                deferrable = false;
                initially_deferred = false;
                if self.consume_keyword(Keyword::Initially) {
                    if self.consume_keyword(Keyword::Deferred) {
                        initially_deferred = true;
                    } else {
                        self.expect_keyword(Keyword::Immediate)?;
                    }
                }
            } else if self.consume_keyword(Keyword::Deferrable) {
                deferrable = true;
                if self.consume_keyword(Keyword::Initially) {
                    if self.consume_keyword(Keyword::Deferred) {
                        initially_deferred = true;
                    } else {
                        self.expect_keyword(Keyword::Immediate)?;
                    }
                }
            } else {
                break;
            }
        }

        Ok(crate::sql::ForeignKeyDef {
            parent_table,
            parent_columns,
            on_delete,
            on_update,
            match_clause,
            deferrable,
            initially_deferred,
        })
    }

    fn parse_fk_action(&mut self) -> Result<crate::sql::ForeignKeyAction, SqlError> {
        use crate::sql::ForeignKeyAction;
        if self.consume_keyword(Keyword::Cascade) {
            Ok(ForeignKeyAction::Cascade)
        } else if self.consume_keyword(Keyword::Restrict) {
            Ok(ForeignKeyAction::Restrict)
        } else if self.consume_keyword(Keyword::No) {
            self.expect_keyword(Keyword::Action)?;
            Ok(ForeignKeyAction::NoAction)
        } else if self.consume_keyword(Keyword::Set) {
            if self.consume_keyword(Keyword::Null) {
                Ok(ForeignKeyAction::SetNull)
            } else if self.consume_keyword(Keyword::Default) {
                Ok(ForeignKeyAction::SetDefault)
            } else {
                Err(self.error_here("expected NULL or DEFAULT after SET"))
            }
        } else {
            Err(self.error_here("expected CASCADE, RESTRICT, NO ACTION, SET NULL, or SET DEFAULT"))
        }
    }

    fn parse_default(&mut self, column: &str) -> Result<(Expr, String), SqlError> {
        let wrapped = self.consume_kind(&TokenKind::LParen);
        let start = if wrapped {
            self.tokens[self.pos - 1].end
        } else {
            self.current_offset()
        };
        let expr = if wrapped {
            let expr = self.parse_expr()?;
            crate::sql::try_visit_expr(&expr, &mut |node| {
                if matches!(
                    node,
                    Expr::Column { .. }
                        | Expr::Parameter { .. }
                        | Expr::ScalarSubquery(_)
                        | Expr::Exists { .. }
                        | Expr::InSubquery { .. }
                        | Expr::Window(_)
                        | Expr::Raise(_)
                ) {
                    return Err(SqlError::new(
                        start,
                        format!("default value of column [{column}] is not constant"),
                    ));
                }
                Ok(true)
            })?;
            expr
        } else {
            match self.peek().map(|t| &t.kind) {
                Some(
                    TokenKind::Keyword(
                        Keyword::CurrentTime
                        | Keyword::CurrentTimestamp
                        | Keyword::CurrentDate
                        | Keyword::Null
                        | Keyword::True
                        | Keyword::False,
                    )
                    | TokenKind::String(_)
                    | TokenKind::Blob(_)
                    | TokenKind::Integer(_)
                    | TokenKind::Real(_),
                ) => self.parse_primary()?,
                Some(TokenKind::Plus | TokenKind::Minus)
                    if matches!(
                        self.tokens.get(self.pos + 1).map(|t| &t.kind),
                        Some(TokenKind::Integer(_) | TokenKind::Real(_))
                    ) =>
                {
                    self.parse_prefix()?
                }
                Some(TokenKind::Identifier(_)) => {
                    Expr::Literal(Literal::Text(self.expect_identifier()?))
                }
                _ => {
                    return Err(
                        self.error_here("expected DEFAULT literal or parenthesized expression")
                    );
                }
            }
        };
        let end = if wrapped {
            self.current_offset()
        } else {
            self.tokens[self.pos - 1].end
        };
        if wrapped {
            self.expect_kind(&TokenKind::RParen)?;
        }
        // Keep signed literals available for reading old records after ADD COLUMN.
        let expr = match expr {
            Expr::Unary {
                op: UnaryOp::Negate,
                expr: inner,
            } => match *inner {
                Expr::Literal(Literal::Integer(i)) if i != i64::MIN => {
                    Expr::Literal(Literal::Integer(-i))
                }
                Expr::Literal(Literal::Real(f)) => Expr::Literal(Literal::Real(-f)),
                other => Expr::Unary {
                    op: UnaryOp::Negate,
                    expr: Box::new(other),
                },
            },
            other => other,
        };
        Ok((expr, self.sql[start..end].trim().to_owned()))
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

    fn parse_optional_conflict_action(&mut self) -> Result<ConflictAction, SqlError> {
        if !self.consume_keyword(Keyword::Or) {
            return Ok(ConflictAction::Abort);
        }
        if self.consume_keyword(Keyword::Abort) {
            Ok(ConflictAction::Abort)
        } else if self.consume_keyword(Keyword::Fail) {
            Ok(ConflictAction::Fail)
        } else if self.consume_keyword(Keyword::Ignore) {
            Ok(ConflictAction::Ignore)
        } else if self.consume_keyword(Keyword::Replace) {
            Ok(ConflictAction::Replace)
        } else if self.consume_keyword(Keyword::Rollback) {
            Ok(ConflictAction::Rollback)
        } else {
            Err(self.error_here("expected ABORT, FAIL, IGNORE, REPLACE, or ROLLBACK after OR"))
        }
    }

    fn parse_optional_returning(&mut self) -> Result<Vec<SelectItem>, SqlError> {
        if self.consume_keyword(Keyword::Returning) {
            self.parse_select_item_list()
        } else {
            Ok(Vec::new())
        }
    }

    fn parse_select_item_list(&mut self) -> Result<Vec<SelectItem>, SqlError> {
        let mut columns = Vec::new();
        loop {
            if self.consume_kind(&TokenKind::Star) {
                columns.push(SelectItem::Wildcard { table: None });
            } else if let Some(qualifier) = self.consume_qualified_wildcard() {
                columns.push(SelectItem::Wildcard {
                    table: Some(qualifier),
                });
            } else {
                let start = self.current_offset();
                let expr = self.parse_expr()?;
                let end = self.tokens[self.pos - 1].end;
                let alias = self.parse_optional_alias()?.or_else(|| {
                    (self.ctas && !matches!(expr, Expr::Column { .. }))
                        .then(|| self.sql[start..end].to_owned())
                });
                columns.push(SelectItem::Expr { expr, alias });
            }

            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }
        Ok(columns)
    }

    #[allow(clippy::too_many_lines)]
    fn parse_insert(
        &mut self,
        with: Option<WithClause>,
        forced_action: Option<ConflictAction>,
    ) -> Result<Statement, SqlError> {
        let conflict_action = if let Some(action) = forced_action {
            action
        } else {
            self.parse_optional_conflict_action()?
        };
        self.expect_keyword(Keyword::Into)?;
        let table = self.expect_identifier()?;
        let alias = if self.consume_keyword(Keyword::As) {
            Some(self.expect_identifier()?)
        } else {
            None
        };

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

        let (source, insert_with) = if self.consume_keyword(Keyword::Values) {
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
            (InsertSource::Values(values), with)
        } else if self.consume_keyword(Keyword::Select) {
            (
                InsertSource::Select(Box::new(self.parse_query_expr(with)?)),
                None,
            )
        } else if self.consume_keyword(Keyword::Default) {
            self.expect_keyword(Keyword::Values)?;
            (InsertSource::DefaultValues, with)
        } else {
            return Err(self.error_here("expected VALUES, SELECT, or DEFAULT VALUES in INSERT"));
        };

        let mut on_conflict = Vec::new();
        while self.consume_keyword(Keyword::On) {
            if !self.consume_ident_eq("CONFLICT") {
                return Err(self.error_here("expected CONFLICT after ON"));
            }
            let target = if self.consume_kind(&TokenKind::LParen) {
                let mut target_cols = Vec::new();
                loop {
                    let name = self.expect_identifier()?;
                    let collation = if self.consume_keyword(Keyword::Collate) {
                        Some(self.expect_identifier()?)
                    } else {
                        None
                    };
                    let _ =
                        self.consume_keyword(Keyword::Asc) || self.consume_keyword(Keyword::Desc);
                    target_cols.push(UpsertTargetColumn { name, collation });
                    if !self.consume_kind(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect_kind(&TokenKind::RParen)?;
                let where_clause = if self.consume_keyword(Keyword::Where) {
                    Some(self.parse_expr()?)
                } else {
                    None
                };
                Some(UpsertTarget {
                    columns: target_cols,
                    where_clause,
                })
            } else {
                None
            };

            if !self.consume_ident_eq("DO") {
                return Err(self.error_here("expected DO in ON CONFLICT clause"));
            }
            let action = if self.consume_ident_eq("NOTHING") {
                UpsertAction::DoNothing
            } else if self.consume_keyword(Keyword::Update) {
                if target.is_none() {
                    return Err(self.error_here("ON CONFLICT DO UPDATE requires a conflict target"));
                }
                self.expect_keyword(Keyword::Set)?;
                let mut assignments = Vec::new();
                loop {
                    let col = self.expect_identifier()?;
                    self.expect_kind(&TokenKind::Eq)?;
                    let val = self.parse_expr()?;
                    assignments.push((col, val));
                    if !self.consume_kind(&TokenKind::Comma) {
                        break;
                    }
                }
                let where_clause = if self.consume_keyword(Keyword::Where) {
                    Some(self.parse_expr()?)
                } else {
                    None
                };
                UpsertAction::DoUpdate {
                    assignments,
                    where_clause,
                }
            } else {
                return Err(self.error_here("expected NOTHING or UPDATE after DO"));
            };

            on_conflict.push(UpsertClause { target, action });
        }

        let returning = self.parse_optional_returning()?;

        Ok(Statement::Insert {
            with: insert_with,
            conflict_action,
            table,
            alias,
            columns,
            source,
            on_conflict,
            returning,
        })
    }

    fn parse_with_clause(&mut self) -> Result<WithClause, SqlError> {
        let recursive = self.consume_ident_eq("RECURSIVE");
        let mut ctes = Vec::new();
        loop {
            let name = self.expect_identifier()?;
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
            self.expect_keyword(Keyword::As)?;
            let materialized = if self.consume_ident_eq("MATERIALIZED") {
                Some(true)
            } else if self.consume_keyword(Keyword::Not) {
                if !self.consume_ident_eq("MATERIALIZED") {
                    return Err(self.error_here("expected MATERIALIZED after NOT in CTE"));
                }
                Some(false)
            } else {
                None
            };
            self.expect_kind(&TokenKind::LParen)?;
            let query = Box::new(self.parse_subquery_expr()?);
            self.expect_kind(&TokenKind::RParen)?;
            ctes.push(CteDef {
                name,
                columns,
                materialized,
                query,
            });
            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }
        Ok(WithClause { recursive, ctes })
    }

    fn parse_subquery_expr(&mut self) -> Result<QueryExpr, SqlError> {
        let with = if self.consume_keyword(Keyword::With) {
            Some(self.parse_with_clause()?)
        } else {
            None
        };
        if !self.peek_keyword(Keyword::Values) {
            self.expect_keyword(Keyword::Select)?;
        }
        self.parse_query_expr(with)
    }

    fn consume_compound_op(&mut self) -> Option<CompoundOp> {
        if self.consume_keyword(Keyword::Union) {
            if self.consume_keyword(Keyword::All) {
                Some(CompoundOp::UnionAll)
            } else {
                Some(CompoundOp::Union)
            }
        } else if self.consume_keyword(Keyword::Intersect) {
            Some(CompoundOp::Intersect)
        } else if self.consume_keyword(Keyword::Except) {
            Some(CompoundOp::Except)
        } else {
            None
        }
    }

    fn parse_query_expr(&mut self, with: Option<WithClause>) -> Result<QueryExpr, SqlError> {
        let first = self.parse_select_arm()?;
        let mut body = QueryBody::Select(Box::new(first));
        while let Some(op) = self.consume_compound_op() {
            let prev_arm = match &body {
                QueryBody::Select(s) => s,
                QueryBody::Compound { right, .. } => right,
            };
            if !prev_arm.order_by.is_empty()
                || prev_arm.limit.is_some()
                || prev_arm.offset.is_some()
            {
                return Err(self.error_here(
                    "ORDER BY and LIMIT clauses must follow the final compound SELECT arm",
                ));
            }
            if !self.peek_keyword(Keyword::Values) {
                self.expect_keyword(Keyword::Select)?;
            }
            let next = self.parse_select_arm()?;
            body = QueryBody::Compound {
                left: Box::new(body),
                op,
                right: Box::new(next),
            };
        }

        let (order_by, limit, offset) = match &mut body {
            QueryBody::Select(_) => (Vec::new(), None, None),
            QueryBody::Compound { right, .. } => (
                std::mem::take(&mut right.order_by),
                right.limit.take(),
                right.offset.take(),
            ),
        };

        Ok(QueryExpr {
            with,
            body,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_row_args(&mut self) -> Result<Vec<Expr>, SqlError> {
        self.expect_kind(&TokenKind::LParen)?;
        let mut args = vec![];
        if !self.consume_kind(&TokenKind::RParen) {
            loop {
                args.push(self.parse_expr()?);
                if !self.consume_kind(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect_kind(&TokenKind::RParen)?;
        }
        Ok(args)
    }
    fn parse_values_arm(&mut self) -> Result<SelectStatement, SqlError> {
        let mut rows: Vec<Vec<Expr>> = vec![];
        loop {
            let row = self.parse_row_args()?;
            if row.is_empty() || rows.first().is_some_and(|r| r.len() != row.len()) {
                return Err(
                    self.error_here("all VALUES must have the same nonzero number of terms")
                );
            }
            rows.push(row);
            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }
        Ok(SelectStatement {
            distinct: false,
            columns: vec![SelectItem::Wildcard { table: None }],
            from: Some(TableRef::Rows {
                name: None,
                rows,
                alias: None,
            }),
            joins: vec![],
            filter: None,
            group_by: vec![],
            having: None,
            windows: vec![],
            order_by: vec![],
            limit: None,
            offset: None,
        })
    }

    fn parse_select_arm(&mut self) -> Result<SelectStatement, SqlError> {
        if self.consume_keyword(Keyword::Values) {
            return self.parse_values_arm();
        }
        let distinct = self.consume_keyword(Keyword::Distinct);
        let columns = self.parse_select_item_list()?;

        let (from, joins) = if self.consume_keyword(Keyword::From) {
            let (table, joins) = self.parse_from_group()?;
            (Some(table), joins)
        } else {
            (None, Vec::new())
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

        let mut windows = Vec::new();
        if self.consume_ident_eq("WINDOW") {
            loop {
                let name = self.expect_identifier()?;
                self.expect_keyword(Keyword::As)?;
                self.expect_kind(&TokenKind::LParen)?;
                let spec = self.parse_window_spec()?;
                self.expect_kind(&TokenKind::RParen)?;
                windows.push(NamedWindowDef { name, spec });
                if !self.consume_kind(&TokenKind::Comma) {
                    break;
                }
            }
        }

        let order_by = if self.consume_keyword(Keyword::Order) {
            self.expect_keyword(Keyword::By)?;
            self.parse_order_by_list()?
        } else {
            Vec::new()
        };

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

        Ok(SelectStatement {
            distinct,
            columns,
            from,
            joins,
            filter,
            group_by,
            having,
            windows,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_order_by_list(&mut self) -> Result<Vec<OrderByItem>, SqlError> {
        let mut order_by = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let direction = if self.consume_keyword(Keyword::Desc) {
                SortDirection::Desc
            } else {
                let _ = self.consume_keyword(Keyword::Asc);
                SortDirection::Asc
            };
            let nulls = if self.consume_ident_eq("NULLS") {
                if self.consume_ident_eq("FIRST") {
                    Some(NullsOrder::First)
                } else if self.consume_ident_eq("LAST") {
                    Some(NullsOrder::Last)
                } else {
                    return Err(self.error_here("expected FIRST or LAST after NULLS"));
                }
            } else {
                None
            };
            order_by.push(OrderByItem {
                expr,
                direction,
                nulls,
            });
            if !self.consume_kind(&TokenKind::Comma) {
                break;
            }
        }
        Ok(order_by)
    }

    // Unaliased parentheses around the left input already follow the
    // left-associative evaluation order. Keep the original qualifiers in scope.
    fn parse_from_group(&mut self) -> Result<(TableRef, Vec<JoinClause>), SqlError> {
        let mut depth = 0;
        while matches!(self.peek().map(|t| &t.kind), Some(TokenKind::LParen))
            && !matches!(
                self.tokens.get(self.pos + 1).map(|t| &t.kind),
                Some(TokenKind::Keyword(
                    Keyword::Select | Keyword::With | Keyword::Values
                ))
            )
        {
            self.advance();
            depth += 1;
        }
        let table = self.parse_table_ref()?;
        let mut joins = self.parse_joins()?;
        for _ in 0..depth {
            self.expect_kind(&TokenKind::RParen)?;
            joins.extend(self.parse_joins()?);
        }
        Ok((table, joins))
    }

    fn parse_joins(&mut self) -> Result<Vec<JoinClause>, SqlError> {
        let mut joins = Vec::new();
        loop {
            let natural = self.consume_keyword(Keyword::Natural);
            let cross = self.consume_keyword(Keyword::Cross);
            let join_type = if cross {
                self.expect_keyword(Keyword::Join)?;
                JoinType::Inner
            } else if let Some(kind) = self.consume_join_prefix()? {
                kind
            } else if natural {
                return Err(self.error_here("expected JOIN after NATURAL"));
            } else if self.consume_kind(&TokenKind::Comma) {
                JoinType::Inner
            } else {
                break;
            };
            let table = self.parse_table_ref()?;
            let columns = if natural {
                if self.peek_keyword(Keyword::On) || self.peek_keyword(Keyword::Using) {
                    return Err(
                        self.error_here("a NATURAL join may not have an ON or USING clause")
                    );
                }
                Some(crate::sql::ast::JoinColumns::Natural)
            } else if self.consume_keyword(Keyword::Using) {
                Some(crate::sql::ast::JoinColumns::Using(
                    self.parse_parenthesized_ident_list()?,
                ))
            } else {
                None
            };
            let on = if columns.is_none() && self.consume_keyword(Keyword::On) {
                Some(self.parse_expr()?)
            } else {
                None
            };
            if self.peek_keyword(Keyword::On) || self.peek_keyword(Keyword::Using) {
                return Err(self.error_here("conflicting join constraints"));
            }
            joins.push(JoinClause {
                columns,
                cross,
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
        ) || matches!(
            (
                self.tokens.get(self.pos),
                self.tokens.get(self.pos + 1),
                self.tokens.get(self.pos + 2)
            ),
            (
                Some(Token {
                    kind: TokenKind::Keyword(kw),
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
            ) if kw.is_non_reserved_ident()
        );
        if !is_match {
            return None;
        }
        let tok = self.tokens.get(self.pos)?;
        let table = match &tok.kind {
            TokenKind::Identifier(name) => name.clone(),
            TokenKind::Keyword(kw) if kw.is_non_reserved_ident() => {
                self.sql[tok.start..tok.end].to_owned()
            }
            _ => return None,
        };
        self.pos += 3;
        Some(table)
    }

    fn parse_optional_alias(&mut self) -> Result<Option<String>, SqlError> {
        let is_window_clause = self.peek_ident_eq("WINDOW")
            && matches!(
                self.tokens.get(self.pos + 1).map(|t| &t.kind),
                Some(TokenKind::Identifier(_))
            )
            && matches!(
                self.tokens.get(self.pos + 2).map(|t| &t.kind),
                Some(TokenKind::Keyword(Keyword::As))
            );
        if is_window_clause {
            return Ok(None);
        }
        if self.consume_keyword(Keyword::As)
            || matches!(
                self.peek(),
                Some(Token {
                    kind: TokenKind::Identifier(_),
                    ..
                })
            )
            || matches!(
                self.peek(),
                Some(Token {
                    kind: TokenKind::Keyword(Keyword::Key | Keyword::Plan | Keyword::Query),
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
        if self.consume_kind(&TokenKind::LParen) {
            let query = self.parse_subquery_expr()?;
            self.expect_kind(&TokenKind::RParen)?;
            let alias = self.parse_optional_alias()?;
            Ok(TableRef::Subquery {
                query: Box::new(query),
                alias,
            })
        } else {
            let name = self.expect_identifier()?;
            if matches!(self.peek().map(|t| &t.kind), Some(TokenKind::LParen)) {
                let args = self.parse_row_args()?;
                return Ok(TableRef::Rows {
                    name: Some(name),
                    rows: vec![args],
                    alias: self.parse_optional_alias()?,
                });
            }
            let alias = self.parse_optional_alias()?;
            Ok(TableRef::Table { name, alias })
        }
    }

    fn consume_join_prefix(&mut self) -> Result<Option<JoinType>, SqlError> {
        if self.consume_keyword(Keyword::Inner) {
            self.expect_keyword(Keyword::Join)?;
            return Ok(Some(JoinType::Inner));
        }
        for (keyword, kind) in [
            (Keyword::Left, JoinType::Left),
            (Keyword::Right, JoinType::Right),
            (Keyword::Full, JoinType::Full),
        ] {
            if self.consume_keyword(keyword) {
                self.consume_keyword(Keyword::Outer);
                self.expect_keyword(Keyword::Join)?;
                return Ok(Some(kind));
            }
        }
        if self.consume_keyword(Keyword::Join) {
            return Ok(Some(JoinType::Inner));
        }
        Ok(None)
    }

    fn parse_update(&mut self, with: Option<WithClause>) -> Result<Statement, SqlError> {
        let conflict_action = self.parse_optional_conflict_action()?;
        let table = self.expect_identifier()?;
        let alias = self.parse_optional_alias()?;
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

        let (from, joins) = if self.consume_keyword(Keyword::From) {
            let first = self.parse_table_ref()?;
            let joins = self.parse_joins()?;
            (Some(first), joins)
        } else {
            (None, Vec::new())
        };

        let filter = if self.consume_keyword(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let returning = self.parse_optional_returning()?;

        Ok(Statement::Update {
            with,
            conflict_action,
            table,
            alias,
            assignments,
            from,
            joins,
            filter,
            returning,
        })
    }

    fn parse_delete(&mut self, with: Option<WithClause>) -> Result<Statement, SqlError> {
        self.expect_keyword(Keyword::From)?;
        let table = self.expect_identifier()?;
        let filter = if self.consume_keyword(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let returning = self.parse_optional_returning()?;
        Ok(Statement::Delete {
            with,
            table,
            filter,
            returning,
        })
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

    #[allow(clippy::too_many_lines)]
    fn parse_comparison(&mut self) -> Result<Expr, SqlError> {
        let mut expr = self.parse_bitwise()?;

        if self.consume_keyword(Keyword::Is) {
            let mut negated = self.consume_keyword(Keyword::Not);
            if self.consume_keyword(Keyword::Distinct) {
                self.expect_keyword(Keyword::From)?;
                negated = !negated;
            }
            let right = self.parse_bitwise()?;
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
            let low = self.parse_bitwise()?;
            self.expect_keyword(Keyword::And)?;
            let high = self.parse_bitwise()?;
            return Ok(Expr::Between {
                expr: Box::new(expr),
                low: Box::new(low),
                high: Box::new(high),
                negated,
            });
        }
        if self.consume_keyword(Keyword::In) {
            self.expect_kind(&TokenKind::LParen)?;
            if self.peek_keyword(Keyword::Select)
                || self.peek_keyword(Keyword::With)
                || self.peek_keyword(Keyword::Values)
            {
                let query = self.parse_subquery_expr()?;
                self.expect_kind(&TokenKind::RParen)?;
                expr = Expr::InSubquery {
                    expr: Box::new(expr),
                    query: Box::new(query),
                    negated,
                };
            } else {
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
            }
        } else if self.consume_keyword(Keyword::Like) {
            let pattern = self.parse_bitwise()?;
            let escape = if self.consume_keyword(Keyword::Escape) {
                Some(Box::new(self.parse_bitwise()?))
            } else {
                None
            };
            expr = Expr::Like {
                expr: Box::new(expr),
                pattern: Box::new(pattern),
                escape,
                negated,
                is_glob: false,
            };
        } else if self.consume_keyword(Keyword::Glob) {
            let pattern = self.parse_bitwise()?;
            expr = Expr::Like {
                expr: Box::new(expr),
                pattern: Box::new(pattern),
                escape: None,
                negated,
                is_glob: true,
            };
        } else if negated {
            return Err(self.error_here("expected BETWEEN, IN, LIKE, or GLOB after NOT"));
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
            let right = self.parse_bitwise()?;
            expr = Expr::Binary {
                left: Box::new(expr),
                op,
                right: Box::new(right),
            };
        }

        Ok(expr)
    }

    fn parse_bitwise(&mut self) -> Result<Expr, SqlError> {
        let mut expr = self.parse_additive()?;
        loop {
            let op = match self.peek().map(|t| &t.kind) {
                Some(TokenKind::ShiftLeft) => BinaryOp::ShiftLeft,
                Some(TokenKind::ShiftRight) => BinaryOp::ShiftRight,
                Some(TokenKind::BitAnd) => BinaryOp::BitAnd,
                Some(TokenKind::BitOr) => BinaryOp::BitOr,
                _ => break,
            };
            self.advance();
            expr = Expr::Binary {
                left: Box::new(expr),
                op,
                right: Box::new(self.parse_additive()?),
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
        let mut expr = self.parse_concat()?;
        loop {
            let op = match self.peek().map(|t| &t.kind) {
                Some(TokenKind::Star) => BinaryOp::Mul,
                Some(TokenKind::Slash) => BinaryOp::Div,
                Some(TokenKind::Rem) => BinaryOp::Rem,
                _ => break,
            };
            self.advance();
            let right = self.parse_concat()?;
            expr = Expr::Binary {
                left: Box::new(expr),
                op,
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_concat(&mut self) -> Result<Expr, SqlError> {
        let mut expr = self.parse_unary()?;
        loop {
            if let Some(TokenKind::Arrow(scalar)) = self.peek().map(|t| &t.kind) {
                let name = if *scalar { "->>" } else { "->" }.to_owned();
                self.advance();
                expr = Expr::Function {
                    name,
                    args: vec![expr, self.parse_unary()?],
                    wildcard: false,
                    distinct: false,
                    filter: None,
                };
                continue;
            }
            if !self.consume_kind(&TokenKind::Concat) {
                break;
            }
            let right = self.parse_unary()?;
            expr = Expr::Binary {
                left: Box::new(expr),
                op: BinaryOp::Concat,
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_unary(&mut self) -> Result<Expr, SqlError> {
        let mut expr = self.parse_prefix()?;
        while self.consume_keyword(Keyword::Collate) {
            let collation = self.expect_identifier()?;
            expr = Expr::Collate {
                expr: Box::new(expr),
                collation,
            };
        }
        Ok(expr)
    }

    fn parse_prefix(&mut self) -> Result<Expr, SqlError> {
        let expr = if self.consume_kind(&TokenKind::BitNot) {
            Expr::Unary {
                op: UnaryOp::BitNot,
                expr: Box::new(self.parse_prefix()?),
            }
        } else if self.consume_kind(&TokenKind::Plus) {
            self.parse_prefix()?
        } else if self.consume_kind(&TokenKind::Minus) {
            if self
                .peek()
                .is_some_and(|t| &self.sql[t.start..t.end] == "9223372036854775808")
            {
                self.advance();
                return Ok(Expr::Literal(Literal::Integer(i64::MIN)));
            }
            let inner = self.parse_prefix()?;
            Expr::Unary {
                op: UnaryOp::Negate,
                expr: Box::new(inner),
            }
        } else {
            self.parse_primary()?
        };
        Ok(expr)
    }

    #[allow(clippy::too_many_lines)]
    fn parse_primary(&mut self) -> Result<Expr, SqlError> {
        let offset = self.current_offset();
        match self.advance().map(|t| t.kind.clone()) {
            Some(TokenKind::Keyword(Keyword::Null)) => Ok(Expr::Literal(Literal::Null)),
            Some(TokenKind::Keyword(Keyword::True)) => Ok(Expr::Literal(Literal::Integer(1))),
            Some(TokenKind::Keyword(Keyword::False)) => Ok(Expr::Literal(Literal::Integer(0))),
            Some(TokenKind::Keyword(Keyword::CurrentDate)) => Ok(Expr::Function {
                name: "CURRENT_DATE".to_owned(),
                args: Vec::new(),
                wildcard: false,
                distinct: false,
                filter: None,
            }),
            Some(TokenKind::Keyword(Keyword::CurrentTime)) => Ok(Expr::Function {
                name: "CURRENT_TIME".to_owned(),
                args: Vec::new(),
                wildcard: false,
                distinct: false,
                filter: None,
            }),
            Some(TokenKind::Keyword(Keyword::CurrentTimestamp)) => Ok(Expr::Function {
                name: "CURRENT_TIMESTAMP".to_owned(),
                args: Vec::new(),
                wildcard: false,
                distinct: false,
                filter: None,
            }),
            Some(TokenKind::Integer(n)) => Ok(Expr::Literal(Literal::Integer(n))),
            Some(TokenKind::Real(f)) => Ok(Expr::Literal(Literal::Real(f))),
            Some(TokenKind::String(s)) => Ok(Expr::Literal(Literal::Text(s))),
            Some(TokenKind::Blob(b)) => Ok(Expr::Literal(Literal::Blob(b))),
            Some(TokenKind::Parameter(param)) => self.register_parameter(param, offset),
            Some(TokenKind::Keyword(kw)) if kw.is_non_reserved_ident() => {
                let ident_tok = &self.tokens[self.pos - 1];
                let first = self.sql[ident_tok.start..ident_tok.end].to_owned();
                if self.consume_kind(&TokenKind::LParen) {
                    self.parse_function_call(first)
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
            Some(TokenKind::Identifier(first)) => {
                if first.eq_ignore_ascii_case("CAST") && self.consume_kind(&TokenKind::LParen) {
                    let inner = self.parse_expr()?;
                    self.expect_keyword(Keyword::As)?;
                    let type_name = self.parse_cast_type_name()?;
                    self.expect_kind(&TokenKind::RParen)?;
                    Ok(Expr::Cast {
                        expr: Box::new(inner),
                        type_name,
                    })
                } else if self.consume_kind(&TokenKind::LParen) {
                    self.parse_function_call(first)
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
            Some(TokenKind::Keyword(Keyword::Case)) => self.parse_case_expr(),
            Some(TokenKind::Keyword(Keyword::Exists)) => {
                self.expect_kind(&TokenKind::LParen)?;
                let query = self.parse_subquery_expr()?;
                self.expect_kind(&TokenKind::RParen)?;
                Ok(Expr::Exists {
                    query: Box::new(query),
                    negated: false,
                })
            }
            Some(TokenKind::LParen) => {
                if self.peek_keyword(Keyword::Select)
                    || self.peek_keyword(Keyword::With)
                    || self.peek_keyword(Keyword::Values)
                {
                    let query = self.parse_subquery_expr()?;
                    self.expect_kind(&TokenKind::RParen)?;
                    Ok(Expr::ScalarSubquery(Box::new(query)))
                } else {
                    let first = self.parse_expr()?;
                    if self.consume_kind(&TokenKind::Comma) {
                        let mut items = vec![first];
                        loop {
                            items.push(self.parse_expr()?);
                            if !self.consume_kind(&TokenKind::Comma) {
                                break;
                            }
                        }
                        self.expect_kind(&TokenKind::RParen)?;
                        Ok(Expr::RowValue(items))
                    } else {
                        self.expect_kind(&TokenKind::RParen)?;
                        Ok(first)
                    }
                }
            }
            _ => Err(SqlError::new(offset, "expected expression")),
        }
    }

    fn parse_case_expr(&mut self) -> Result<Expr, SqlError> {
        let operand = if matches!(
            self.peek().map(|t| &t.kind),
            Some(TokenKind::Keyword(Keyword::When))
        ) {
            None
        } else {
            Some(Box::new(self.parse_expr()?))
        };

        let mut when_clauses = Vec::new();
        while self.consume_keyword(Keyword::When) {
            let cond = self.parse_expr()?;
            self.expect_keyword(Keyword::Then)?;
            let then_expr = self.parse_expr()?;
            when_clauses.push((cond, then_expr));
        }
        if when_clauses.is_empty() {
            return Err(self.error_here("CASE expression requires at least one WHEN clause"));
        }

        let else_clause = if self.consume_keyword(Keyword::Else) {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        self.expect_keyword(Keyword::End)?;

        Ok(Expr::Case {
            operand,
            when_clauses,
            else_clause,
        })
    }

    fn parse_function_call(&mut self, name: String) -> Result<Expr, SqlError> {
        if name.eq_ignore_ascii_case("RAISE") {
            if self.consume_keyword(Keyword::Ignore) {
                self.expect_kind(&TokenKind::RParen)?;
                return Ok(Expr::Raise(RaiseAction::Ignore));
            }
            let ctor: fn(String) -> RaiseAction = if self.consume_keyword(Keyword::Rollback) {
                RaiseAction::Rollback
            } else if self.consume_keyword(Keyword::Abort) {
                RaiseAction::Abort
            } else if self.consume_keyword(Keyword::Fail) {
                RaiseAction::Fail
            } else {
                return Err(self.error_here("expected IGNORE, ROLLBACK, ABORT, or FAIL in RAISE()"));
            };
            self.expect_kind(&TokenKind::Comma)?;
            let Some(TokenKind::String(msg)) = self.advance().map(|t| t.kind.clone()) else {
                return Err(self.error_here("expected string message in RAISE()"));
            };
            self.expect_kind(&TokenKind::RParen)?;
            return Ok(Expr::Raise(ctor(msg)));
        }
        let (args, wildcard, distinct) = if self.consume_kind(&TokenKind::Star) {
            self.expect_kind(&TokenKind::RParen)?;
            (Vec::new(), true, false)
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
            (args, false, distinct)
        };
        let filter = if self.consume_ident_eq("FILTER") {
            self.expect_kind(&TokenKind::LParen)?;
            self.expect_keyword(Keyword::Where)?;
            let pred = self.parse_expr()?;
            self.expect_kind(&TokenKind::RParen)?;
            Some(Box::new(pred))
        } else {
            None
        };
        let has_over = self.peek_ident_eq("OVER")
            && matches!(
                self.tokens.get(self.pos + 1).map(|t| &t.kind),
                Some(TokenKind::LParen | TokenKind::Identifier(_))
            );
        if has_over {
            self.pos += 1;
            let over = if self.consume_kind(&TokenKind::LParen) {
                let spec = self.parse_window_spec()?;
                self.expect_kind(&TokenKind::RParen)?;
                WindowRef::Inline(spec)
            } else {
                WindowRef::Named(self.expect_identifier()?)
            };
            return Ok(Expr::Window(Box::new(WindowCall {
                name,
                args,
                wildcard,
                distinct,
                filter,
                over,
            })));
        }
        Ok(Expr::Function {
            name,
            args,
            wildcard,
            distinct,
            filter,
        })
    }

    fn parse_window_spec(&mut self) -> Result<WindowSpec, SqlError> {
        let is_partition_by = self.peek_ident_eq("PARTITION")
            && matches!(
                self.tokens.get(self.pos + 1).map(|t| &t.kind),
                Some(TokenKind::Keyword(Keyword::By))
            );
        let is_frame_unit = self.peek_ident_eq("ROWS")
            || self.peek_ident_eq("RANGE")
            || self.peek_ident_eq("GROUPS");
        let base_window = if matches!(self.peek().map(|t| &t.kind), Some(TokenKind::Identifier(_)))
            && !is_partition_by
            && !is_frame_unit
        {
            Some(self.expect_identifier()?)
        } else {
            None
        };

        let mut partition_by = Vec::new();
        if self.consume_ident_eq("PARTITION") {
            self.expect_keyword(Keyword::By)?;
            loop {
                partition_by.push(self.parse_expr()?);
                if !self.consume_kind(&TokenKind::Comma) {
                    break;
                }
            }
        }

        let order_by = if self.consume_keyword(Keyword::Order) {
            self.expect_keyword(Keyword::By)?;
            self.parse_order_by_list()?
        } else {
            Vec::new()
        };

        let units = if self.consume_ident_eq("ROWS") {
            Some(WindowFrameUnits::Rows)
        } else if self.consume_ident_eq("RANGE") {
            Some(WindowFrameUnits::Range)
        } else if self.consume_ident_eq("GROUPS") {
            Some(WindowFrameUnits::Groups)
        } else {
            None
        };

        let frame = if let Some(units) = units {
            let (start, end) = if self.consume_keyword(Keyword::Between) {
                let s = self.parse_window_frame_bound()?;
                self.expect_keyword(Keyword::And)?;
                let e = self.parse_window_frame_bound()?;
                (s, e)
            } else {
                let s = self.parse_window_frame_bound()?;
                (s, WindowFrameBound::CurrentRow)
            };
            let exclude = if self.consume_ident_eq("EXCLUDE") {
                if self.consume_keyword(Keyword::No) {
                    self.expect_ident_eq("OTHERS")?;
                    WindowFrameExclude::NoOthers
                } else if self.consume_ident_eq("CURRENT") {
                    self.expect_ident_eq("ROW")?;
                    WindowFrameExclude::CurrentRow
                } else if self.consume_keyword(Keyword::Group) {
                    WindowFrameExclude::Group
                } else if self.consume_ident_eq("TIES") {
                    WindowFrameExclude::Ties
                } else {
                    return Err(self.error_here(
                        "expected NO OTHERS, CURRENT ROW, GROUP, or TIES after EXCLUDE",
                    ));
                }
            } else {
                WindowFrameExclude::NoOthers
            };
            Some(WindowFrame {
                units,
                start,
                end,
                exclude,
            })
        } else {
            None
        };

        Ok(WindowSpec {
            base_window,
            partition_by,
            order_by,
            frame,
        })
    }

    fn parse_window_frame_bound(&mut self) -> Result<WindowFrameBound, SqlError> {
        if self.consume_ident_eq("UNBOUNDED") {
            if self.consume_ident_eq("PRECEDING") {
                Ok(WindowFrameBound::UnboundedPreceding)
            } else if self.consume_ident_eq("FOLLOWING") {
                Ok(WindowFrameBound::UnboundedFollowing)
            } else {
                Err(self.error_here("expected PRECEDING or FOLLOWING after UNBOUNDED"))
            }
        } else if self.consume_ident_eq("CURRENT") {
            self.expect_ident_eq("ROW")?;
            Ok(WindowFrameBound::CurrentRow)
        } else {
            let offset = self.parse_expr()?;
            if self.consume_ident_eq("PRECEDING") {
                Ok(WindowFrameBound::Preceding(Box::new(offset)))
            } else if self.consume_ident_eq("FOLLOWING") {
                Ok(WindowFrameBound::Following(Box::new(offset)))
            } else {
                Err(self.error_here("expected PRECEDING or FOLLOWING after frame offset"))
            }
        }
    }

    fn parse_cast_type_name(&mut self) -> Result<String, SqlError> {
        let mut parts = Vec::new();
        while let Some(tok) = self.peek() {
            match &tok.kind {
                TokenKind::Identifier(part) => {
                    parts.push(part.clone());
                    self.advance();
                }
                TokenKind::Keyword(kw) if kw.is_non_reserved_ident() => {
                    parts.push(self.sql[tok.start..tok.end].to_owned());
                    self.advance();
                }
                TokenKind::LParen => {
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
                            _ => return Err(self.error_here("unexpected token in CAST type")),
                        }
                        self.advance();
                    }
                    if let Some(last) = parts.last_mut() {
                        last.push_str(&params);
                    }
                    break;
                }
                TokenKind::RParen => break,
                _ => return Err(self.error_here("expected type name in CAST")),
            }
        }
        if parts.is_empty() {
            return Err(self.error_here("expected type name in CAST"));
        }
        Ok(parts.join(" "))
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

// Reject dangerous nesting *before* recursive descent. Count tokens, never
// punctuation inside a comment, quoted identifier or string literal.
fn check_stack_budget(tokens: &[Token]) -> Result<(), SqlError> {
    let max = crate::runtime::limits().max_expr_depth;
    let mut depth = 0_usize;
    let mut chain = 0_usize;
    let mut unary = 0_usize;
    for token in tokens {
        match token.kind {
            TokenKind::LParen | TokenKind::Keyword(Keyword::Case) => {
                depth += 1;
                unary = 0;
            }
            TokenKind::RParen | TokenKind::Keyword(Keyword::End) => {
                depth = depth.saturating_sub(1);
                unary = 0;
            }
            TokenKind::Comma | TokenKind::Semicolon => {
                chain = 0;
                unary = 0;
            }
            TokenKind::Plus
            | TokenKind::Minus
            | TokenKind::Keyword(Keyword::Not)
            | TokenKind::BitNot => {
                unary += 1;
                chain += 1;
            }
            TokenKind::Keyword(Keyword::And | Keyword::Or)
            | TokenKind::Eq
            | TokenKind::Neq
            | TokenKind::Lt
            | TokenKind::Gt
            | TokenKind::Lte
            | TokenKind::Gte
            | TokenKind::Star
            | TokenKind::Slash
            | TokenKind::Rem
            | TokenKind::ShiftLeft
            | TokenKind::ShiftRight
            | TokenKind::Concat
            | TokenKind::BitAnd
            | TokenKind::BitOr => {
                chain += 1;
                unary = 0;
            }
            _ => unary = 0,
        }
        if depth > max.min(32) || unary > max.min(64) || chain > max.min(256) {
            return Err(SqlError::new(
                token.start,
                "expression depth limit exceeded",
            ));
        }
    }
    Ok(())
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
            Statement::Select(q) if matches!(&q.body, QueryBody::Select(sel) if sel.filter.is_some())
        ));
    }
}
