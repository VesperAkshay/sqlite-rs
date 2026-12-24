//! SQL lexical scanner.

use crate::sql::SqlError;

/// SQL reserved keywords recognized by the lexer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keyword {
    /// `ABORT`
    Abort,
    /// `ACTION`
    Action,
    /// `ADD`
    Add,
    /// `ALL`
    All,
    /// `ALTER`
    Alter,
    /// `ANALYZE`
    Analyze,
    /// `AND`
    And,
    /// `AS`
    As,
    /// `ASC`
    Asc,
    /// `BEGIN`
    Begin,
    /// `BETWEEN`
    Between,
    /// `BY`
    By,
    /// `CASCADE`
    Cascade,
    /// `CASE`
    Case,
    /// `CHECK`
    Check,
    /// `COLLATE`
    Collate,
    /// `COLUMN`
    Column,
    /// `COMMIT`
    Commit,
    /// `CONSTRAINT`
    Constraint,
    /// `CREATE`
    Create,
    /// `CURRENT_DATE`
    CurrentDate,
    /// `CURRENT_TIME`
    CurrentTime,
    /// `CURRENT_TIMESTAMP`
    CurrentTimestamp,
    /// `DEFAULT`
    Default,
    /// `DEFERRABLE`
    Deferrable,
    /// `DEFERRED`
    Deferred,
    /// `DELETE`
    Delete,
    /// `DESC`
    Desc,
    /// `DISTINCT`
    Distinct,
    /// `DROP`
    Drop,
    /// `ELSE`
    Else,
    /// `END`
    End,
    /// `ESCAPE`
    Escape,
    /// `EXCEPT`
    Except,
    /// `EXISTS`
    Exists,
    /// `EXPLAIN`
    Explain,
    /// `FAIL`
    Fail,
    /// `FALSE`
    False,
    /// `FOREIGN`
    Foreign,
    /// `FROM`
    From,
    /// `GLOB`
    Glob,
    /// `GROUP`
    Group,
    /// `HAVING`
    Having,
    /// `IF`
    If,
    /// `IGNORE`
    Ignore,
    /// `IMMEDIATE`
    Immediate,
    Exclusive,
    /// `IN`
    In,
    /// `INDEX`
    Index,
    /// `INITIALLY`
    Initially,
    /// `INNER`
    Inner,
    /// `INSERT`
    Insert,
    /// `INTERSECT`
    Intersect,
    /// `INTO`
    Into,
    /// `IS`
    Is,
    /// `JOIN`
    Join,
    /// `KEY`
    Key,
    /// `LEFT`
    Left,
    Right,
    Full,
    Natural,
    Cross,
    Using,
    /// `LIKE`
    Like,
    /// `LIMIT`
    Limit,
    /// `MATCH`
    Match,
    /// `NO`
    No,
    /// `NOT`
    Not,
    /// `NULL`
    Null,
    /// `OFFSET`
    Offset,
    /// `ON`
    On,
    /// `OR`
    Or,
    /// `ORDER`
    Order,
    /// `OUTER`
    Outer,
    /// `PLAN`
    Plan,
    /// `PRAGMA`
    Pragma,
    /// `PRIMARY`
    Primary,
    /// `QUERY`
    Query,
    /// `REFERENCES`
    References,
    /// `RELEASE`
    Release,
    /// `RENAME`
    Rename,
    /// `REPLACE`
    Replace,
    /// `RESTRICT`
    Restrict,
    /// `RETURNING`
    Returning,
    /// `ROLLBACK`
    Rollback,
    /// `SAVEPOINT`
    Savepoint,
    /// `SELECT`
    Select,
    /// `SET`
    Set,
    /// `TABLE`
    Table,
    /// `THEN`
    Then,
    /// `TO`
    To,
    /// `TRANSACTION`
    Transaction,
    /// `TRUE`
    True,
    /// `UNION`
    Union,
    /// `UNIQUE`
    Unique,
    /// `UPDATE`
    Update,
    /// `VACUUM`
    Vacuum,
    /// `VALUES`
    Values,
    /// `VIEW`
    View,
    /// `WHEN`
    When,
    /// `WHERE`
    Where,
    /// `WITH`
    With,
}

impl Keyword {
    /// Returns `true` when this keyword may also be used as an unquoted identifier in
    /// identifier/column slots without ambiguity.
    #[must_use]
    pub const fn is_non_reserved_ident(self) -> bool {
        matches!(
            self,
            Self::Abort
                | Self::Action
                | Self::Add
                | Self::Alter
                | Self::Analyze
                | Self::Cascade
                | Self::Column
                | Self::Default
                | Self::Deferred
                | Self::Fail
                | Self::Glob
                | Self::If
                | Self::Ignore
                | Self::Immediate
                | Self::Exclusive
                | Self::Initially
                | Self::Key
                | Self::Right
                | Self::Full
                | Self::Natural
                | Self::Cross
                | Self::Using
                | Self::Like
                | Self::Match
                | Self::No
                | Self::Plan
                | Self::Pragma
                | Self::Query
                | Self::Release
                | Self::Rename
                | Self::Replace
                | Self::Restrict
                | Self::Savepoint
                | Self::To
                | Self::Vacuum
                | Self::View
        )
    }
}

/// Parameter placeholder token produced by [`tokenize`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParameterToken {
    /// Anonymous positional `?` placeholder.
    Anonymous,
    /// Explicit 1-based positional `?NNN` placeholder.
    Positional(usize),
    /// Named placeholder preserving its prefix (`:name`, `@name`, or `$name`).
    Named(String),
}

/// Token classification produced by [`tokenize`].
#[derive(Debug, Clone, PartialEq)]
pub enum TokenKind {
    /// SQL keyword.
    Keyword(Keyword),
    /// Unquoted or quoted identifier.
    Identifier(String),
    /// Bound SQL parameter placeholder (`?`, `?NNN`, `:name`, `@name`, `$name`).
    Parameter(ParameterToken),
    /// Integer literal.
    Integer(i64),
    /// Floating-point literal.
    Real(f64),
    /// Single-quoted string literal.
    String(String),
    /// Hex blob literal (`X'...'` or `x'...'`).
    Blob(Vec<u8>),
    /// `(`
    LParen,
    /// `)`
    RParen,
    /// `,`
    Comma,
    /// `;`
    Semicolon,
    /// `.`
    Dot,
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
    /// `+`
    Plus,
    /// `-`
    Minus,
    /// JSON extraction, true for SQL scalar output.
    Arrow(bool),
    /// `*`
    Star,
    /// `/`
    Slash,
    /// SQL remainder.
    Rem,
    /// SQL bitwise AND.
    BitAnd,
    /// SQL bitwise OR.
    BitOr,
    /// SQL bitwise complement.
    BitNot,
    /// SQL left shift.
    ShiftLeft,
    /// SQL right shift.
    ShiftRight,

    /// `||`
    Concat,
}

/// A lexical token with its byte span in the source SQL string.
#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    /// Token variant.
    pub kind: TokenKind,
    /// Start byte offset in the input string.
    pub start: usize,
    /// End byte offset (exclusive) in the input string.
    pub end: usize,
}

/// Tokenizes a SQL string into a sequence of [`Token`]s.
///
/// # Errors
///
/// Returns [`SqlError`] on unterminated strings/quoted identifiers, malformed
/// numeric literals, or unexpected characters.
pub fn tokenize(input: &str) -> Result<Vec<Token>, SqlError> {
    let bytes = input.as_bytes();
    let mut tokens = Vec::new();
    let mut pos = 0_usize;

    while pos < bytes.len() {
        let b = bytes[pos];
        if b.is_ascii_whitespace() {
            pos += 1;
            continue;
        }

        // SQLite treats a bare trailing /* as two operators.
        if bytes[pos..].starts_with(b"/*") && pos + 2 < bytes.len() {
            pos = input[pos + 2..]
                .find("*/")
                .map_or(bytes.len(), |end| pos + end + 4);
            continue;
        }
        // Skip `--` single-line SQL comments.
        if b == b'-' && bytes.get(pos + 1) == Some(&b'-') {
            pos += 2;
            while pos < bytes.len() && bytes[pos] != b'\n' {
                pos += 1;
            }
            continue;
        }

        let start = pos;
        let kind = if let Some((kind, next_pos)) = scan_punctuation(bytes, pos) {
            pos = next_pos;
            kind
        } else {
            match b {
                b'\'' => {
                    let (s, next_pos) = scan_quoted(input, pos, b'\'')?;
                    pos = next_pos;
                    TokenKind::String(s)
                }
                b'"' | b'`' => {
                    let (ident, next_pos) = scan_quoted(input, pos, b)?;
                    pos = next_pos;
                    TokenKind::Identifier(ident)
                }
                b'[' => {
                    let start = pos + 1;
                    let end = input[start..]
                        .find(']')
                        .ok_or_else(|| SqlError::new(pos, "unterminated bracket identifier"))?
                        + start;
                    pos = end + 1;
                    TokenKind::Identifier(input[start..end].to_owned())
                }
                b'?' | b':' | b'@' | b'$' => {
                    let (param, next_pos) = scan_parameter(input, pos)?;
                    pos = next_pos;
                    TokenKind::Parameter(param)
                }
                c if c.is_ascii_digit() => {
                    let (num_kind, next_pos) = scan_number(input, pos)?;
                    pos = next_pos;
                    num_kind
                }
                b'x' | b'X' if bytes.get(pos + 1) == Some(&b'\'') => {
                    let (blob, next_pos) = scan_blob_literal(input, pos)?;
                    pos = next_pos;
                    TokenKind::Blob(blob)
                }
                c if is_ident_start(c) => {
                    pos += 1;
                    while pos < bytes.len() && is_ident_continue(bytes[pos]) {
                        pos += 1;
                    }
                    let word = &input[start..pos];
                    match keyword_from_str(word) {
                        Some(kw) => TokenKind::Keyword(kw),
                        None => TokenKind::Identifier(word.to_owned()),
                    }
                }
                other => {
                    return Err(SqlError::new(
                        start,
                        format!("unexpected character '{}'", char::from(other)),
                    ));
                }
            }
        };

        tokens.push(Token {
            kind,
            start,
            end: pos,
        });
    }

    Ok(tokens)
}

fn scan_punctuation(bytes: &[u8], pos: usize) -> Option<(TokenKind, usize)> {
    let single = match bytes[pos] {
        b'(' => TokenKind::LParen,
        b')' => TokenKind::RParen,
        b',' => TokenKind::Comma,
        b';' => TokenKind::Semicolon,
        b'.' => TokenKind::Dot,
        b'+' => TokenKind::Plus,
        b'-' if bytes.get(pos + 1) == Some(&b'>') => {
            let scalar = bytes.get(pos + 2) == Some(&b'>');
            return Some((TokenKind::Arrow(scalar), pos + 2 + usize::from(scalar)));
        }
        b'-' => TokenKind::Minus,
        b'*' => TokenKind::Star,
        b'/' => TokenKind::Slash,
        b'%' => TokenKind::Rem,
        b'&' => TokenKind::BitAnd,
        b'~' => TokenKind::BitNot,
        b'<' if bytes.get(pos + 1) == Some(&b'<') => return Some((TokenKind::ShiftLeft, pos + 2)),
        b'>' if bytes.get(pos + 1) == Some(&b'>') => return Some((TokenKind::ShiftRight, pos + 2)),
        b'=' => TokenKind::Eq,
        b'!' if bytes.get(pos + 1) == Some(&b'=') => return Some((TokenKind::Neq, pos + 2)),
        b'<' => match bytes.get(pos + 1) {
            Some(b'=') => return Some((TokenKind::Lte, pos + 2)),
            Some(b'>') => return Some((TokenKind::Neq, pos + 2)),
            _ => TokenKind::Lt,
        },
        b'>' if bytes.get(pos + 1) == Some(&b'=') => return Some((TokenKind::Gte, pos + 2)),
        b'>' => TokenKind::Gt,
        b'|' if bytes.get(pos + 1) == Some(&b'|') => return Some((TokenKind::Concat, pos + 2)),
        b'|' => TokenKind::BitOr,
        _ => return None,
    };
    Some((single, pos + 1))
}

fn scan_quoted(input: &str, start: usize, quote: u8) -> Result<(String, usize), SqlError> {
    let bytes = input.as_bytes();
    let mut pos = start + 1;
    let mut out = String::new();

    while pos < bytes.len() {
        let ch = input[pos..]
            .chars()
            .next()
            .ok_or_else(|| SqlError::new(start, "unterminated literal"))?;
        let ch_len = ch.len_utf8();

        if ch as u32 == u32::from(quote) {
            if bytes.get(pos + 1) == Some(&quote) {
                out.push(ch);
                pos += 2;
                continue;
            }
            return Ok((out, pos + 1));
        }

        out.push(ch);
        pos += ch_len;
    }

    Err(SqlError::new(start, "unterminated string or identifier"))
}

fn scan_parameter(input: &str, start: usize) -> Result<(ParameterToken, usize), SqlError> {
    const MAX_VARIABLE_NUMBER: usize = 32_766;
    let bytes = input.as_bytes();
    let prefix = bytes[start];
    let mut pos = start + 1;

    if prefix == b'?' {
        if bytes.get(pos).is_some_and(u8::is_ascii_digit) {
            while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                pos += 1;
            }
            if bytes.get(pos).is_some_and(|&c| is_ident_start(c)) {
                return Err(SqlError::new(start, "invalid parameter placeholder"));
            }
            let num_str = &input[start + 1..pos];
            let index = num_str.parse::<usize>().map_err(|_| {
                SqlError::new(
                    start,
                    format!("parameter index must be between 1 and {MAX_VARIABLE_NUMBER}"),
                )
            })?;
            if index == 0 || index > MAX_VARIABLE_NUMBER {
                return Err(SqlError::new(
                    start,
                    format!("parameter index {index} out of range (1..={MAX_VARIABLE_NUMBER})"),
                ));
            }
            return Ok((ParameterToken::Positional(index), pos));
        }
        if bytes.get(pos).is_some_and(|&c| is_ident_start(c)) {
            return Err(SqlError::new(
                start,
                "invalid '?' parameter syntax; use '?NNN', ':name', '@name', or '$name'",
            ));
        }
        return Ok((ParameterToken::Anonymous, pos));
    }

    if !bytes.get(pos).is_some_and(|&c| is_ident_start(c)) {
        return Err(SqlError::new(
            start,
            format!("expected identifier after '{}'", char::from(prefix)),
        ));
    }
    pos += 1;
    while pos < bytes.len() && is_ident_continue(bytes[pos]) {
        pos += 1;
    }
    Ok((ParameterToken::Named(input[start..pos].to_owned()), pos))
}

fn scan_number(input: &str, start: usize) -> Result<(TokenKind, usize), SqlError> {
    let bytes = input.as_bytes();
    let mut pos = start;
    let mut is_real = false;

    while pos < bytes.len() && bytes[pos].is_ascii_digit() {
        pos += 1;
    }

    if bytes.get(pos) == Some(&b'.') && bytes.get(pos + 1).is_some_and(u8::is_ascii_digit) {
        is_real = true;
        pos += 1;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
    }

    if matches!(bytes.get(pos), Some(b'e' | b'E')) {
        let mut exp_pos = pos + 1;
        if matches!(bytes.get(exp_pos), Some(b'+' | b'-')) {
            exp_pos += 1;
        }
        if bytes.get(exp_pos).is_some_and(u8::is_ascii_digit) {
            is_real = true;
            pos = exp_pos;
            while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                pos += 1;
            }
        }
    }

    let slice = &input[start..pos];
    if !is_real && let Ok(value) = slice.parse::<i64>() {
        return Ok((TokenKind::Integer(value), pos));
    }
    // SQLite promotes out-of-range decimal integer literals to REAL.
    let value = slice
        .parse::<f64>()
        .map_err(|_| SqlError::new(start, format!("invalid float literal '{slice}'")))?;
    Ok((TokenKind::Real(value), pos))
}

const fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

const fn is_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn scan_blob_literal(input: &str, start: usize) -> Result<(Vec<u8>, usize), SqlError> {
    let bytes = input.as_bytes();
    let mut pos = start + 2; // Skip leading `X'` or `x'`.
    let hex_start = pos;
    while pos < bytes.len() && bytes[pos] != b'\'' {
        pos += 1;
    }
    if pos >= bytes.len() {
        return Err(SqlError::new(start, "unterminated blob literal"));
    }
    let hex_slice = &input[hex_start..pos];
    if !hex_slice.len().is_multiple_of(2) {
        return Err(SqlError::new(
            start,
            "unrecognized token: blob literal must contain an even number of hex digits",
        ));
    }
    let mut out = Vec::with_capacity(hex_slice.len() / 2);
    for &[hi_b, lo_b] in hex_slice.as_bytes().as_chunks::<2>().0 {
        let hi = hex_nibble(hi_b)
            .ok_or_else(|| SqlError::new(start, "invalid hex digit in blob literal"))?;
        let lo = hex_nibble(lo_b)
            .ok_or_else(|| SqlError::new(start, "invalid hex digit in blob literal"))?;
        out.push((hi << 4) | lo);
    }
    Ok((out, pos + 1))
}

const fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[allow(clippy::too_many_lines)] // One entry per SQL keyword.
fn keyword_from_str(word: &str) -> Option<Keyword> {
    match word.to_ascii_uppercase().as_str() {
        "ABORT" => Some(Keyword::Abort),
        "ACTION" => Some(Keyword::Action),
        "ADD" => Some(Keyword::Add),
        "ALL" => Some(Keyword::All),
        "ALTER" => Some(Keyword::Alter),
        "ANALYZE" => Some(Keyword::Analyze),
        "AND" => Some(Keyword::And),
        "AS" => Some(Keyword::As),
        "ASC" => Some(Keyword::Asc),
        "BEGIN" => Some(Keyword::Begin),
        "BETWEEN" => Some(Keyword::Between),
        "BY" => Some(Keyword::By),
        "CASCADE" => Some(Keyword::Cascade),
        "CASE" => Some(Keyword::Case),
        "CHECK" => Some(Keyword::Check),
        "COLLATE" => Some(Keyword::Collate),
        "COLUMN" => Some(Keyword::Column),
        "COMMIT" => Some(Keyword::Commit),
        "CONSTRAINT" => Some(Keyword::Constraint),
        "CREATE" => Some(Keyword::Create),
        "CURRENT_DATE" => Some(Keyword::CurrentDate),
        "CURRENT_TIME" => Some(Keyword::CurrentTime),
        "CURRENT_TIMESTAMP" => Some(Keyword::CurrentTimestamp),
        "DEFAULT" => Some(Keyword::Default),
        "DEFERRABLE" => Some(Keyword::Deferrable),
        "DEFERRED" => Some(Keyword::Deferred),
        "DELETE" => Some(Keyword::Delete),
        "DESC" => Some(Keyword::Desc),
        "DISTINCT" => Some(Keyword::Distinct),
        "DROP" => Some(Keyword::Drop),
        "ELSE" => Some(Keyword::Else),
        "END" => Some(Keyword::End),
        "ESCAPE" => Some(Keyword::Escape),
        "EXCEPT" => Some(Keyword::Except),
        "EXISTS" => Some(Keyword::Exists),
        "EXPLAIN" => Some(Keyword::Explain),
        "FAIL" => Some(Keyword::Fail),
        "FALSE" => Some(Keyword::False),
        "FOREIGN" => Some(Keyword::Foreign),
        "FROM" => Some(Keyword::From),
        "GLOB" => Some(Keyword::Glob),
        "GROUP" => Some(Keyword::Group),
        "HAVING" => Some(Keyword::Having),
        "IF" => Some(Keyword::If),
        "IGNORE" => Some(Keyword::Ignore),
        "EXCLUSIVE" => Some(Keyword::Exclusive),
        "IMMEDIATE" => Some(Keyword::Immediate),
        "IN" => Some(Keyword::In),
        "INDEX" => Some(Keyword::Index),
        "INITIALLY" => Some(Keyword::Initially),
        "INNER" => Some(Keyword::Inner),
        "INSERT" => Some(Keyword::Insert),
        "INTERSECT" => Some(Keyword::Intersect),
        "INTO" => Some(Keyword::Into),
        "IS" => Some(Keyword::Is),
        "JOIN" => Some(Keyword::Join),
        "KEY" => Some(Keyword::Key),
        "RIGHT" => Some(Keyword::Right),
        "FULL" => Some(Keyword::Full),
        "NATURAL" => Some(Keyword::Natural),
        "CROSS" => Some(Keyword::Cross),
        "USING" => Some(Keyword::Using),
        "LEFT" => Some(Keyword::Left),
        "LIKE" => Some(Keyword::Like),
        "LIMIT" => Some(Keyword::Limit),
        "MATCH" => Some(Keyword::Match),
        "NO" => Some(Keyword::No),
        "NOT" => Some(Keyword::Not),
        "NULL" => Some(Keyword::Null),
        "OFFSET" => Some(Keyword::Offset),
        "ON" => Some(Keyword::On),
        "OR" => Some(Keyword::Or),
        "ORDER" => Some(Keyword::Order),
        "OUTER" => Some(Keyword::Outer),
        "PLAN" => Some(Keyword::Plan),
        "PRAGMA" => Some(Keyword::Pragma),
        "PRIMARY" => Some(Keyword::Primary),
        "QUERY" => Some(Keyword::Query),
        "REFERENCES" => Some(Keyword::References),
        "RELEASE" => Some(Keyword::Release),
        "RENAME" => Some(Keyword::Rename),
        "REPLACE" => Some(Keyword::Replace),
        "RESTRICT" => Some(Keyword::Restrict),
        "RETURNING" => Some(Keyword::Returning),
        "ROLLBACK" => Some(Keyword::Rollback),
        "SAVEPOINT" => Some(Keyword::Savepoint),
        "SELECT" => Some(Keyword::Select),
        "SET" => Some(Keyword::Set),
        "TABLE" => Some(Keyword::Table),
        "THEN" => Some(Keyword::Then),
        "TO" => Some(Keyword::To),
        "TRANSACTION" => Some(Keyword::Transaction),
        "TRUE" => Some(Keyword::True),
        "UNION" => Some(Keyword::Union),
        "UNIQUE" => Some(Keyword::Unique),
        "UPDATE" => Some(Keyword::Update),
        "VACUUM" => Some(Keyword::Vacuum),
        "VALUES" => Some(Keyword::Values),
        "VIEW" => Some(Keyword::View),
        "WHEN" => Some(Keyword::When),
        "WHERE" => Some(Keyword::Where),
        "WITH" => Some(Keyword::With),
        _ => None,
    }
}
