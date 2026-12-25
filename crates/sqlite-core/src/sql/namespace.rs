//! Connection statements and qualified object names. Retain token spans so
//! schema prefixes can be removed from the DDL stored in each individual file.
use super::{Token, TokenKind, tokenize};
use crate::execution::EngineError;
type Result<T> = std::result::Result<T, EngineError>;
pub(crate) fn error(msg: impl Into<String>) -> EngineError {
    EngineError::Execution(msg.into())
}
pub(crate) fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
#[derive(Debug, Clone)]
pub(crate) struct Site {
    pub start: usize,
    pub end: usize,
    pub schema: Option<String>,
    pub name: String,
    pub alias: bool,
}
#[derive(Debug)]
pub(crate) enum Command {
    Attach(String, String),
    Detach(String),
    Local,
}
pub(crate) struct Input<'a> {
    pub sql: &'a str,
    pub tokens: Vec<Token>,
    pub words: Vec<String>,
}
impl<'a> Input<'a> {
    pub fn new(sql: &'a str) -> Result<Self> {
        let tokens = tokenize(sql)?;
        let words = tokens
            .iter()
            .map(|t| sql[t.start..t.end].to_ascii_lowercase())
            .collect();
        Ok(Self { sql, tokens, words })
    }
    pub fn w(&self, i: usize) -> &str {
        self.words.get(i).map_or("", String::as_str)
    }
    pub fn name(&self, i: usize) -> Result<String> {
        let t = self
            .tokens
            .get(i)
            .ok_or_else(|| error("expected object name"))?;
        match &t.kind {
            TokenKind::Identifier(n) | TokenKind::String(n) => Ok(n.clone()),
            TokenKind::Keyword(_) => Ok(self.sql[t.start..t.end].into()),
            _ => Err(error("expected object name")),
        }
    }
    pub fn command(&self) -> Result<Command> {
        let first = 1 + usize::from(self.w(1) == "database");
        match self.w(0) {
            "attach" => {
                let at = self.tokens.len().saturating_sub(2);
                if at <= first || self.w(at) != "as" {
                    return Err(error("expected ATTACH expression AS schema"));
                }
                Ok(Command::Attach(
                    self.sql[self.tokens[first].start..self.tokens[at].start]
                        .trim()
                        .into(),
                    self.name(at + 1)?,
                ))
            }
            "detach" if first + 1 == self.tokens.len() => Ok(Command::Detach(self.name(first)?)),
            _ => Ok(Command::Local),
        }
    }
    pub fn temp(&self) -> bool {
        self.w(0) == "create" && matches!(self.w(1), "temp" | "temporary")
    }
    pub fn site(&self, mut i: usize, _source: bool) -> Result<Site> {
        if self.w(i) == "if" {
            i += if self.w(i + 1) == "not" { 3 } else { 2 };
        }
        let start = i;
        let schema = if self.w(i + 1) == "." {
            i += 2;
            Some(self.name(start)?)
        } else {
            None
        };
        let name = self.name(i)?;
        let alias = self.w(i + 1) == "as"
            || matches!(
                self.tokens.get(i + 1).map(|t| &t.kind),
                Some(TokenKind::Identifier(_))
            ) && !matches!(
                self.w(i + 1),
                "join"
                    | "left"
                    | "inner"
                    | "cross"
                    | "right"
                    | "full"
                    | "natural"
                    | "on"
                    | "using"
                    | "where"
                    | "order"
                    | "group"
                    | "limit"
            );
        Ok(Site {
            start,
            end: i,
            schema,
            name,
            alias,
        })
    }
    pub fn kind(&self) -> &str {
        self.w(1 + usize::from(self.temp() || self.w(1) == "unique"))
    }
    pub fn verb(&self) -> usize {
        if self.w(0) == "explain" {
            return if self.w(1) == "query" { 3 } else { 1 };
        }
        if self.w(0) != "with" {
            return 0;
        }
        let mut depth = 0;
        for (i, w) in self.words.iter().enumerate() {
            match w.as_str() {
                "(" => depth += 1,
                ")" => depth -= 1,
                "select" | "delete" | "insert" | "replace" | "update" if depth == 0 => return i,
                _ => {}
            }
        }
        0
    }
    pub fn target(&self) -> Result<Option<Site>> {
        let verb = self.verb();
        let at = match self.w(verb) {
            "create" => 2 + usize::from(self.temp() || self.w(1) == "unique"),
            "drop" | "alter" | "delete" => verb + 2,
            "update" => {
                if self.w(verb + 1) == "or" {
                    verb + 3
                } else {
                    verb + 1
                }
            }
            "insert" | "replace" => {
                self.words
                    .iter()
                    .position(|w| w == "into")
                    .ok_or_else(|| error("expected INTO"))?
                    + 1
            }
            "pragma" => 1,
            "analyze" | "reindex" if self.tokens.len() > 1 => 1,
            _ => return Ok(None),
        };
        self.site(at, false).map(Some)
    }
    pub fn sources(&self) -> Result<Vec<Site>> {
        let mut out = vec![];
        let mut depth = 0usize;
        let mut from = vec![false];
        for i in 0..self.tokens.len() {
            let word = self.w(i);
            match word {
                "(" => {
                    depth += 1;
                    from.push(false);
                }
                ")" if depth > 0 => {
                    depth -= 1;
                    from.pop();
                }
                "where" | "order" | "group" | "limit" | "returning" | "union" | "having"
                | "set" => from[depth] = false,
                "from" if i == 0 || !matches!(self.w(i - 1), "delete" | "distinct") => {
                    from[depth] = true;
                }
                "join" => {}
                "," if from[depth] => {}
                _ => continue,
            }
            if !matches!(word, "from" | "join" | ",")
                || matches!(self.w(i + 1), "(" | "")
                || self.w(i + 2) == "("
            {
                continue;
            }
            out.push(self.site(i + 1, true)?);
        }
        Ok(out)
    }
    pub fn render(&self, edits: &mut Vec<(usize, usize, String)>) -> String {
        edits.sort_by_key(|e| e.0);
        let mut result = String::new();
        let mut pos = 0;
        for (start, end, s) in edits {
            let left = self.tokens[*start].start;
            if left < pos {
                continue;
            }
            result.push_str(&self.sql[pos..left]);
            result.push_str(s);
            pos = self.tokens[*end].end;
            if *start == 1 && *end == 1 && self.temp() {
                pos = self.sql.len() - self.sql[pos..].trim_start().len();
            }
        }
        result.push_str(&self.sql[pos..]);
        result
    }
    pub fn normalized(&self) -> Result<String> {
        let mut edits = vec![];
        if self.temp() {
            edits.push((1, 1, String::new()));
        }
        for site in self.target()?.into_iter().chain(self.sources()?) {
            if site.schema.is_some() {
                edits.push((site.start, site.end, ident(&site.name)));
            }
        }
        self.strip_columns(&mut edits);
        Ok(self.render(&mut edits))
    }
    pub fn strip_columns(&self, edits: &mut Vec<(usize, usize, String)>) {
        for i in 0..self.tokens.len() {
            if self.w(i + 1) == "." && self.w(i + 3) == "." {
                edits.push((i, i + 1, String::new()));
            }
        }
    }
}

/// Split at statement boundaries, keeping CASE and trigger bodies intact.
pub(crate) fn batch(sql: &str) -> Result<Vec<&str>> {
    let tokens = tokenize(sql)?;
    let mut start = 0;
    let mut result = vec![];
    let mut trigger = false;
    let mut level = 0;
    for (i, t) in tokens.iter().enumerate() {
        let word = &sql[t.start..t.end];
        if word.eq_ignore_ascii_case("trigger")
            && sql[start..t.start]
                .trim()
                .to_ascii_lowercase()
                .contains("create")
        {
            trigger = true;
        }
        if trigger {
            if word.eq_ignore_ascii_case("begin") || word.eq_ignore_ascii_case("case") {
                level += 1;
            }
            if word.eq_ignore_ascii_case("end") && level > 0 {
                level -= 1;
            }
        }
        if level == 0 && matches!(t.kind, TokenKind::Semicolon) {
            if i > 0 && !matches!(tokens[i - 1].kind, TokenKind::Semicolon) {
                result.push(sql[start..t.start].trim());
            }
            start = t.end;
            trigger = false;
        }
    }
    if tokens.last().is_some_and(|t| t.start >= start) {
        result.push(sql[start..].trim());
    }
    Ok(result)
}
