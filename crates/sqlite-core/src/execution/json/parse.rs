//! The encoded size is needed for SQLite's `json_tree` identifiers.
use super::{Doc, JSON_MAX_DEPTH, Label, Node, Value, quoted};
use std::fmt::Write;
type Parsed<T> = Result<T, usize>;

pub(super) fn header(n: usize) -> usize {
    match n {
        0..=11 => 1,
        12..=255 => 2,
        256..=65535 => 3,
        _ => 5,
    }
}
struct Parser<'a> {
    s: &'a str,
    i: usize,
    strict: bool,
}
pub(super) fn parse(doc: &mut Doc, s: &str) -> Parsed<bool> {
    let mut p = Parser {
        s,
        i: 0,
        strict: true,
    };
    p.document(doc)
        .map_err(|pos| s[..pos.min(s.len())].chars().count() + 1)?;
    Ok(p.strict)
}
impl Parser<'_> {
    fn peek(&self) -> Option<char> {
        self.s.get(self.i..)?.chars().next()
    }
    fn next(&mut self) -> Parsed<char> {
        let ch = self.peek().ok_or(self.i)?;
        self.i += ch.len_utf8();
        Ok(ch)
    }
    fn eat(&mut self, ch: char) -> bool {
        if self.peek() == Some(ch) {
            self.i += ch.len_utf8();
            true
        } else {
            false
        }
    }
    fn space(&mut self) -> Parsed<()> {
        loop {
            let tail = &self.s[self.i..];
            if tail.starts_with("//") {
                self.strict = false;
                self.i += tail
                    .find(['\n', '\r', '\u{2028}', '\u{2029}'])
                    .unwrap_or(tail.len());
            } else if let Some(rest) = tail.strip_prefix("/*") {
                self.strict = false;
                self.i += 4 + rest.find("*/").ok_or(self.i)?;
            } else if let Some(ch) = self.peek()
                && (ch.is_whitespace() || ch == '\u{feff}')
            {
                self.strict &= matches!(ch, ' ' | '\r' | '\n' | '\t');
                self.i += ch.len_utf8();
            } else {
                return Ok(());
            }
        }
    }
    fn document(&mut self, doc: &mut Doc) -> Parsed<()> {
        let mut stack: Vec<usize> = vec![];
        self.space()?;
        loop {
            let mut label = Label::default();
            if let Some(&id) = stack.last() {
                let parent = &doc.nodes[id];
                let close = if parent.object() { '}' } else { ']' };
                if !parent.children.is_empty() && self.eat(',') {
                    self.space()?;
                    if self.peek() == Some(close) {
                        self.strict = false;
                    }
                } else if !parent.children.is_empty() && self.peek() != Some(close) {
                    return Err(self.i);
                }
                if self.eat(close) {
                    let size = parent
                        .children
                        .iter()
                        .map(|&c| {
                            let n = &doc.nodes[c];
                            n.size
                                + header(n.size)
                                + if parent.object() {
                                    n.label.bytes + header(n.label.bytes)
                                } else {
                                    0
                                }
                        })
                        .sum();
                    doc.nodes[id].size = size;
                    stack.pop();
                    self.space()?;
                    if stack.is_empty() {
                        break;
                    }
                    continue;
                }
                if parent.object() {
                    label = self.label()?;
                    self.space()?;
                    if !self.eat(':') {
                        return Err(self.i);
                    }
                    self.space()?;
                }
            }
            let start = self.i;
            let mut node = match self.peek().ok_or(start)? {
                ch @ ('[' | '{') => {
                    if stack.len() == JSON_MAX_DEPTH {
                        return Err(start);
                    }
                    self.i += 1;
                    Node::container(ch == '{')
                }
                '"' | '\'' => {
                    let Label { text, raw, bytes } = self.string()?;
                    Node::scalar("text", raw, Value::Text(text), bytes)
                }
                _ => self.literal()?,
            };
            node.label = label;
            let nested = node.nested();
            let idx = doc.add(node);
            if let Some(&id) = stack.last() {
                doc.nodes[id].children.push(idx);
            }
            if nested {
                stack.push(idx);
            }
            self.space()?;
            if stack.is_empty() {
                break;
            }
        }
        if self.i != self.s.len() {
            return Err(0);
        }
        Ok(())
    }
    fn label(&mut self) -> Parsed<Label> {
        if matches!(self.peek(), Some('"' | '\'')) {
            return self.string();
        }
        let start = self.i;
        while let Some(c) = self.peek() {
            if c == '_'
                || c == '$'
                || c.is_ascii_alphabetic()
                || (!c.is_ascii() && !c.is_whitespace())
                || (self.i > start && c.is_ascii_digit())
            {
                self.next()?;
            } else {
                break;
            }
        }
        if start == self.i {
            return Err(start);
        }
        self.strict = false;
        let s = &self.s[start..self.i];
        Ok(Label {
            text: s.into(),
            raw: quoted(s),
            bytes: s.len(),
        })
    }
    fn hex(&mut self, len: usize) -> Parsed<u32> {
        let mut n = 0;
        for _ in 0..len {
            let at = self.i;
            n = n * 16 + self.next()?.to_digit(16).ok_or(at)?;
        }
        Ok(n)
    }
    fn string(&mut self) -> Parsed<Label> {
        let delim = self.next()?;
        self.strict &= delim == '"';
        let start = self.i;
        let mut text = String::new();
        let mut raw = String::from("\"");
        loop {
            let at = self.i;
            let ch = self.next()?;
            if ch == delim {
                raw.push('"');
                return Ok(Label {
                    text,
                    raw,
                    bytes: at - start,
                });
            }
            if ch != '\\' {
                if ch < ' ' || ch == '"' {
                    self.strict = false;
                    let escaped = quoted(&ch.to_string());
                    raw.push_str(&escaped[1..escaped.len() - 1]);
                } else {
                    raw.push(ch);
                }
                text.push(ch);
                continue;
            }
            let esc = self.next()?;
            let c = match esc {
                'u' => {
                    let mut cp = self.hex(4)?;
                    if (0xd800..=0xdbff).contains(&cp) && self.s[self.i..].starts_with("\\u") {
                        let save = self.i;
                        self.i += 2;
                        let low = self.hex(4)?;
                        if (0xdc00..=0xdfff).contains(&low) {
                            cp = 0x10000 + (cp - 0xd800) * 1024 + low - 0xdc00;
                        } else {
                            self.i = save;
                        }
                    }
                    char::from_u32(cp).unwrap_or(char::REPLACEMENT_CHARACTER)
                }
                'b' => '\u{8}',
                'f' => '\u{c}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '"' | '/' | '\\' => esc,
                '\n' | '\r' | '\u{2028}' | '\u{2029}' => {
                    self.strict = false;
                    if esc == '\r' {
                        self.eat('\n');
                    }
                    continue;
                }
                '\'' => {
                    self.strict = false;
                    text.push('\'');
                    raw.push('\'');
                    continue;
                }
                'v' | 'x' | '0' => {
                    self.strict = false;
                    let code = match esc {
                        'x' => self.hex(2)?,
                        '0' if self.peek().is_some_and(|c| c.is_ascii_digit()) => return Err(at),
                        '0' => 0,
                        _ => 11,
                    };
                    write!(raw, "\\u{code:04x}").unwrap();
                    text.push(char::from_u32(code).unwrap());
                    continue;
                }
                _ => return Err(at),
            };
            text.push(c);
            raw.push_str(&self.s[at..self.i]);
        }
    }
    fn literal(&mut self) -> Parsed<Node> {
        let start = self.i;
        for (word, val) in [
            ("true", Value::Integer(1)),
            ("false", Value::Integer(0)),
            ("null", Value::Null),
        ] {
            if self.s[start..].starts_with(word) {
                self.i += word.len();
                return Ok(Node::scalar(word, word.into(), val, 0));
            }
        }
        let negative = self.eat('-');
        if !negative && self.eat('+') {
            self.strict = false;
        }
        let digits = self.i;
        if self.peek().is_some_and(|c| c.is_ascii_alphabetic()) {
            while self.peek().is_some_and(|c| c.is_ascii_alphabetic()) {
                self.i += 1;
            }
            self.strict = false;
            return match self.s[digits..self.i].to_ascii_lowercase().as_str() {
                "inf" | "infinity" => Ok(Node::scalar(
                    "real",
                    if negative { "-9e999" } else { "9e999" }.into(),
                    Value::Real(if negative {
                        f64::NEG_INFINITY
                    } else {
                        f64::INFINITY
                    }),
                    5 + usize::from(negative),
                )),
                "nan" | "qnan" | "snan" if digits == start => {
                    Ok(Node::scalar("null", "null".into(), Value::Null, 0))
                }
                _ => Err(start),
            };
        }
        let mut raw = if negative {
            String::from("-")
        } else {
            String::new()
        };
        if self.s[self.i..].starts_with("0x") || self.s[self.i..].starts_with("0X") {
            self.strict = false;
            self.i += 2;
            let begin = self.i;
            while self.peek().is_some_and(|c| c.is_ascii_hexdigit()) {
                self.i += 1;
            }
            if self.i == begin {
                return Err(begin);
            }
            if let Ok(u) = u64::from_str_radix(&self.s[begin..self.i], 16) {
                raw.push_str(&u.to_string());
            } else {
                raw.push_str("9.0e999");
            }
        } else {
            self.number(&mut raw)?;
        }
        let real = raw.contains(['.', 'e', 'E']);
        let atom = if let Ok(n) = raw.parse::<i64>() {
            Value::Integer(n)
        } else {
            Value::Real(raw.parse().map_err(|_| start)?)
        };
        Ok(Node::scalar(
            if real { "real" } else { "integer" },
            raw,
            atom,
            self.i - digits + usize::from(negative),
        ))
    }
    fn digits(&mut self, out: &mut String) -> usize {
        let start = self.i;
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.i += 1;
        }
        out.push_str(&self.s[start..self.i]);
        self.i - start
    }
    fn number(&mut self, out: &mut String) -> Parsed<()> {
        let start = self.i;
        let n = self.digits(out);
        if n > 1 && self.s[start..].starts_with('0') {
            return Err(start + 1);
        }
        if self.eat('.') {
            if n == 0 {
                self.strict = false;
                out.push('0');
            }
            out.push('.');
            if self.digits(out) == 0 {
                if n == 0 {
                    return Err(start);
                }
                self.strict = false;
                out.push('0');
            }
        } else if n == 0 {
            return Err(start);
        }
        if matches!(self.peek(), Some('e' | 'E')) {
            out.push(self.next()?);
            if matches!(self.peek(), Some('+' | '-')) {
                out.push(self.next()?);
            }
            if self.digits(out) == 0 {
                return Err(self.i);
            }
        }
        Ok(())
    }
}
