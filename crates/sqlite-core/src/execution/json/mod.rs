//! Text JSON functions and paths.
use super::{
    EngineError,
    expression::{EvalVal, value_to_text_cow},
};
use sqlite_types::{Value, ValueRef};
mod functions;
pub(crate) use functions::{arity, eval};

mod parse;
mod path;
use std::fmt::Write;
const JSON_MAX_DEPTH: usize = 1000;
type Result<T, E = EngineError> = std::result::Result<T, E>;
fn error(msg: &str) -> EngineError {
    EngineError::Execution(msg.into())
}

#[derive(Clone, Default)]
struct Label {
    text: String,
    raw: String,
    bytes: usize,
}

#[derive(Clone)]
struct Node {
    kind: &'static str,
    raw: String,
    atom: Value,
    children: Vec<usize>,
    label: Label,
    size: usize,
}
impl Node {
    fn scalar(kind: &'static str, raw: String, atom: Value, bytes: usize) -> Self {
        Self {
            kind,
            raw,
            atom,
            children: vec![],
            label: Label::default(),
            size: bytes,
        }
    }
    fn container(object: bool) -> Self {
        Self::scalar(
            if object { "object" } else { "array" },
            String::new(),
            Value::Null,
            0,
        )
    }
    fn object(&self) -> bool {
        self.kind == "object"
    }
    fn nested(&self) -> bool {
        matches!(self.kind, "object" | "array")
    }
}

// Child links are arena offsets. Parsing, rendering, merging and dropping
// deeply nested documents never recurse through Rust call frames.
#[derive(Default)]
struct Doc {
    nodes: Vec<Node>,
}
impl Doc {
    fn add(&mut self, node: Node) -> usize {
        let id = self.nodes.len();
        self.nodes.push(node);
        id
    }
    fn parse(input: &str) -> Result<Self> {
        let mut doc = Self::default();
        doc.append(input)?;
        Ok(doc)
    }
    fn append(&mut self, input: &str) -> Result<usize> {
        let root = self.nodes.len();
        parse::parse(self, input).map_err(|_| error("malformed JSON"))?;
        Ok(root)
    }
    fn render(&self, root: usize, indent: Option<&str>) -> Result<String> {
        let mut out = String::new();
        let mut stack = vec![(root, 0)];
        while let Some((id, pos)) = stack.pop() {
            let n = &self.nodes[id];
            if !n.nested() {
                out.push_str(&n.raw);
                continue;
            }
            if stack.len() >= JSON_MAX_DEPTH {
                return Err(error("malformed JSON"));
            }
            if pos == 0 {
                out.push(if n.object() { '{' } else { '[' });
            }
            let child = n.children.get(pos);
            if pos > 0 && child.is_some() {
                out.push(',');
            }
            if let Some(unit) = indent
                && !n.children.is_empty()
            {
                out.push('\n');
                for _ in 0..stack.len() + usize::from(child.is_some()) {
                    out.push_str(unit);
                }
            }
            if let Some(&c) = child {
                if n.object() {
                    out.push_str(&self.nodes[c].label.raw);
                    out.push(':');
                    if indent.is_some() {
                        out.push(' ');
                    }
                }
                stack.push((id, pos + 1));
                stack.push((c, 0));
            } else {
                out.push(if n.object() { '}' } else { ']' });
            }
        }
        Ok(out)
    }
}

pub(super) fn quoted(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if c < ' ' => write!(out, "\\u{:04x}", u32::from(c)).unwrap(),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

pub(super) fn argument(v: &EvalVal) -> Result<String> {
    if let EvalVal::Json(Value::Text(text)) = v {
        return Ok(text.clone());
    }
    Ok(match v.as_ref() {
        ValueRef::Null => "null".into(),
        ValueRef::Blob(_) => return Err(error("JSON cannot hold BLOB values")),
        ValueRef::Text(s) => quoted(s),
        ValueRef::Real(n) if n.is_infinite() => if n.is_sign_negative() {
            "-9e999"
        } else {
            "9e999"
        }
        .into(),
        x => value_to_text_cow(x).into_owned(),
    })
}

pub(crate) mod tvf;
