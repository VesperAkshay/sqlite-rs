//! SQLite reports offsets in its compact representation as tree IDs.
//! Object members are identified by the start of the label, before the value.
use super::{Doc, Result, Value, parse::header, path::path, quoted};
use crate::execution::{
    expression::value_to_text_cow,
    tvf::{Cursor, TableValuedFn},
};
struct JsonScan {
    recursive: bool,
}
pub(crate) static FUNCTIONS: &[&dyn TableValuedFn] = &[
    &JsonScan { recursive: false },
    &JsonScan { recursive: true },
];

impl TableValuedFn for JsonScan {
    fn name(&self) -> &'static str {
        if self.recursive {
            "json_tree"
        } else {
            "json_each"
        }
    }
    fn columns(&self) -> &'static [&'static str] {
        &[
            "key", "value", "type", "atom", "id", "parent", "fullkey", "path",
        ]
    }
    fn json_value_column(&self) -> Option<usize> {
        Some(1)
    }
    fn accepts(&self, n: usize) -> bool {
        (1..=2).contains(&n)
    }
    fn open(&self, args: &[Value]) -> Result<Cursor> {
        if args.iter().any(|v| matches!(v, Value::Null)) {
            return Ok(Box::new(std::iter::empty()));
        }
        let doc = Doc::parse(&value_to_text_cow(args[0].as_ref()))?;
        let root = args.get(1).map_or_else(
            || "$".into(),
            |v| value_to_text_cow(v.as_ref()).into_owned(),
        );
        let Some(id) = doc.find(0, &path(&root)?) else {
            return Ok(Box::new(std::iter::empty()));
        };
        let mut offsets = vec![0; doc.nodes.len()];
        for (i, n) in doc.nodes.iter().enumerate() {
            if i.is_multiple_of(256) {
                crate::runtime::tick()?;
            }
            let label = if n.label.raw.is_empty() {
                0
            } else {
                header(n.label.bytes) + n.label.bytes
            };
            let mut offset = offsets[i] + label + header(n.size);
            for &child in &n.children {
                let c = &doc.nodes[child];
                offsets[child] = offset;
                if n.object() {
                    offset += header(c.label.bytes) + c.label.bytes;
                }
                offset += header(c.size) + c.size;
            }
        }
        let (key, parent) = if self.recursive {
            root_key(&root)
        } else {
            (Value::Null, root.clone())
        };
        let nested = doc.nodes[id].nested();
        let mut scan = Walk {
            doc,
            offsets,
            recursive: self.recursive,
            pending: vec![],
        };
        if self.recursive || !nested {
            scan.pending.push(Entry {
                id,
                key,
                parent: Value::Null,
                full: root,
                path: parent,
            });
        } else {
            scan.children(id, &root);
        }
        Ok(Box::new(scan))
    }
}

fn root_key(root: &str) -> (Value, String) {
    let mut quoted = false;
    let mut escaped = false;
    let mut last_dot = None;
    for (idx, ch) in root.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            '.' if !quoted => last_dot = Some(idx),
            _ => {}
        }
    }
    if let Some(pos) = last_dot {
        let (base, key) = (&root[..pos], &root[pos + 1..]);
        let key = key
            .strip_prefix('"')
            .and_then(|x| x.strip_suffix('"'))
            .unwrap_or(key);
        (Value::Text(key.into()), base.into())
    } else if let Some((base, index)) = root.rsplit_once('[') {
        (
            Value::Integer(index.trim_end_matches(']').parse().unwrap_or(0)),
            base.into(),
        )
    } else {
        (Value::Null, "$".into())
    }
}
fn number(i: usize) -> Value {
    Value::Integer(i64::try_from(i).unwrap_or(i64::MAX))
}
struct Entry {
    id: usize,
    key: Value,
    parent: Value,
    full: String,
    path: String,
}
struct Walk {
    doc: Doc,
    offsets: Vec<usize>,
    recursive: bool,
    pending: Vec<Entry>,
}
impl Walk {
    fn children(&mut self, id: usize, base: &str) {
        let n = &self.doc.nodes[id];
        for (pos, &child) in n.children.iter().enumerate().rev() {
            let (key, full) = if n.object() {
                let key = &self.doc.nodes[child].label.text;
                let simple = key.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
                    && key.bytes().all(|c| c.is_ascii_alphanumeric());
                (
                    Value::Text(key.clone()),
                    if simple {
                        format!("{base}.{key}")
                    } else {
                        format!("{base}.{}", quoted(key))
                    },
                )
            } else {
                (number(pos), format!("{base}[{pos}]"))
            };
            let parent = if self.recursive {
                number(self.offsets[id])
            } else {
                Value::Null
            };
            self.pending.push(Entry {
                id: child,
                key,
                full,
                parent,
                path: base.into(),
            });
        }
    }
    fn row(&mut self, entry: Entry) -> Result<Vec<Value>> {
        let Entry {
            id,
            key,
            parent,
            full,
            path,
        } = entry;
        if self.recursive {
            self.children(id, &full);
        }
        let n = &self.doc.nodes[id];
        let value = if n.nested() {
            Value::Text(self.doc.render(id, None)?)
        } else {
            n.atom.clone()
        };
        Ok(vec![
            key,
            value,
            Value::Text(n.kind.into()),
            n.atom.clone(),
            number(self.offsets[id]),
            parent,
            Value::Text(full),
            Value::Text(path),
        ])
    }
}
impl Iterator for Walk {
    type Item = Result<Vec<Value>>;
    fn next(&mut self) -> Option<Self::Item> {
        let entry = self.pending.pop()?;
        Some(self.row(entry))
    }
}
