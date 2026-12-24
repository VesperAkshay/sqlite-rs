use super::{Doc, Label, Node, Result, error, quoted};
pub(super) enum Part {
    Key(String),
    Index(usize),
    Tail(usize),
}
impl Part {
    fn index(&self, len: usize) -> Option<usize> {
        match *self {
            Self::Index(i) => Some(i),
            Self::Tail(i) => len.checked_sub(i),
            Self::Key(_) => None,
        }
    }
}
pub(super) fn path(s: &str) -> Result<Vec<Part>> {
    let bad = || error(&format!("bad JSON path: '{s}'"));
    let mut rest = s.strip_prefix('$').ok_or_else(bad)?;
    let mut out = vec![];
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix('.') {
            let key;
            if let Some(q) = after.strip_prefix('"') {
                let mut escape = false;
                let end = q
                    .find(|c| {
                        let stop = c == '"' && !escape;
                        escape = c == '\\' && !escape;
                        stop
                    })
                    .ok_or_else(bad)?;
                let decoded = Doc::parse(&after[..end + 2]).map_err(|_| bad())?;
                let super::Value::Text(text) = &decoded.nodes[0].atom else {
                    return Err(bad());
                };
                key = text.clone();
                rest = &q[end + 1..];
            } else {
                let end = after.find(['.', '[']).unwrap_or(after.len());
                if end == 0 {
                    return Err(bad());
                }
                key = after[..end].into();
                rest = &after[end..];
            }
            out.push(Part::Key(key));
        } else if let Some(after) = rest.strip_prefix('[') {
            let (t, next) = after.split_once(']').ok_or_else(bad)?;
            let number = |v: &str| {
                if v.bytes().all(|b| b.is_ascii_digit()) {
                    v.parse::<usize>().map_err(|_| bad())
                } else {
                    Err(bad())
                }
            };
            out.push(if t == "#" {
                Part::Tail(0)
            } else if let Some(n) = t.strip_prefix("#-") {
                Part::Tail(number(n)?)
            } else {
                Part::Index(number(t)?)
            });
            rest = next;
        } else {
            return Err(bad());
        }
    }
    Ok(out)
}
impl Doc {
    fn position(&self, id: usize, part: &Part) -> Option<usize> {
        let node = &self.nodes[id];
        match part {
            Part::Key(key) if node.object() => node
                .children
                .iter()
                .position(|&c| self.nodes[c].label.text == *key),
            _ if node.kind == "array" => part.index(node.children.len()),
            _ => None,
        }
    }
    pub(super) fn find(&self, mut id: usize, parts: &[Part]) -> Option<usize> {
        for part in parts {
            id = *self.nodes[id].children.get(self.position(id, part)?)?;
        }
        Some(id)
    }
    pub(super) fn change(
        &mut self,
        root: usize,
        parts: &[Part],
        op: &str,
        value: Option<usize>,
    ) -> Option<usize> {
        let Some((last, parents)) = parts.split_last() else {
            return match op {
                "JSON_INSERT" | "JSON_ARRAY_INSERT" => Some(root),
                _ => value,
            };
        };
        let mut id = root;
        // Build an absent suffix off-tree to avoid partial changes on an impossible index.
        for (i, part) in parents.iter().enumerate() {
            if let Some(next) = self.find(id, std::slice::from_ref(part)) {
                id = next;
                continue;
            }
            if matches!(op, "JSON_REPLACE" | "JSON_REMOVE") {
                return Some(root);
            }
            let mut child = value?;
            for part in parts[i + 1..].iter().rev() {
                if !matches!(part, Part::Key(_) | Part::Index(0) | Part::Tail(0)) {
                    return Some(root);
                }
                let container = self.add(Node::container(matches!(part, Part::Key(_))));
                self.attach(container, part, child);
                child = container;
            }
            self.attach(id, part, child);
            return Some(root);
        }
        if let Some(pos) = self.position(id, last)
            && pos < self.nodes[id].children.len()
        {
            match op {
                "JSON_REMOVE" => {
                    self.nodes[id].children.remove(pos);
                }
                "JSON_ARRAY_INSERT" => self.nodes[id].children.insert(pos, value?),
                "JSON_INSERT" => {}
                _ => {
                    let old = self.nodes[id].children[pos];
                    self.nodes[value?].label = self.nodes[old].label.clone();
                    self.nodes[id].children[pos] = value?;
                }
            }
        } else if !matches!(op, "JSON_REPLACE" | "JSON_REMOVE") {
            self.attach(id, last, value?);
        }
        Some(root)
    }
    fn attach(&mut self, parent: usize, part: &Part, child: usize) {
        let p = &self.nodes[parent];
        if let Part::Key(key) = part {
            if !p.object() {
                return;
            }
            self.nodes[child].label = Label {
                text: key.clone(),
                raw: quoted(key),
                bytes: key.len(),
            };
        } else if p.kind != "array" || part.index(p.children.len()) != Some(p.children.len()) {
            return;
        }
        self.nodes[parent].children.push(child);
    }
    pub(super) fn patch(&mut self, root: usize, patch: usize) -> usize {
        if !self.nodes[patch].object() {
            return patch;
        }
        if !self.nodes[root].object() {
            self.nodes[root] = Node::container(true);
        }
        let mut pending = vec![(root, patch)];
        while let Some((dst, src)) = pending.pop() {
            for item in self.nodes[src].children.clone() {
                let label = self.nodes[item].label.clone();
                let key = Part::Key(label.text.clone());
                let pos = self.position(dst, &key);
                if self.nodes[item].kind == "null" {
                    if let Some(i) = pos {
                        self.nodes[dst].children.remove(i);
                    }
                    continue;
                }
                let next = if self.nodes[item].object() {
                    let target = if let Some(i) = pos
                        && self.nodes[self.nodes[dst].children[i]].object()
                    {
                        self.nodes[dst].children[i]
                    } else {
                        self.add(Node::container(true))
                    };
                    self.nodes[target].label = label;
                    pending.push((target, item));
                    target
                } else {
                    item
                };
                if let Some(i) = pos {
                    self.nodes[dst].children[i] = next;
                } else {
                    self.nodes[dst].children.push(next);
                }
            }
        }
        root
    }
}
