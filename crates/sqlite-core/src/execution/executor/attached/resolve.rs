//! Resolve names against the connection before invoking a single-pager plan.
//! Foreign inputs are owned, typed row snapshots of that transaction.
use super::{
    ExecutionResult, Input, InputRows, Result, Value, error, ident, participant::Participants,
};
use crate::{
    QueryResult,
    planner::plan::{ProjectedColumn, infer_projected_column_schema},
    sql::{Expr, Literal, namespace::Site},
};
use std::path::PathBuf;
pub(super) struct Block<'a> {
    pub definitions: Vec<super::temporary::Definition>,
    pub expanding: Vec<String>,
    pub names: Vec<String>,
    pub files: Vec<Option<PathBuf>>,
    pub txs: Participants<'a>,
}
impl Block<'_> {
    pub fn finish(self) -> Result<Vec<super::temporary::Definition>> {
        super::participant::commit(self.txs)?;
        Ok(self.definitions)
    }
    fn index(&self, name: &str) -> Result<usize> {
        self.names
            .iter()
            .position(|s| s.eq_ignore_ascii_case(name))
            .ok_or_else(|| error(format!("unknown database {name}")))
    }
    fn list(&self) -> ExecutionResult {
        let mut seq = 2i64;
        let rows = self
            .names
            .iter()
            .zip(&self.files)
            .map(|(name, file)| {
                let n = match name.as_str() {
                    "main" => 0,
                    "temp" => 1,
                    _ => {
                        seq += 1;
                        seq - 1
                    }
                };
                vec![
                    Value::Integer(n),
                    Value::Text(name.clone()),
                    Value::Text(
                        file.as_ref()
                            .map_or_else(String::new, |p| p.to_string_lossy().into_owned()),
                    ),
                ]
            })
            .collect();
        ExecutionResult::Query(QueryResult {
            columns: vec!["seq".into(), "name".into(), "file".into()],
            rows,
        })
    }
    pub(super) fn find(&self, name: &str, kind: &str) -> usize {
        let temp = self.index("temp").ok();
        if let Some(id) = temp
            && self.definitions.iter().any(|v| {
                v.name.eq_ignore_ascii_case(name) && (kind == "trigger") == v.trigger.is_some()
            })
        {
            return id;
        }
        temp.into_iter()
            .chain(0..self.txs.len())
            .find(|i| {
                let c = self.txs[*i].catalog();
                match kind {
                    "index" | "index_info" | "index_xinfo" => c.get_index(name).is_some(),
                    "trigger" => c.get_trigger(name).is_some(),
                    "reindex" => c.get_index(name).is_some() || c.get_table(name).is_some(),
                    _ => c.get_table(name).is_some() || c.get_view(name).is_some(),
                }
            })
            .unwrap_or(0)
    }
    pub(super) fn resolve(&self, site: &Site, kind: &str) -> Result<usize> {
        if let Some(s) = &site.schema {
            return self.index(s);
        }
        match site.name.to_ascii_lowercase().as_str() {
            "sqlite_temp_schema" | "sqlite_temp_master" => self.index("temp"),
            "sqlite_schema" | "sqlite_master" => Ok(0),
            _ => Ok(self.find(&site.name, kind)),
        }
    }
    fn target(&self, cmd: &Input, site: &Site) -> Result<usize> {
        if cmd.temp() {
            if cmd.kind() == "index" {
                return Err(error("near INDEX: syntax error"));
            }
            if site
                .schema
                .as_ref()
                .is_some_and(|s| !s.eq_ignore_ascii_case("temp"))
            {
                return Err(error("temporary table name must be unqualified"));
            }
            return self.index("temp");
        }
        if let Some(s) = &site.schema {
            return self.index(s);
        }
        match cmd.w(0) {
            "create" if matches!(cmd.kind(), "index" | "trigger") => {
                let on = cmd
                    .words
                    .iter()
                    .position(|w| w == "on")
                    .ok_or_else(|| error("missing ON"))?;
                self.resolve(&cmd.site(on + 1, true)?, "table")
            }
            "create" => Ok(0),
            "pragma" => {
                let kind = site.name.to_ascii_lowercase();
                if matches!(
                    kind.as_str(),
                    "table_info"
                        | "table_xinfo"
                        | "index_info"
                        | "index_xinfo"
                        | "index_list"
                        | "foreign_key_list"
                ) {
                    return Ok(self.find(&cmd.name(site.end + 2)?, &kind));
                }
                Ok(0)
            }
            "reindex" => Ok(self.find(&site.name, "reindex")),
            _ => self.resolve(site, cmd.kind()),
        }
    }
    fn snapshot(&mut self, index: usize, name: &str, key: String) -> Result<InputRows> {
        let view = self
            .definitions
            .iter()
            .find(|v| {
                self.names[index] == "temp"
                    && v.name.eq_ignore_ascii_case(name)
                    && v.trigger.is_none()
            })
            .cloned();
        let res = if name.eq_ignore_ascii_case("pragma_database_list") {
            self.list()
        } else if let Some(v) = &view {
            if self.expanding.contains(&v.name) || self.expanding.len() >= 32 {
                return Err(error("circular view definition"));
            }
            self.expanding.push(v.name.clone());
            let res = self.execute(&Input::new(&v.query)?, &[]);
            self.expanding.pop();
            res?
        } else {
            self.txs[index].exec(&format!("SELECT * FROM {}", ident(name)), &[], &[])?
        };
        let ExecutionResult::Query(mut q) = res else {
            return Err(error("expected rows"));
        };
        if self.names[index] == "temp"
            && matches!(
                name.to_ascii_lowercase().as_str(),
                "sqlite_schema" | "sqlite_master"
            )
        {
            q.rows.extend(
                self.definitions
                    .iter()
                    .map(super::temporary::Definition::row),
            );
        }
        if let Some(view) = view
            && let Some(cols) = view.columns
        {
            if cols.len() != q.columns.len() {
                return Err(error("view column count mismatch"));
            }
            q.columns = cols;
        }
        let columns = self.txs[index].catalog().get_table(name).map_or_else(
            || {
                q.columns
                    .into_iter()
                    .map(|name| {
                        infer_projected_column_schema(
                            &ProjectedColumn {
                                name,
                                expr: Expr::Literal(Literal::Null),
                            },
                            &[],
                        )
                    })
                    .collect()
            },
            |t| t.columns.clone(),
        );
        Ok(InputRows {
            name: key,
            columns,
            rows: q.rows.into(),
        })
    }
    #[allow(clippy::too_many_lines)]
    pub fn execute(&mut self, cmd: &Input, params: &[Value]) -> Result<ExecutionResult> {
        let target = cmd.target()?;
        let sources = cmd.sources()?;
        let mut edits = vec![];
        let mut inputs = vec![];
        let dest = if let Some(t) = &target {
            let idx = self.target(cmd, t)?;
            if cmd.w(0) == "pragma" && t.name.eq_ignore_ascii_case("database_list") {
                return Ok(self.list());
            }
            if t.schema.is_some() {
                edits.push((t.start, t.start + 1, String::new()));
            }
            idx
        } else if let Some(first) = sources.first() {
            self.resolve(first, "table")?
        } else {
            0
        };
        if self.names[dest] == "temp"
            && let Some(t) = &target
            && let Some(result) = self.definition(cmd, t)?
        {
            return Ok(result);
        }
        if cmd.temp() {
            edits.push((1, 1, String::new()));
        }
        let stored = cmd.w(0) == "create" && matches!(cmd.kind(), "view" | "trigger");
        if cmd.w(0) == "create" && cmd.kind() == "trigger" {
            let on = cmd
                .words
                .iter()
                .position(|w| w == "on")
                .ok_or_else(|| error("missing ON"))?;
            let site = cmd.site(on + 1, true)?;
            if site.schema.is_some() {
                if self.resolve(&site, "table")? != dest {
                    return Err(error("trigger cannot reference another database"));
                }
                edits.push((site.start, site.start + 1, String::new()));
            }
        }
        let duplicated = |site: &Site| {
            sources
                .iter()
                .filter(|s| !s.alias && s.name.eq_ignore_ascii_case(&site.name))
                .count()
                > 1
        };
        for site in &sources {
            // A CTE is resolved by the normal planner within its lexical scope.
            if site.schema.is_none()
                && cmd.words.iter().enumerate().any(|(i, w)| {
                    w == "as"
                        && i > 0
                        && cmd.w(i + 1) == "("
                        && cmd
                            .name(i - 1)
                            .is_ok_and(|n| n.eq_ignore_ascii_case(&site.name))
                })
            {
                continue;
            }

            let mut name = site.name.clone();
            let src = if stored && self.names[dest] != "temp" && site.schema.is_none() {
                dest
            } else {
                self.resolve(site, "table")?
            };
            if matches!(
                name.to_ascii_lowercase().as_str(),
                "sqlite_temp_schema" | "sqlite_temp_master"
            ) {
                name = "sqlite_schema".into();
            }
            if stored && src != dest {
                return Err(error(
                    "persistent schema objects cannot reference another database",
                ));
            }
            let mut qualifier = site.name.clone();
            if !site.alias && site.schema.is_some() && duplicated(site) {
                qualifier = format!("__schema_{src}_{}", site.name);
                for i in 0..cmd.tokens.len() {
                    if cmd.w(i + 1) == "."
                        && cmd.w(i + 3) == "."
                        && cmd
                            .name(i)
                            .is_ok_and(|v| v.eq_ignore_ascii_case(&self.names[src]))
                        && cmd
                            .name(i + 2)
                            .is_ok_and(|v| v.eq_ignore_ascii_case(&site.name))
                    {
                        edits.push((i, i + 2, ident(&qualifier)));
                    }
                }
            }
            if src != dest
                || name.eq_ignore_ascii_case("pragma_database_list")
                || self.names[src] == "temp"
                    && (!self.definitions.is_empty()
                        && matches!(
                            name.to_ascii_lowercase().as_str(),
                            "sqlite_schema" | "sqlite_master"
                        )
                        || self
                            .definitions
                            .iter()
                            .any(|v| v.name.eq_ignore_ascii_case(&name) && v.trigger.is_none()))
            {
                let key = format!("__foreign_input_{}", inputs.len());
                let replacement = if site.alias {
                    ident(&key)
                } else {
                    format!("{} AS {}", ident(&key), ident(&qualifier))
                };
                inputs.push(self.snapshot(src, &name, key)?);
                edits.push((site.start, site.end, replacement));
            } else if qualifier != site.name {
                edits.push((
                    site.start,
                    site.end,
                    format!("{} AS {}", ident(&name), ident(&qualifier)),
                ));
            } else if site.name != name {
                edits.push((site.start, site.end, ident(&name)));
            } else if site.schema.is_some() {
                edits.push((site.start, site.start + 1, String::new()));
            }
        }
        cmd.strip_columns(&mut edits);
        let sql = cmd.render(&mut edits);
        if !self.definitions.is_empty()
            && matches!(
                cmd.w(cmd.verb()),
                "insert" | "replace" | "update" | "delete"
            )
        {
            return self.triggered(dest, &sql, params, &inputs);
        }
        self.txs[dest].exec(&sql, params, &inputs)
    }
}
