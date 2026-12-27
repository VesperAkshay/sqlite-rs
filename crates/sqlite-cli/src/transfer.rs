//! Shell file transfers. Only identifiers and escaped literals enter generated SQL.
use crate::session::{CliConfig, CliError};
use sqlite_core::__internal::{JournalStore, LockableStore, WritablePageStore, format_sqlite_real};
use sqlite_core::{Database, EngineError, Value};
use std::{io::Write, path::Path};

fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
fn hex(data: &[u8]) -> String {
    use std::fmt::Write;
    let mut buf = String::with_capacity(2 * data.len());
    for b in data {
        let _ = write!(buf, "{b:02X}");
    }
    buf
}
fn text_literal(s: &str) -> String {
    if s.contains('\0') {
        format!("CAST(X'{}' AS TEXT)", hex(s.as_bytes()))
    } else {
        format!("'{}'", s.replace('\'', "''"))
    }
}
fn literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Integer(i) => i.to_string(),
        Value::Real(r) if r.is_infinite() => if r.is_sign_negative() {
            "-9e999"
        } else {
            "9e999"
        }
        .into(),
        Value::Real(r) => format_sqlite_real(*r),
        Value::Text(s) => text_literal(s),
        Value::Blob(b) => format!("X'{}'", hex(b)),
    }
}
pub(crate) fn dump<S: LockableStore + WritablePageStore, J: JournalStore>(
    db: &mut Database<S, J>,
    out: &mut impl Write,
    pattern: Option<&str>,
) -> Result<(), CliError> {
    let mut tx = db.begin_deferred()?;
    tx.query("SELECT 1")?;
    let catalog = tx.catalog().clone();
    let mut later = Vec::new();
    let mut sequence = false;
    writeln!(out, "PRAGMA foreign_keys=OFF;\nBEGIN TRANSACTION;")?;
    let mut tables = catalog.tables().iter().collect::<Vec<_>>();
    tables.sort_by_key(|t| &t.name);
    let mut selected = Vec::new();
    for t in tables {
        if t.name.to_ascii_lowercase().starts_with("sqlite_") {
            continue;
        }
        if let Some(p) = pattern
            && tx
                .query(&format!(
                    "SELECT {} LIKE {}",
                    text_literal(&t.name),
                    text_literal(p)
                ))?
                .rows[0][0]
                != Value::Integer(1)
        {
            continue;
        }
        selected.push(&t.name);
        sequence |= t.has_autoincrement();
        writeln!(out, "{};", t.raw_sql.trim_end().trim_end_matches(';'))?;
        let cols = t
            .columns
            .iter()
            .filter(|c| !c.is_generated())
            .map(|c| ident(&c.name))
            .collect::<Vec<_>>()
            .join(",");
        let name = ident(&t.name);
        for row in tx.query(&format!("SELECT {cols} FROM {name}"))?.rows {
            let vals = row.iter().map(literal).collect::<Vec<_>>().join(",");
            writeln!(out, "INSERT INTO {name}({cols}) VALUES({vals});")?;
        }
        for idx in catalog.indexes_for_table(&t.name) {
            if !idx.raw_sql.trim().is_empty() && !idx.name.starts_with("sqlite_autoindex") {
                later.push(idx.raw_sql);
            }
        }
    }
    if sequence {
        if pattern.is_none() {
            writeln!(out, "DELETE FROM sqlite_sequence;")?;
        }
        for row in tx
            .query("SELECT name,seq FROM sqlite_sequence ORDER BY name")?
            .rows
        {
            if let Value::Text(n) = &row[0]
                && selected.contains(&n)
            {
                if pattern.is_some() {
                    writeln!(
                        out,
                        "DELETE FROM sqlite_sequence WHERE name={};",
                        literal(&row[0])
                    )?;
                }
                writeln!(
                    out,
                    "INSERT INTO sqlite_sequence VALUES({},{});",
                    literal(&row[0]),
                    literal(&row[1])
                )?;
            }
        }
    }
    for view in catalog.views() {
        if let Some(p) = pattern
            && tx
                .query(&format!(
                    "SELECT {} LIKE {}",
                    text_literal(&view.name),
                    text_literal(p)
                ))?
                .rows[0][0]
                != Value::Integer(1)
        {
            continue;
        }
        selected.push(&view.name);
        later.push(view.raw_sql.clone());
    }
    for trigger in catalog.triggers() {
        if pattern.is_none() || selected.contains(&&trigger.def.table) {
            later.push(trigger.def.raw_sql.clone());
        }
    }
    for sql in later {
        writeln!(out, "{};", sql.trim_end().trim_end_matches(';'))?;
    }
    tx.commit()?;
    writeln!(out, "COMMIT;")?;
    Ok(())
}

struct Records<'a> {
    input: &'a str,
    sep: &'a str,
    ascii: bool,
}
impl Records<'_> {
    fn take(&mut self, s: &str) -> bool {
        if let Some(rest) = self.input.strip_prefix(s) {
            self.input = rest;
            true
        } else {
            false
        }
    }
    fn record(&mut self) -> Result<Option<Vec<String>>, EngineError> {
        if self.input.is_empty() {
            return Ok(None);
        }
        let mut fields = Vec::new();
        loop {
            let mut field = String::new();
            if !self.ascii && self.take("\"") {
                loop {
                    let Some((part, rest)) = self.input.split_once('"') else {
                        return Err(EngineError::Execution("unterminated CSV field".into()));
                    };
                    field.push_str(part);
                    self.input = rest;
                    if !self.take("\"") {
                        break;
                    }
                    field.push('"');
                }
            } else {
                let end = self
                    .input
                    .char_indices()
                    .find(|(i, ch)| {
                        self.input[*i..].starts_with(self.sep)
                            || if self.ascii {
                                *ch == '\x1e'
                            } else {
                                matches!(ch, '\r' | '\n')
                            }
                    })
                    .map_or(self.input.len(), |(i, _)| i);
                field.push_str(&self.input[..end]);
                self.input = &self.input[end..];
            }
            fields.push(field);
            if self.input.is_empty()
                || if self.ascii {
                    self.take("\x1e")
                } else {
                    self.take("\r\n") || self.take("\n") || self.take("\r")
                }
            {
                break;
            }
            if !self.take(self.sep) {
                return Err(EngineError::Execution(
                    "unexpected character after CSV quote".into(),
                ));
            }
        }
        Ok(Some(fields))
    }
}
pub(crate) fn import<S: LockableStore + WritablePageStore, J: JournalStore>(
    db: &mut Database<S, J>,
    path: &Path,
    table: &str,
    mode: Option<&str>,
    skip: usize,
    config: &CliConfig,
) -> Result<(), CliError> {
    let data = std::fs::read_to_string(path)?;
    let sep = match mode {
        Some("--ascii") => "\x1f",
        Some("--csv") => ",",
        _ => config.separator.as_deref().unwrap_or(
            if config.mode == crate::format::OutputMode::Csv {
                ","
            } else {
                "|"
            },
        ),
    };
    if sep.is_empty() {
        return Err(CliError::Usage("empty separator".into()));
    }
    let mut rows = Records {
        input: data.trim_start_matches('\u{feff}'),
        sep,
        ascii: mode == Some("--ascii"),
    };
    for _ in 0..skip {
        if rows.record()?.is_none() {
            break;
        }
    }
    let existing = db.catalog().get_table(table).map(|t| {
        t.columns
            .iter()
            .filter(|c| !c.is_generated())
            .map(|c| ident(&c.name))
            .collect::<Vec<_>>()
    });
    let name = ident(table);
    db.with_transaction(|tx| {
        let cols = if let Some(cols) = existing {
            cols
        } else {
            let header = rows
                .record()?
                .ok_or_else(|| EngineError::Execution("missing import header".into()))?;
            let cols = header.iter().map(|s| ident(s)).collect::<Vec<_>>();
            let defs = cols
                .iter()
                .map(|s| format!("{s} TEXT"))
                .collect::<Vec<_>>()
                .join(",");
            tx.execute(&format!("CREATE TABLE {name}({defs})"))?;
            cols
        };
        let mut stmt = tx.prepare(&format!(
            "INSERT INTO {name}({}) VALUES({})",
            cols.join(","),
            vec!["?"; cols.len()].join(",")
        ))?;
        while let Some(row) = rows.record()? {
            if row.len() != cols.len() {
                return Err(EngineError::Execution(format!(
                    "expected {} columns, got {}",
                    cols.len(),
                    row.len()
                )));
            }
            stmt.bind_values(&row.into_iter().map(Value::Text).collect::<Vec<_>>())?;
            tx.execute_prepared(&mut stmt)?;
        }
        Ok(())
    })?;
    Ok(())
}
