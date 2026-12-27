//! Per-connection database registry and SQL batch coordinator.
mod participant;
use super::{
    Database, EngineError, ExecutionResult, JournalStore, LockableStore, Value, WritablePageStore,
};
pub(super) use crate::execution::tvf::InputRows;
use crate::sql::namespace::{Command, Input, error, ident};
use participant::Connection;
use std::sync::Arc;
type Result<T> = std::result::Result<T, EngineError>;
#[derive(Default)]
pub(super) struct Registry {
    #[cfg(not(target_arch = "wasm32"))]
    scratch: Option<TemporaryFile>,
    pub(super) vfs: Option<Arc<dyn sqlite_storage::Vfs>>,
    definitions: Vec<temporary::Definition>,
    entries: Vec<(String, Box<dyn Connection>)>,
}
#[cfg(not(target_arch = "wasm32"))]
struct TemporaryFile(std::path::PathBuf);
#[cfg(not(target_arch = "wasm32"))]
impl Drop for TemporaryFile {
    fn drop(&mut self) {
        for p in [
            sqlite_journal::journal_path_for(&self.0),
            sqlite_journal::wal_path_for(&self.0),
            self.0.clone(),
        ] {
            let _ = std::fs::remove_file(p);
        }
    }
}
impl Registry {
    pub(super) fn active(&self) -> bool {
        !self.entries.is_empty()
    }
}
pub(super) fn special(sql: &str) -> bool {
    let possible = sql
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|w| {
            matches!(w.len(), 4 | 6 | 9 | 18 | 20)
                && [
                    "temp",
                    "temporary",
                    "attach",
                    "detach",
                    "main",
                    "sqlite_temp_schema",
                    "sqlite_temp_master",
                    "pragma_database_list",
                ]
                .iter()
                .any(|v| w.eq_ignore_ascii_case(v))
        });
    // Only a schema reference or connection command should divert a
    // single-database batch. Strings, comments and VACUUM main stay local.
    possible
        && Input::new(sql).is_ok_and(|cmd| {
            cmd.tokens.iter().enumerate().any(|(i, token)| {
                if matches!(token.kind, crate::sql::TokenKind::String(_)) {
                    return false;
                }
                match cmd.w(i) {
                    "attach" | "detach" => i == 0 || cmd.w(i - 1) == ";",
                    "temp" | "temporary" if i > 0 && cmd.w(i - 1) == "create" => true,
                    _ => cmd.name(i).is_ok_and(|v| {
                        matches!(
                            v.to_ascii_lowercase().as_str(),
                            "sqlite_temp_schema" | "sqlite_temp_master" | "pragma_database_list"
                        ) || cmd.w(i + 1) == "."
                            && (v.eq_ignore_ascii_case("main") || v.eq_ignore_ascii_case("temp"))
                    }),
                }
            })
        })
}
impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    /// Copy a named live database to a file using the stepped backup API.
    /// # Errors
    /// Returns schema, file or backup failures.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn backup_schema_to_file(&mut self, schema: &str, path: &std::path::Path) -> Result<()> {
        if schema.eq_ignore_ascii_case("main") {
            let mut dst = Database::open_or_create(path, crate::PageSize::new(4096)?)?;
            self.backup_to(&mut dst).step(-1)?;
            Ok(())
        } else {
            self.attached
                .entries
                .iter_mut()
                .find(|(name, _)| name.eq_ignore_ascii_case(schema))
                .ok_or_else(|| error(format!("unknown database {schema}")))?
                .1
                .backup_file(path)
        }
    }
    pub(super) fn run_attached(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<Vec<ExecutionResult>> {
        let mut registry = std::mem::take(&mut self.attached);
        self.attached.vfs = registry.vfs.clone();
        let result = registry.run(self, sql, params);
        self.attached = registry;
        result
    }
}

mod resolve;
mod temporary;
use crate::TransactionMode;
use crate::sql::{Statement, parse_statement};
use resolve::Block;

impl Registry {
    pub(super) fn blob(
        &mut self,
        name: &str,
        table: &str,
        col: &str,
        row: i64,
        ro: bool,
        fk: bool,
    ) -> Result<crate::Blob<'_>> {
        let i = self.index(name).ok_or_else(|| error("unknown database"))?;
        self.entries[i].1.blob(table, col, row, ro, fk)
    }
    fn index(&self, name: &str) -> Option<usize> {
        self.entries
            .iter()
            .position(|(n, _)| n.eq_ignore_ascii_case(name))
    }
    fn attach(&mut self, name: String, path: &str, temp: bool) -> Result<()> {
        if self.index(&name).is_some()
            || name.eq_ignore_ascii_case("main")
            || !temp && name.eq_ignore_ascii_case("temp")
        {
            return Err(error(format!("database {name} is already in use")));
        }
        let max = crate::runtime::limits().max_attached;
        if !temp && self.entries.len() - usize::from(self.index("temp").is_some()) >= max {
            return Err(error(format!("too many attached databases - max {max}")));
        }
        let child: Box<dyn Connection> =
            if path == ":memory:" || path.is_empty() && self.vfs.is_some() {
                Box::new(Database::open_in_memory()?)
            } else if let Some(fs) = &self.vfs {
                Box::new(super::OpenOptions::new().vfs(fs.clone()).open(path)?)
            } else {
                #[cfg(not(target_arch = "wasm32"))]
                {
                    if path.is_empty() {
                        let mut bytes = [0; 16];
                        crate::runtime::hooks(|h| h.fill_random_bytes(&mut bytes));
                        let scratch_path = std::env::temp_dir()
                            .join(format!("sqlite_rs_{:032x}.db", u128::from_le_bytes(bytes)));
                        let mut db = Database::create(&scratch_path, crate::PageSize::new(4096)?)?;
                        db.db_path = None;
                        db.attached.scratch = Some(TemporaryFile(scratch_path));
                        Box::new(db)
                    } else {
                        Box::new(super::OpenOptions::new().open(path)?)
                    }
                }
                #[cfg(target_arch = "wasm32")]
                {
                    return Err(error("a VFS is required for file attachments"));
                }
            };
        if temp {
            self.entries.insert(0, (name, child));
        } else {
            self.entries.push((name, child));
        }
        Ok(())
    }
    fn detach(&mut self, name: &str) -> Result<()> {
        if name.eq_ignore_ascii_case("main") || name.eq_ignore_ascii_case("temp") {
            return Err(error(format!("cannot detach database {name}")));
        }
        let pos = self
            .index(name)
            .ok_or_else(|| error(format!("no such database: {name}")))?;
        self.entries.remove(pos);
        Ok(())
    }
    fn open_block<'a, S: LockableStore + WritablePageStore, J: JournalStore>(
        &'a mut self,
        db: &'a mut Database<S, J>,
        mode: TransactionMode,
    ) -> Result<Block<'a>> {
        let runtime = db.runtime.clone();
        let mut names = vec!["main".into()];
        let mut files = vec![db.db_path.clone()];
        let query_only = db.query_only;
        let mut txs = vec![participant::session(db, mode)?];
        for (name, conn) in &mut self.entries {
            names.push(name.clone());
            files.push(conn.path());
            conn.query_only(query_only);
            txs.push(conn.start(mode, &runtime, name)?);
        }
        Ok(Block {
            names,
            files,
            txs,
            definitions: self.definitions.clone(),
            expanding: Vec::new(),
        })
    }
    #[allow(clippy::too_many_lines)]
    fn run<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        db: &mut Database<S, J>,
        sql: &str,
        params: &[Value],
    ) -> Result<Vec<ExecutionResult>> {
        let statements = crate::sql::namespace::batch(sql)?;
        let mut iter = statements.into_iter().peekable();
        let mut out = vec![];
        while let Some(sql) = iter.next() {
            let input = Input::new(sql)?;
            match input.command()? {
                Command::Attach(expr, name) => {
                    let mut main = participant::session(db, TransactionMode::Deferred)?;
                    let result = main.exec(&format!("SELECT {expr}"), params, &[])?;
                    main.commit()?;
                    let ExecutionResult::Query(q) = result else {
                        return Err(error("expected database path"));
                    };
                    let path =
                        crate::execution::expression::value_to_text_cow(q.rows[0][0].as_ref());
                    self.attach(name, &path, false)?;
                    out.push(ExecutionResult::Ok);
                    continue;
                }
                Command::Detach(name) => {
                    self.detach(&name)?;
                    out.push(ExecutionResult::Ok);
                    continue;
                }
                Command::Local => {}
            }
            if matches!(input.w(0), "rollback" | "release" | "commit" | "end") {
                return Err(error("no transaction is active"));
            }
            let explicit = matches!(input.w(0), "begin" | "savepoint");
            let mut block = vec![sql];
            if explicit {
                let outer = if input.w(0) == "savepoint" {
                    Some(input.name(1)?)
                } else {
                    None
                };
                let mut closed = false;
                for part in iter.by_ref() {
                    let cmd = Input::new(part)?;
                    if cmd.w(0) == "begin" {
                        return Err(error("cannot start a transaction within a transaction"));
                    }
                    let done = matches!(cmd.w(0), "commit" | "end")
                        || cmd.w(0) == "rollback" && !cmd.words.iter().any(|w| w == "to")
                        || cmd.w(0) == "release"
                            && outer.as_ref().is_some_and(|n| {
                                cmd.name(cmd.tokens.len() - 1)
                                    .is_ok_and(|v| v.eq_ignore_ascii_case(n))
                            });
                    block.push(part);
                    if done {
                        closed = true;
                        break;
                    }
                }
                if !closed {
                    return Err(error(
                        "unterminated BEGIN transaction in execute(); add COMMIT or ROLLBACK",
                    ));
                }
            }
            if self.index("temp").is_none() && block.iter().any(|s| needs_temp(s)) {
                self.attach("temp".into(), ":memory:", true)?;
            }
            if !explicit && input.w(0) == "vacuum" {
                match parse_statement(sql)? {
                    Statement::Vacuum {
                        schema,
                        into: Some(expr),
                    } => {
                        if let Some(name) = schema.filter(|n| !n.eq_ignore_ascii_case("main")) {
                            let id = self
                                .index(&name)
                                .ok_or_else(|| error(format!("unknown database {name}")))?;
                            out.push(self.entries[id].1.export(&expr, params)?);
                        } else {
                            out.push(db.vacuum_into(None, &expr, params)?);
                        }
                    }
                    Statement::Vacuum {
                        schema: Some(name), ..
                    } if !name.eq_ignore_ascii_case("main") => {
                        let id = self
                            .index(&name)
                            .ok_or_else(|| error(format!("unknown database {name}")))?;
                        out.extend(self.entries[id].1.direct("VACUUM")?);
                    }
                    _ => out.extend(db.local_batch(sql)?),
                }
                continue;
            }
            if !explicit
                && input.w(0) == "pragma"
                && let Statement::Pragma { schema, name, .. } = parse_statement(sql)?
                && !name.eq_ignore_ascii_case("database_list")
                && !matches!(
                    name.to_ascii_lowercase().as_str(),
                    "table_info"
                        | "table_xinfo"
                        | "index_info"
                        | "index_list"
                        | "index_xinfo"
                        | "foreign_key_list"
                )
            {
                let local = input.normalized()?;
                if let Some(schema) = schema.filter(|s| !s.eq_ignore_ascii_case("main")) {
                    let id = self
                        .index(&schema)
                        .ok_or_else(|| error(format!("unknown database {schema}")))?;
                    out.extend(self.entries[id].1.direct(&local)?);
                } else {
                    // An unqualified locking_mode reports the connection default.
                    // Keep main.locking_mode qualified to read the pager's actual lock.
                    out.extend(db.local_batch(sql)?);
                }
                continue;
            }
            let mode = if input.w(0) == "begin"
                && let Statement::Begin(mode) = parse_statement(sql)?
            {
                mode
            } else {
                TransactionMode::Deferred
            };
            // Each newly attached connection needs a stable address until
            // its transaction has been consumed. Keep slots outside the block.
            let runtime = db.runtime.clone();
            let query_only = db.query_only;
            let mut pending: Vec<Self> = block
                .iter()
                .filter(|s| {
                    s.trim_start()
                        .get(..6)
                        .is_some_and(|p| p.eq_ignore_ascii_case("attach"))
                })
                .map(|_| Self {
                    vfs: self.vfs.clone(),
                    ..Self::default()
                })
                .collect();
            let mut slots = pending.iter_mut();
            let mut changes = Vec::new();
            let mut group = self.open_block(db, mode)?;
            let mut rollback = false;
            let mut saves: Vec<(String, Vec<temporary::Definition>)> = Vec::new();
            for part in block {
                let cmd = Input::new(part)?;
                let result = match cmd.w(0) {
                    "attach" => {
                        let Command::Attach(expr, name) = cmd.command()? else {
                            return Err(error("invalid ATTACH"));
                        };
                        if group.names.iter().any(|n| n.eq_ignore_ascii_case(&name)) {
                            return Err(error(format!("database {name} is already in use")));
                        }
                        if group
                            .names
                            .iter()
                            .filter(|n| !matches!(n.as_str(), "main" | "temp"))
                            .count()
                            >= runtime.limits.max_attached
                        {
                            return Err(error("too many attached databases"));
                        }
                        let ExecutionResult::Query(q) =
                            group.txs[0].exec(&format!("SELECT {expr}"), params, &[])?
                        else {
                            return Err(error("invalid database path"));
                        };
                        let path =
                            crate::execution::expression::value_to_text_cow(q.rows[0][0].as_ref());
                        let slot = slots.next().ok_or_else(|| error("invalid ATTACH"))?;
                        slot.attach(name.clone(), &path, false)?;
                        let conn = &mut slot.entries[0].1;
                        conn.query_only(query_only);
                        group.files.push(conn.path());
                        let mut tx = conn.start(TransactionMode::Deferred, &runtime, &name)?;
                        group.names.push(name);
                        for (s, _) in &saves {
                            tx.exec(&format!("SAVEPOINT {}", ident(s)), &[], &[])?;
                        }
                        group.txs.push(tx);
                        changes.push(None);
                        ExecutionResult::Ok
                    }
                    "detach" => {
                        let Command::Detach(name) = cmd.command()? else {
                            return Err(error("invalid DETACH"));
                        };
                        let id = group
                            .names
                            .iter()
                            .position(|n| n.eq_ignore_ascii_case(&name))
                            .ok_or_else(|| error(format!("no such database: {name}")))?;
                        if matches!(group.names[id].as_str(), "main" | "temp")
                            || !group.txs[id].idle()
                        {
                            return Err(error(format!("database {name} is locked")));
                        }
                        group.names.remove(id);
                        group.files.remove(id);
                        group.txs.remove(id);
                        changes.push(Some(name));
                        ExecutionResult::Ok
                    }
                    "begin" | "commit" | "end" => ExecutionResult::Ok,
                    "rollback" if !cmd.words.iter().any(|w| w == "to") => {
                        rollback = true;
                        ExecutionResult::Ok
                    }
                    "savepoint" | "rollback" | "release" => {
                        let name = cmd.name(cmd.tokens.len() - 1)?.to_ascii_lowercase();
                        if cmd.w(0) == "savepoint" {
                            saves.push((name, group.definitions.clone()));
                        } else if let Some(pos) = saves.iter().rposition(|(n, _)| n == &name) {
                            if cmd.w(0) == "rollback" {
                                group.definitions.clone_from(&saves[pos].1);
                                saves.truncate(pos + 1);
                            } else {
                                saves.truncate(pos);
                            }
                        }
                        for tx in &mut group.txs {
                            tx.exec(part, &[], &[])?;
                        }
                        ExecutionResult::Ok
                    }
                    _ => group.execute(&cmd, params)?,
                };
                out.push(result);
            }
            if rollback {
                drop(group);
            } else {
                self.definitions = group.finish()?;
            }
            let mut pending = pending.into_iter();
            for change in changes {
                if let Some(name) = change {
                    self.detach(&name)?;
                } else if let Some(slot) = pending.next() {
                    self.entries.extend(slot.entries);
                }
            }
        }
        Ok(out)
    }
}
fn needs_temp(sql: &str) -> bool {
    Input::new(sql).is_ok_and(|s| {
        s.temp()
            || s.words.iter().enumerate().any(|(i, w)| {
                matches!(w.as_str(), "sqlite_temp_master" | "sqlite_temp_schema")
                    || w == "temp" && s.w(i + 1) == "."
            })
    })
}
