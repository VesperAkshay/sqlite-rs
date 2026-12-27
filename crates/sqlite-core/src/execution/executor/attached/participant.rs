//! Type-erased transaction boundaries for heterogeneous pagers.
use super::super::{
    ActiveDeferredTx, Catalog, Database, DeferredSession, ExecutionResult, JournalStore,
    LockableStore, Value, WritablePageStore,
};
use super::{InputRows, Result, error};
use crate::TransactionMode;
use std::path::PathBuf;

pub(super) trait Connection: Send {
    #[cfg(not(target_arch = "wasm32"))]
    fn backup_file(&mut self, path: &std::path::Path) -> Result<()>;
    fn start(
        &mut self,
        mode: TransactionMode,
        runtime: &crate::runtime::Runtime,
        name: &str,
    ) -> Result<Box<dyn Participant + '_>>;
    fn blob(
        &mut self,
        table: &str,
        col: &str,
        row: i64,
        ro: bool,
        fk: bool,
    ) -> Result<crate::Blob<'_>>;
    fn export(&mut self, expr: &crate::sql::Expr, params: &[Value]) -> Result<ExecutionResult>;
    fn direct(&mut self, sql: &str) -> Result<Vec<ExecutionResult>>;
    fn query_only(&mut self, flag: bool);
    fn path(&self) -> Option<PathBuf>;
}
impl<S: LockableStore + WritablePageStore + Send, J: JournalStore + Send> Connection
    for Database<S, J>
{
    #[cfg(not(target_arch = "wasm32"))]
    fn backup_file(&mut self, path: &std::path::Path) -> Result<()> {
        self.backup_schema_to_file("main", path)
    }
    fn start(
        &mut self,
        mode: TransactionMode,
        runtime: &crate::runtime::Runtime,
        name: &str,
    ) -> Result<Box<dyn Participant + '_>> {
        self.runtime = runtime.clone();
        self.tx_manager.hooks.update = runtime
            .callbacks
            .as_ref()
            .and_then(|e| e.extensions.hooks.update.clone());
        self.tx_manager.hook_schema = self.tx_manager.hooks.update.as_ref().map(|_| name.into());
        session(self, mode)
    }
    fn export(&mut self, expr: &crate::sql::Expr, params: &[Value]) -> Result<ExecutionResult> {
        self.vacuum_into(None, expr, params)
    }
    fn blob(
        &mut self,
        table: &str,
        col: &str,
        row: i64,
        ro: bool,
        fk: bool,
    ) -> Result<crate::Blob<'_>> {
        self.foreign_keys_enabled = fk;
        self.open_blob("main", table, col, row, ro)
    }
    fn direct(&mut self, sql: &str) -> Result<Vec<ExecutionResult>> {
        self.local_batch(sql)
    }
    fn query_only(&mut self, flag: bool) {
        self.query_only = flag;
    }
    fn path(&self) -> Option<PathBuf> {
        self.db_path.clone()
    }
}
pub(super) fn session<S: LockableStore + WritablePageStore, J: JournalStore>(
    db: &mut Database<S, J>,
    mode: TransactionMode,
) -> Result<Box<dyn Participant + '_>> {
    let schema = &mut db.schema;
    db.tx_manager
        .with_shared_read_validated(|pager, validation| {
            schema.refresh_from_pager(pager, validation.schema_cookie)
        })?;
    let sync = db.tx_manager.sync_mode();
    let native = db
        .tx_manager
        .journal()
        .native_path()
        .and_then(|p| p.to_str()?.strip_suffix("-journal"))
        .map(PathBuf::from)
        .map(|p| {
            // SQLite's pager_delsuper compares journal names byte for byte.
            // Resolve directory aliases (notably /var on macOS) while retaining
            // the actual journal basename used by this connection.
            #[cfg(unix)]
            if let (Some(parent), Some(name)) = (p.parent(), p.file_name())
                && let Ok(dir) = parent.canonicalize()
            {
                return dir.join(name);
            }
            std::path::absolute(&p).unwrap_or(p)
        });
    #[cfg(not(target_arch = "wasm32"))]
    let native = native.filter(|_| db.attached.scratch.is_none());
    Ok(Box::new(Member {
        tx: db.begin_transaction(mode)?,
        native,
        sync: sync.sync_files(),
        extra: sync.sync_dir_after_journal_delete(),
    }))
}
struct Member<'db, S: LockableStore + WritablePageStore, J: JournalStore> {
    tx: DeferredSession<'db, S, J>,
    native: Option<PathBuf>,
    sync: bool,
    extra: bool,
}
pub(super) trait Participant {
    fn check_group(&mut self) -> bool;
    fn idle(&self) -> bool;
    fn catalog(&self) -> &Catalog;
    fn install(&mut self, triggers: Vec<crate::schema::TriggerSchema>);
    fn drain(&mut self) -> Vec<crate::sql::Statement>;
    fn action(&mut self, stmt: crate::sql::Statement) -> Result<()>;
    fn exec(
        &mut self,
        sql: &str,
        params: &[Value],
        inputs: &[InputRows],
    ) -> Result<ExecutionResult>;
    fn file(&self) -> Option<(PathBuf, bool, bool)>;
    fn prepare(&mut self, path: &str) -> Result<()>;
    fn unlink(&mut self, marker: sqlite_journal::SuperJournal, extra: bool) -> Result<()>;
    fn finish(&mut self);
    fn commit(self: Box<Self>) -> Result<()>;
}
impl<S: LockableStore + WritablePageStore, J: JournalStore> Participant for Member<'_, S, J> {
    fn install(&mut self, triggers: Vec<crate::schema::TriggerSchema>) {
        self.tx.schema.catalog.connection_triggers = triggers;
    }
    fn drain(&mut self) -> Vec<crate::sql::Statement> {
        self.tx.schema.catalog.connection_triggers.clear();
        self.tx.schema.catalog.pending_actions.take()
    }
    fn action(&mut self, stmt: crate::sql::Statement) -> Result<()> {
        self.tx.local_statements(vec![stmt], &[], &[])?;
        Ok(())
    }
    fn check_group(&mut self) -> bool {
        if let Some(ActiveDeferredTx::Write(tx)) = &mut self.tx.tx {
            tx.group_checked = true;
            tx.group_dirty()
        } else {
            false
        }
    }
    fn idle(&self) -> bool {
        matches!(self.tx.tx, Some(ActiveDeferredTx::Pending(_)))
    }
    fn catalog(&self) -> &Catalog {
        self.tx.catalog()
    }
    fn exec(
        &mut self,
        sql: &str,
        params: &[Value],
        inputs: &[InputRows],
    ) -> Result<ExecutionResult> {
        self.tx
            .local_sql(sql, params, inputs)?
            .pop()
            .ok_or_else(|| error("missing statement"))
    }
    fn file(&self) -> Option<(PathBuf, bool, bool)> {
        if self.native.is_some()
            && matches!(&self.tx.tx,Some(ActiveDeferredTx::Write(tx)) if tx.rollback_participant())
        {
            return Some((self.native.clone()?, self.sync, self.extra));
        }
        None
    }
    fn prepare(&mut self, path: &str) -> Result<()> {
        let Some(ActiveDeferredTx::Write(tx)) = &mut self.tx.tx else {
            return Err(error("expected a write transaction"));
        };
        self.tx.schema.loaded_schema_cookie = None;
        self.tx.schema.bump_generation();
        tx.prepare_group(path)?;
        Ok(())
    }
    fn unlink(&mut self, marker: sqlite_journal::SuperJournal, extra: bool) -> Result<()> {
        let Some(ActiveDeferredTx::Write(tx)) = &mut self.tx.tx else {
            return Err(error("expected a prepared write transaction"));
        };
        tx.unlink_group(marker, extra)?;
        Ok(())
    }
    fn finish(&mut self) {
        if let Some(ActiveDeferredTx::Write(mut tx)) = self.tx.tx.take() {
            tx.finish_group();
        }
    }
    fn commit(self: Box<Self>) -> Result<()> {
        self.tx.commit()
    }
}

pub(super) type Participants<'a> = Vec<Box<dyn Participant + 'a>>;
pub(super) fn commit(mut members: Participants<'_>) -> Result<()> {
    // Veto before any participant reaches its commit point.
    if let Some(hooks) = crate::runtime::extensions(|ext| Some(ext.hooks.clone())) {
        let mut writes = false;
        for tx in &mut members {
            writes |= tx.check_group();
        }
        if writes {
            hooks.before_commit()?;
        }
    }
    let mut group = vec![];
    let mut files = vec![];
    let mut independent = vec![];
    let mut sync = false;
    let mut extra = false;
    for tx in members {
        if let Some((file, s, e)) = tx.file() {
            files.push(file);
            sync |= s;
            extra |= e;
            group.push(tx);
        } else {
            independent.push(tx);
        }
    }
    if group.len() < 2 {
        for tx in group.into_iter().chain(independent) {
            tx.commit()?;
        }
        return Ok(());
    }
    let mut random = [0; 4];
    crate::runtime::hooks(|h| h.fill_random_bytes(&mut random));
    let marker = sqlite_journal::SuperJournal::create(&files, u32::from_ne_bytes(random), sync)
        .map_err(|e| error(e.to_string()))?;
    for tx in &mut group {
        tx.prepare(marker.name())?;
    }
    // No child lock can be released before the common commit point.
    group[0].unlink(marker, extra)?;
    for tx in &mut group {
        tx.finish();
    }
    for tx in independent {
        tx.commit()?;
    }
    Ok(())
}
