//! Database session management, multi-line SQL splitting, batch runner, and interactive REPL.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

use sqlite_core::__internal::{Catalog, Statement, parse_statements};
use sqlite_core::__internal::{
    DatabaseFile, FileJournalStore, JournalStore, LockableStore, MemoryJournalStore,
    MemoryPageStore, WritablePageStore,
};
use sqlite_core::{
    Database, DatabaseStats, DeferredSession, EngineError, ExecutionResult, ExecutionStats,
    PageSize, TransactionMode,
};

use crate::dot::{
    DotCommand, format_indexes, format_schema, format_stats_summary, format_tables, help_text,
    parse_dot_command,
};
use crate::format::{
    BlobMode, OutputMode, RenderOptions, format_execution_stats, format_sql_diagnostic,
};

/// Runtime display and execution configuration for `sqlite-cli`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliConfig {
    /// Custom field delimiter.
    pub separator: Option<String>,
    /// Active query output formatting mode.
    pub mode: OutputMode,
    /// Whether column headers are displayed in tabular/CSV/list modes.
    pub headers: bool,
    /// Whether per-query [`ExecutionStats`] are printed after `SELECT` results.
    pub show_stats: bool,
    /// Optional override string for rendering `NULL` in non-JSON modes.
    pub null_value: Option<String>,
    /// Format used for rendering `BLOB` values.
    pub blob_mode: BlobMode,
}

impl Default for CliConfig {
    fn default() -> Self {
        Self {
            separator: None,
            mode: OutputMode::Table,
            headers: true,
            show_stats: false,
            null_value: None,
            blob_mode: BlobMode::Hex,
        }
    }
}

impl CliConfig {
    fn render_options(&self) -> RenderOptions {
        RenderOptions {
            headers: self.headers,
            null_value: self.null_value.clone(),
            blob_mode: self.blob_mode,
        }
    }
}

/// Errors produced by `sqlite-cli` option parsing, I/O, or SQL execution.
#[derive(Debug)]
pub enum CliError {
    /// Invalid CLI arguments or dot-command syntax.
    Usage(String),
    /// Filesystem or terminal I/O error.
    Io(std::io::Error),
    /// Underlying database engine error.
    Engine(EngineError),
    /// Engine error enriched with source line/column diagnostic context.
    SqlDiagnostic(String),
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Usage(msg) | Self::SqlDiagnostic(msg) => write!(f, "Error: {msg}"),
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::Engine(err) => write!(f, "Error: {err}"),
        }
    }
}

impl std::error::Error for CliError {}

impl From<std::io::Error> for CliError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<EngineError> for CliError {
    fn from(value: EngineError) -> Self {
        Self::Engine(value)
    }
}

/// Unified database handle supporting disk-backed and `:memory:` engines.
pub enum CliDb {
    /// Persistent database file backed by [`DatabaseFile`] and [`FileJournalStore`].
    Disk(Database<DatabaseFile, FileJournalStore>),
    /// Ephemeral database backed by [`MemoryPageStore`] and [`MemoryJournalStore`].
    Memory(Database<MemoryPageStore, MemoryJournalStore>),
}

impl CliDb {
    /// Opens an existing database (or creates one unless `readonly`), or opens `:memory:`.
    ///
    /// # Errors
    /// Returns [`CliError`] if opening or creating fails, or if `--readonly` is used on `:memory:`
    /// or a non-existent file.
    pub fn open(target: Option<&Path>, readonly: bool) -> Result<Self, CliError> {
        let page_size = PageSize::new(4096).map_err(EngineError::from)?;
        match target {
            None => {
                if readonly {
                    return Err(CliError::Usage(
                        "--readonly cannot be used without a database file path".to_owned(),
                    ));
                }
                Ok(Self::Memory(Database::open_memory(page_size)?))
            }
            Some(p) if p == Path::new(":memory:") => {
                if readonly {
                    return Err(CliError::Usage(
                        "--readonly cannot be used with :memory:".to_owned(),
                    ));
                }
                Ok(Self::Memory(Database::open_memory(page_size)?))
            }
            Some(path) => {
                let db = if readonly {
                    Database::open_read_only(path)?
                } else {
                    Database::open_or_create(path, page_size)?
                };
                Ok(Self::Disk(db))
            }
        }
    }

    /// Executes a SQL script directly against the database without REPL transaction splitting.
    ///
    /// # Errors
    /// Returns [`CliError`] if execution fails.
    pub fn execute_sql<W: Write>(
        &mut self,
        sql: &str,
        config: &CliConfig,
        out: &mut W,
    ) -> Result<(), CliError> {
        match self {
            Self::Disk(db) => exec_non_tx_sql(db, sql, config, out),
            Self::Memory(db) => exec_non_tx_sql(db, sql, config, out),
        }
    }

    /// Runs an input stream of SQL statements and dot commands.
    ///
    /// # Errors
    /// Returns [`CliError`] on I/O errors or non-interactive execution/dot errors.
    pub fn run_stream<R: BufRead, W: Write, E: Write>(
        &mut self,
        reader: &mut R,
        out: &mut W,
        err: &mut E,
        config: &mut CliConfig,
        interactive: bool,
    ) -> Result<(), CliError> {
        match self {
            Self::Disk(db) => run_db_stream(db, reader, out, err, config, interactive),
            Self::Memory(db) => run_db_stream(db, reader, out, err, config, interactive),
        }
    }
}

trait CommandTarget {
    fn catalog_ref(&self) -> &Catalog;
    fn db_stats_ref(&self) -> &DatabaseStats;
    fn exec_stats_ref(&self) -> &ExecutionStats;
    fn exec_sql(&mut self, sql: &str) -> Result<Vec<ExecutionResult>, EngineError>;
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> CommandTarget for Database<S, J> {
    fn catalog_ref(&self) -> &Catalog {
        self.catalog()
    }
    fn db_stats_ref(&self) -> &DatabaseStats {
        self.stats()
    }
    fn exec_stats_ref(&self) -> &ExecutionStats {
        self.last_execution_stats()
    }
    fn exec_sql(&mut self, sql: &str) -> Result<Vec<ExecutionResult>, EngineError> {
        self.execute(sql)
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> CommandTarget
    for DeferredSession<'_, S, J>
{
    fn catalog_ref(&self) -> &Catalog {
        self.catalog()
    }
    fn db_stats_ref(&self) -> &DatabaseStats {
        self.stats()
    }
    fn exec_stats_ref(&self) -> &ExecutionStats {
        self.last_execution_stats()
    }
    fn exec_sql(&mut self, sql: &str) -> Result<Vec<ExecutionResult>, EngineError> {
        self.execute(sql)
    }
}

enum StepFlow {
    Continue,
    Quit,
    EnterTransaction(VecDeque<String>, Option<TransactionMode>),
}

fn exec_non_tx_sql<S: LockableStore + WritablePageStore, J: JournalStore, W: Write>(
    db: &mut Database<S, J>,
    sql: &str,
    config: &CliConfig,
    out: &mut W,
) -> Result<(), CliError> {
    let outcomes = db
        .execute(sql)
        .map_err(|err| CliError::SqlDiagnostic(format_sql_diagnostic(sql, &err)))?;
    render_outcomes(&outcomes, db.last_execution_stats(), config, out)?;
    Ok(())
}

fn render_outcomes<W: Write>(
    outcomes: &[ExecutionResult],
    exec_stats: &ExecutionStats,
    config: &CliConfig,
    out: &mut W,
) -> Result<(), CliError> {
    let opts = config.render_options();
    for outcome in outcomes {
        if let ExecutionResult::Query(q) = outcome {
            let rendered =
                crate::format::render_separated(q, config.mode, &opts, config.separator.as_deref());
            if !rendered.is_empty() {
                writeln!(out, "{rendered}")?;
            }
            if config.show_stats {
                writeln!(out, "{}", format_execution_stats(exec_stats))?;
            }
        }
    }
    Ok(())
}

fn run_db_stream<
    S: LockableStore + WritablePageStore,
    J: JournalStore,
    R: BufRead,
    W: Write,
    E: Write,
>(
    db: &mut Database<S, J>,
    reader: &mut R,
    out: &mut W,
    err: &mut E,
    config: &mut CliConfig,
    interactive: bool,
) -> Result<(), CliError> {
    let mut history = Vec::new();
    run_db_stream_with_history(db, reader, out, err, config, interactive, &mut history)
}

fn run_db_stream_with_history<
    S: LockableStore + WritablePageStore,
    J: JournalStore,
    R: BufRead,
    W: Write,
    E: Write,
>(
    db: &mut Database<S, J>,
    reader: &mut R,
    out: &mut W,
    err: &mut E,
    config: &mut CliConfig,
    interactive: bool,
    history: &mut Vec<String>,
) -> Result<(), CliError> {
    let mut sql_buf = String::new();
    let mut line = String::new();

    loop {
        if interactive {
            let prompt = if sql_buf.trim().is_empty() {
                "sqlite-rs> "
            } else {
                "   ...> "
            };
            write!(out, "{prompt}")?;
            out.flush()?;
        }

        line.clear();
        let bytes = reader.read_line(&mut line)?;
        if bytes == 0 {
            if !sql_buf.trim().is_empty() {
                let trailing = std::mem::take(&mut sql_buf);
                let _ = run_statements_outer(
                    db,
                    vec![trailing].into(),
                    out,
                    err,
                    config,
                    interactive,
                    history,
                )?;
            }
            break;
        }

        if sql_buf.trim().is_empty() && line.trim_start().starts_with('.') {
            let trimmed_dot = line.trim();
            if !trimmed_dot.eq_ignore_ascii_case(".history") {
                history.push(trimmed_dot.to_owned());
            }
            match run_dot_command(db, &line, out, err, config, interactive, history)? {
                StepFlow::Continue => continue,
                StepFlow::Quit => break,
                StepFlow::EnterTransaction(..) => unreachable!("dot command cannot begin tx"),
            }
        }

        sql_buf.push_str(&line);
        let ready = drain_complete_statements(&mut sql_buf);
        if ready.is_empty() {
            continue;
        }

        let mut queue: VecDeque<String> = ready.into();
        while !queue.is_empty() {
            match run_statements_outer(db, queue, out, err, config, interactive, history)? {
                StepFlow::Continue => break,
                StepFlow::Quit => return Ok(()),
                StepFlow::EnterTransaction(mut remaining, mode) => {
                    let quit = run_tx_loop(
                        db,
                        &mut remaining,
                        mode,
                        &mut sql_buf,
                        reader,
                        out,
                        err,
                        config,
                        interactive,
                        history,
                    )?;
                    if quit {
                        return Ok(());
                    }
                    queue = remaining;
                }
            }
        }
    }
    Ok(())
}

fn run_statements_outer<
    S: LockableStore + WritablePageStore,
    J: JournalStore,
    W: Write,
    E: Write,
>(
    db: &mut Database<S, J>,
    mut stmts: VecDeque<String>,
    out: &mut W,
    err: &mut E,
    config: &CliConfig,
    interactive: bool,
    history: &mut Vec<String>,
) -> Result<StepFlow, CliError> {
    while let Some(stmt_sql) = stmts.pop_front() {
        history.push(stmt_sql.clone());
        // Only intercept transaction boundaries. The connection also handles
        // namespace commands such as ATTACH outside the statement parser.
        let parsed = parse_statements(&stmt_sql).ok();
        match parsed.as_ref().and_then(|batch| batch.first()) {
            Some(Statement::Begin(mode)) => {
                return Ok(StepFlow::EnterTransaction(stmts, Some(*mode)));
            }
            Some(Statement::Savepoint { .. }) => {
                history.pop();
                stmts.push_front(stmt_sql);
                return Ok(StepFlow::EnterTransaction(stmts, None));
            }
            _ => {}
        }

        match db.execute(&stmt_sql) {
            Ok(outcomes) => render_outcomes(&outcomes, db.last_execution_stats(), config, out)?,
            Err(e) => {
                let diag = format_sql_diagnostic(&stmt_sql, &e);
                if interactive {
                    writeln!(err, "Error: {diag}")?;
                } else {
                    return Err(CliError::SqlDiagnostic(diag));
                }
            }
        }
    }
    Ok(StepFlow::Continue)
}

#[allow(clippy::too_many_arguments)]
fn run_tx_loop<
    S: LockableStore + WritablePageStore,
    J: JournalStore,
    R: BufRead,
    W: Write,
    E: Write,
>(
    db: &mut Database<S, J>,
    pending: &mut VecDeque<String>,
    mode: Option<TransactionMode>,
    sql_buf: &mut String,
    reader: &mut R,
    out: &mut W,
    err: &mut E,
    config: &mut CliConfig,
    interactive: bool,
    history: &mut Vec<String>,
) -> Result<bool, CliError> {
    let started_with_savepoint = mode.is_none();
    let mut quit_requested = false;
    let mut session = db.begin_transaction(mode.unwrap_or_default())?;
    let tx_sess = &mut session;
    let mut line = String::new();
    loop {
        while let Some(stmt_sql) = pending.pop_front() {
            history.push(stmt_sql.clone());
            if let Err(e) = exec_in_session(tx_sess, &stmt_sql, config, out) {
                let diag = format_sql_diagnostic(&stmt_sql, &e);
                if interactive {
                    writeln!(err, "Error: {diag}")
                        .map_err(|io| EngineError::Execution(io.to_string()))?;
                } else {
                    return Err(CliError::SqlDiagnostic(diag));
                }
            }
            if !tx_sess.is_active() {
                return Ok(false);
            }
            if started_with_savepoint && tx_sess.savepoint_depth() == 0 {
                session.commit()?;
                return Ok(false);
            }
        }

        if interactive {
            let prompt = if sql_buf.trim().is_empty() {
                "sqlite-rs*> "
            } else {
                "   ...> "
            };
            write!(out, "{prompt}").map_err(|io| EngineError::Execution(io.to_string()))?;
            out.flush()
                .map_err(|io| EngineError::Execution(io.to_string()))?;
        }

        line.clear();
        let bytes = reader
            .read_line(&mut line)
            .map_err(|io| EngineError::Execution(io.to_string()))?;
        if bytes == 0 {
            if !sql_buf.trim().is_empty() {
                let trailing = std::mem::take(sql_buf);
                history.push(trailing.clone());
                if let Err(e) = exec_in_session(tx_sess, &trailing, config, out) {
                    let diag = format_sql_diagnostic(&trailing, &e);
                    if interactive {
                        writeln!(err, "Error: {diag}")
                            .map_err(|io| EngineError::Execution(io.to_string()))?;
                    } else {
                        return Err(CliError::SqlDiagnostic(diag));
                    }
                }
            }
            if tx_sess.is_active() {
                let _ = tx_sess.execute("ROLLBACK;");
            }
            break;
        }

        if sql_buf.trim().is_empty() && line.trim_start().starts_with('.') {
            let trimmed_dot = line.trim();
            if !trimmed_dot.eq_ignore_ascii_case(".history") {
                history.push(trimmed_dot.to_owned());
            }
            match run_dot_in_tx(tx_sess, &line, out, err, config, interactive, history)
                .map_err(|ce| EngineError::Execution(ce.to_string()))?
            {
                StepFlow::Quit => {
                    quit_requested = true;
                    let _ = tx_sess.execute("ROLLBACK;");
                    break;
                }
                StepFlow::Continue | StepFlow::EnterTransaction(..) => continue,
            }
        }

        sql_buf.push_str(&line);
        pending.extend(drain_complete_statements(sql_buf));
    }

    Ok(quit_requested)
}

fn exec_in_session<T: CommandTarget, W: Write>(
    target: &mut T,
    sql: &str,
    config: &CliConfig,
    out: &mut W,
) -> Result<(), EngineError> {
    let outcomes = target.exec_sql(sql)?;
    render_outcomes(&outcomes, target.exec_stats_ref(), config, out)
        .map_err(|ce| EngineError::Execution(ce.to_string()))
}

fn run_dot_command<S: LockableStore + WritablePageStore, J: JournalStore, W: Write, E: Write>(
    db: &mut Database<S, J>,
    line: &str,
    out: &mut W,
    err: &mut E,
    config: &mut CliConfig,
    interactive: bool,
    history: &mut Vec<String>,
) -> Result<StepFlow, CliError> {
    match parse_dot_command(line) {
        Ok(DotCommand::Dump(pattern)) => {
            crate::transfer::dump(db, out, pattern.as_deref())?;
            Ok(StepFlow::Continue)
        }
        Ok(DotCommand::Backup(schema, path)) => {
            db.backup_schema_to_file(&schema, &path)?;
            Ok(StepFlow::Continue)
        }
        Ok(DotCommand::Import {
            path,
            table,
            mode,
            skip,
        }) => {
            crate::transfer::import(db, &path, &table, mode.as_deref(), skip, config)?;
            Ok(StepFlow::Continue)
        }
        Ok(DotCommand::Read(path)) => {
            let file = File::open(&path)?;
            let mut file_reader = BufReader::new(file);
            run_db_stream_with_history(db, &mut file_reader, out, err, config, false, history)?;
            Ok(StepFlow::Continue)
        }
        Ok(cmd) => apply_simple_dot_command(db, cmd, out, config, history),
        Err(msg) => {
            if interactive {
                writeln!(err, "Error: {msg}")?;
                Ok(StepFlow::Continue)
            } else {
                Err(CliError::Usage(msg))
            }
        }
    }
}

fn run_dot_in_tx<T: CommandTarget, W: Write, E: Write>(
    target: &mut T,
    line: &str,
    out: &mut W,
    err: &mut E,
    config: &mut CliConfig,
    interactive: bool,
    history: &[String],
) -> Result<StepFlow, CliError> {
    match parse_dot_command(line) {
        Ok(DotCommand::Read(_)) => {
            let msg = ".read cannot be used inside an open transaction".to_owned();
            if interactive {
                writeln!(err, "Error: {msg}")?;
                Ok(StepFlow::Continue)
            } else {
                Err(CliError::Usage(msg))
            }
        }
        Ok(cmd) => apply_simple_dot_command(target, cmd, out, config, history),
        Err(msg) => {
            if interactive {
                writeln!(err, "Error: {msg}")?;
                Ok(StepFlow::Continue)
            } else {
                Err(CliError::Usage(msg))
            }
        }
    }
}

fn apply_simple_dot_command<T: CommandTarget, W: Write>(
    target: &T,
    cmd: DotCommand,
    out: &mut W,
    config: &mut CliConfig,
    history: &[String],
) -> Result<StepFlow, CliError> {
    match cmd {
        DotCommand::Separator(s) => config.separator = Some(s),
        DotCommand::Dump(_) | DotCommand::Backup(..) | DotCommand::Import { .. } => {
            return Err(CliError::Usage("file command inside transaction".into()));
        }
        DotCommand::Help => writeln!(out, "{}", help_text())?,
        DotCommand::Tables(pat) => {
            let rendered = format_tables(target.catalog_ref(), pat.as_deref());
            if !rendered.is_empty() {
                writeln!(out, "{rendered}")?;
            }
        }
        DotCommand::Schema(tbl) => {
            let rendered = format_schema(target.catalog_ref(), tbl.as_deref());
            if !rendered.is_empty() {
                writeln!(out, "{rendered}")?;
            }
        }
        DotCommand::Indexes(tbl) => {
            let rendered = format_indexes(target.catalog_ref(), tbl.as_deref());
            if !rendered.is_empty() {
                writeln!(out, "{rendered}")?;
            }
        }
        DotCommand::Mode(Some(mode)) => config.mode = mode,
        DotCommand::Mode(None) => writeln!(out, "current output mode: {}", config.mode.as_str())?,
        DotCommand::Headers(flag) => config.headers = flag,
        DotCommand::NullValue(Some(val)) => config.null_value = Some(val),
        DotCommand::NullValue(None) => match &config.null_value {
            Some(val) => writeln!(out, "current nullvalue: {val}")?,
            None => writeln!(out, "current nullvalue: <default>")?,
        },
        DotCommand::BlobMode(Some(mode)) => config.blob_mode = mode,
        DotCommand::BlobMode(None) => {
            writeln!(out, "current blob mode: {}", config.blob_mode.as_str())?;
        }
        DotCommand::Stats(Some(flag)) => config.show_stats = flag,
        DotCommand::Stats(None) => {
            let rendered = format_stats_summary(
                target.catalog_ref(),
                target.db_stats_ref(),
                target.exec_stats_ref(),
            );
            writeln!(out, "{rendered}")?;
        }
        DotCommand::History => {
            for (idx, entry) in history.iter().enumerate() {
                writeln!(out, "{:>4}  {}", idx + 1, entry)?;
            }
        }
        DotCommand::Quit => return Ok(StepFlow::Quit),
        DotCommand::Read(_) => unreachable!("handled by outer dispatcher"),
    }
    Ok(StepFlow::Continue)
}

fn is_create_trigger_header(words: &[&[u8]; 3], count: usize) -> bool {
    (count == 2
        && words[0].eq_ignore_ascii_case(b"CREATE")
        && words[1].eq_ignore_ascii_case(b"TRIGGER"))
        || (count == 3
            && words[0].eq_ignore_ascii_case(b"CREATE")
            && (words[1].eq_ignore_ascii_case(b"TEMP")
                || words[1].eq_ignore_ascii_case(b"TEMPORARY"))
            && words[2].eq_ignore_ascii_case(b"TRIGGER"))
}

#[derive(Default)]
struct TriggerBodyTracker<'a> {
    is_create_trigger: bool,
    in_body: bool,
    case_depth: usize,
    header_words: [&'a [u8]; 3],
    header_word_count: usize,
}

impl<'a> TriggerBodyTracker<'a> {
    fn observe_word(&mut self, word: &'a [u8]) {
        if self.header_word_count < self.header_words.len() {
            self.header_words[self.header_word_count] = word;
            self.header_word_count += 1;
            if is_create_trigger_header(&self.header_words, self.header_word_count) {
                self.is_create_trigger = true;
            }
        }
        if !self.is_create_trigger {
            return;
        }
        if !self.in_body && word.eq_ignore_ascii_case(b"BEGIN") {
            self.in_body = true;
            self.case_depth = 0;
        } else if self.in_body && word.eq_ignore_ascii_case(b"CASE") {
            self.case_depth += 1;
        } else if self.in_body && word.eq_ignore_ascii_case(b"END") {
            if self.case_depth > 0 {
                self.case_depth -= 1;
            } else {
                self.in_body = false;
            }
        }
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Extracts complete `;`-terminated SQL statements from `buf`, leaving any trailing partial
/// statement in `buf`.
#[must_use]
pub fn drain_complete_statements(buf: &mut String) -> Vec<String> {
    let bytes = buf.as_bytes();
    let mut statements = Vec::new();
    let mut stmt_start = 0usize;
    let mut i = 0usize;
    let mut quote = None;
    let mut in_line_comment = false;
    let mut in_block_comment = false;
    let mut trigger = TriggerBodyTracker::default();

    while i < bytes.len() {
        let b = bytes[i];
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if in_block_comment {
            if b == b'*' && bytes.get(i + 1) == Some(&b'/') {
                in_block_comment = false;
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if let Some(end) = quote {
            if b == end {
                if end != b']' && bytes.get(i + 1) == Some(&end) {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`' | b'[') {
            quote = Some(if b == b'[' { b']' } else { b });
            i += 1;
        } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            in_line_comment = true;
            i += 2;
        } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            in_block_comment = true;
            i += 2;
        } else if b.is_ascii_alphabetic() || b == b'_' {
            let word_start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            trigger.observe_word(&bytes[word_start..i]);
        } else if b == b';' && !trigger.in_body {
            let chunk = buf[stmt_start..=i].trim();
            if !chunk.is_empty() && chunk != ";" {
                statements.push(chunk.to_owned());
            }
            stmt_start = i + 1;
            trigger.reset();
            i += 1;
        } else {
            i += 1;
        }
    }

    if stmt_start > 0 {
        buf.drain(..stmt_start);
    }
    statements
}
