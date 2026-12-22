//! Batched SQLite 3.55.0 differential oracle execution (`.mode quote` +
//! line-mapped stderr diagnostics without interactive pipe deadlocks).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use sqlite_types::Value;

use crate::op::{SimJournalMode, apply_bindings_to_slots, render_bound_oracle_sql};

const STEP_START_MARKER: &str = "__SIM_EPOCH_START__";
const STEP_END_PREFIX: &str = "__SIM_STEP_END_";
const STEP_END_SUFFIX: &str = "__";

/// Flattened single-statement unit evaluated against SQLite 3.55.0 inside a batch epoch.
#[derive(Debug, Clone)]
pub struct OracleStep {
    /// Logical step index matching the simulation script.
    pub id: usize,
    /// SQL text executed on SQLite (`VACUUM`, DML, `SELECT`, `PRAGMA`, etc.).
    pub sql: String,
    /// Expect zero or more tabular rows vs statement status only.
    pub expects_rows: bool,
}

/// Outcome captured from SQLite 3.55.0 for one [`OracleStep`].
#[derive(Debug, Clone, PartialEq)]
pub enum OracleOutcome {
    /// Statement succeeded, returning typed `.mode quote` rows (empty for DML/DDL).
    Ok(Vec<Vec<Value>>),
    /// Statement failed in SQLite with the matched line-mapped error message.
    Err(String),
}

/// Resolves the `sqlite3` reference executable path across Windows, Linux, and macOS.
///
/// Precedence:
/// 1. `SQLITE3_BIN`
/// 2. `upstream/sqlite-build/sqlite3(.exe)`
/// 3. On macOS, Homebrew SQLite (`/opt/homebrew/opt/sqlite/bin`, `/usr/local/opt/sqlite/bin`)
/// 4. `sqlite3` on `PATH` (skipping Android SDK `platform-tools`, unwrapping Chocolatey shims)
/// 5. Platform fallbacks (`C:\msys64\ucrt64\bin\sqlite3.exe` on Windows, `/usr/bin/sqlite3` on Unix)
#[must_use]
pub fn resolve_sqlite3_bin() -> PathBuf {
    if let Ok(explicit) = std::env::var("SQLITE3_BIN")
        && !explicit.trim().is_empty()
    {
        return PathBuf::from(explicit);
    }

    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap_or_else(|_| PathBuf::from("."));
    let build_dir = root.join("upstream/sqlite-build");
    let candidates: &[&str] = if cfg!(windows) {
        &["sqlite3.exe", "sqlite3"]
    } else {
        &["sqlite3", "sqlite3.exe"]
    };
    for name in candidates {
        let candidate = build_dir.join(name);
        if candidate.is_file() {
            return candidate;
        }
    }

    #[cfg(target_os = "macos")]
    {
        let brew_dirs = [
            PathBuf::from("/opt/homebrew/opt/sqlite/bin"),
            PathBuf::from("/usr/local/opt/sqlite/bin"),
        ];
        if let Some(found) = find_sqlite3_in_paths(&brew_dirs, candidates) {
            return found;
        }
    }

    if let Some(path_var) = std::env::var_os("PATH") {
        let dirs: Vec<PathBuf> = std::env::split_paths(&path_var).collect();
        if let Some(found) = find_sqlite3_in_paths(&dirs, candidates) {
            return found;
        }
    }

    #[cfg(windows)]
    {
        let msys = PathBuf::from(r"C:\msys64\ucrt64\bin\sqlite3.exe");
        if msys.is_file() {
            return msys;
        }
    }

    #[cfg(unix)]
    {
        let usr_bin = PathBuf::from("/usr/bin/sqlite3");
        if usr_bin.is_file() {
            return usr_bin;
        }
    }

    build_dir.join(candidates[0])
}

fn is_android_sdk_path(path: &Path) -> bool {
    let lower = path.to_string_lossy().to_ascii_lowercase();
    lower.contains("android") && (lower.contains("sdk") || lower.contains("platform-tools"))
}

fn find_sqlite3_in_paths(dirs: &[PathBuf], candidates: &[&str]) -> Option<PathBuf> {
    for dir in dirs {
        for name in candidates {
            let candidate = dir.join(name);
            if is_android_sdk_path(&candidate) {
                continue;
            }
            if candidate.is_file() {
                return Some(unwrap_chocolatey_shim(candidate));
            }
        }
    }
    None
}

fn unwrap_chocolatey_shim(candidate: PathBuf) -> PathBuf {
    #[cfg(windows)]
    {
        let normalized = candidate.to_string_lossy().to_ascii_lowercase();
        if normalized.ends_with(r"\chocolatey\bin\sqlite3.exe")
            && let Some(choco_root) = candidate.parent().and_then(Path::parent)
        {
            let lib_dir = choco_root.join("lib");
            if let Some(real_exe) = find_file_recursive(&lib_dir, "sqlite3.exe", 4) {
                return real_exe;
            }
        }
    }
    candidate
}

#[cfg(windows)]
fn find_file_recursive(dir: &Path, target_name: &str, max_depth: usize) -> Option<PathBuf> {
    if max_depth == 0 {
        return None;
    }
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file()
            && path
                .file_name()
                .is_some_and(|n| n.eq_ignore_ascii_case(target_name))
        {
            return Some(path);
        }
        if path.is_dir()
            && let Some(found) = find_file_recursive(&path, target_name, max_depth - 1)
        {
            return Some(found);
        }
    }
    None
}

/// Runs `PRAGMA integrity_check;` on an external SQLite database file and asserts `"ok"`.
///
/// # Errors
/// Returns an error if `sqlite3` fails or reports any non-`"ok"` rows.
pub fn check_external_sqlite_integrity(db_path: &Path) -> Result<(), String> {
    let exe = resolve_sqlite3_bin();
    let mut cmd = Command::new(&exe);
    cmd.args(["-batch", "-noheader", "-list"])
        .arg(db_path)
        .arg("PRAGMA integrity_check;");
    prepend_msys_path(&mut cmd);

    let out = cmd
        .output()
        .map_err(|e| format!("failed to spawn {}: {e}", exe.display()))?;
    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
    if !out.status.success() {
        return Err(format!(
            "sqlite3 integrity_check exited {}: {stderr}",
            out.status
        ));
    }
    if stdout != "ok" {
        return Err(format!("sqlite3 PRAGMA integrity_check failed: {stdout}"));
    }
    Ok(())
}

/// Stateful oracle driver that renders [`crate::op::SimOp`] sequences into SQLite script epochs
/// and executes them via `.read <script>` (no Windows pipe deadlocks).
pub struct SqliteOracle {
    db_target: Option<PathBuf>,
    script_dir: PathBuf,
    journal_mode: SimJournalMode,
    auto_vacuum: sqlite_types::AutoVacuumMode,
    epoch_counter: usize,
    templates: BTreeMap<usize, (String, Vec<String>)>,
    bound_slots: BTreeMap<usize, Vec<Value>>,
}

impl SqliteOracle {
    /// Creates a new oracle driver targeting either `:memory:` (`db_target: None`)
    /// or `db_target: Some(path)` on disk.
    #[must_use]
    pub const fn new(db_target: Option<PathBuf>, script_dir: PathBuf) -> Self {
        Self::new_with_journal_mode(db_target, script_dir, SimJournalMode::Delete)
    }

    /// Creates a new oracle driver with explicit disk journal mode (`DELETE` or `WAL`).
    #[must_use]
    pub const fn new_with_journal_mode(
        db_target: Option<PathBuf>,
        script_dir: PathBuf,
        journal_mode: SimJournalMode,
    ) -> Self {
        Self {
            db_target,
            script_dir,
            journal_mode,
            auto_vacuum: sqlite_types::AutoVacuumMode::None,
            epoch_counter: 0,
            templates: BTreeMap::new(),
            bound_slots: BTreeMap::new(),
        }
    }

    /// Sets the initial `PRAGMA auto_vacuum` mode applied before `PRAGMA journal_mode` on epoch 0.
    #[must_use]
    pub const fn with_auto_vacuum(mut self, auto_vacuum: sqlite_types::AutoVacuumMode) -> Self {
        self.auto_vacuum = auto_vacuum;
        self
    }

    /// Lowers a prepared slot action into runnable SQL while mirroring slot state.
    pub fn render_bind_and_exec(
        &mut self,
        slot: usize,
        clear_before: bool,
        bindings: &[crate::op::PreparedBinding],
    ) -> Option<String> {
        let (tmpl, names) = self.templates.get(&slot)?;
        let slots = self
            .bound_slots
            .entry(slot)
            .or_insert_with(|| vec![Value::Null; names.len()]);
        if clear_before {
            slots.fill(Value::Null);
        }
        apply_bindings_to_slots(names, slots, bindings);
        Some(render_bound_oracle_sql(tmpl, names, slots))
    }

    /// Records a [`crate::op::SimOp::Prepare`] template on success.
    pub fn record_prepare(&mut self, slot: usize, sql: &str, param_names: &[String], ok: bool) {
        if ok {
            self.templates
                .insert(slot, (sql.to_owned(), param_names.to_vec()));
            self.bound_slots
                .insert(slot, vec![Value::Null; param_names.len()]);
        }
    }

    /// Executes an ordered list of SQL statements in a single SQLite subprocess,
    /// mapping `.mode quote` stdout rows and `near line L:` stderr errors back to step IDs.
    ///
    /// # Errors
    /// Returns an error if spawning `sqlite3` fails or framing markers are corrupted.
    pub fn run_epoch(
        &mut self,
        steps: &[OracleStep],
    ) -> Result<BTreeMap<usize, OracleOutcome>, String> {
        if steps.is_empty() {
            return Ok(BTreeMap::new());
        }
        std::fs::create_dir_all(&self.script_dir)
            .map_err(|e| format!("failed to create oracle script dir: {e}"))?;
        let is_initial_epoch = self.epoch_counter == 0;
        let script_path = self
            .script_dir
            .join(format!("epoch_{}.sql", self.epoch_counter));
        self.epoch_counter += 1;

        let (script, line_map) = build_epoch_script(
            steps,
            self.db_target.is_some(),
            is_initial_epoch,
            self.journal_mode,
            self.auto_vacuum,
        );
        std::fs::write(&script_path, script)
            .map_err(|e| format!("failed to write oracle script: {e}"))?;

        let exe = resolve_sqlite3_bin();
        let db_arg = self
            .db_target
            .as_deref()
            .unwrap_or_else(|| Path::new(":memory:"));
        let mut cmd = Command::new(&exe);
        cmd.arg("-batch").arg(db_arg).arg(format!(
            ".read {}",
            script_path.to_string_lossy().replace('\\', "/")
        ));
        prepend_msys_path(&mut cmd);

        let out = cmd
            .output()
            .map_err(|e| format!("failed to run {}: {e}", exe.display()))?;
        let _ = std::fs::remove_file(&script_path);

        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        parse_epoch_output(steps, &line_map, &stdout, &stderr)
    }
}

fn prepend_msys_path(cmd: &mut Command) {
    #[cfg(windows)]
    {
        let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
        if ucrt64_bin.exists() {
            let current = std::env::var_os("PATH").unwrap_or_default();
            let mut combined = std::ffi::OsString::from(ucrt64_bin.as_os_str());
            combined.push(";");
            combined.push(current);
            cmd.env("PATH", combined);
        }
    }
    #[cfg(not(windows))]
    {
        let _ = cmd;
    }
}

fn build_epoch_script(
    steps: &[OracleStep],
    is_disk: bool,
    is_initial_epoch: bool,
    journal_mode: SimJournalMode,
    auto_vacuum: sqlite_types::AutoVacuumMode,
) -> (String, BTreeMap<usize, usize>) {
    let mut script = String::new();
    let mut line_num = 1_usize;
    let mut line_to_step = BTreeMap::new();

    if is_initial_epoch || !is_disk {
        match auto_vacuum {
            sqlite_types::AutoVacuumMode::None => script.push_str("PRAGMA auto_vacuum = NONE;\n"),
            sqlite_types::AutoVacuumMode::Full => script.push_str("PRAGMA auto_vacuum = FULL;\n"),
            sqlite_types::AutoVacuumMode::Incremental => {
                script.push_str("PRAGMA auto_vacuum = INCREMENTAL;\n");
            }
            mode => {
                let _ = writeln!(script, "PRAGMA auto_vacuum = {};", mode.as_u8());
            }
        }
        script.push_str("PRAGMA legacy_alter_table = OFF;\n");
        line_num += 2;
    }
    if is_disk {
        if is_initial_epoch {
            match journal_mode {
                SimJournalMode::Delete => script.push_str("PRAGMA journal_mode = DELETE;\n"),
                SimJournalMode::Wal => script.push_str("PRAGMA journal_mode = WAL;\n"),
            }
            line_num += 1;
        }
        script.push_str("PRAGMA synchronous = FULL;\n");
        line_num += 1;
    }
    script.push_str(".bail off\n.headers off\n.mode quote\n");
    line_num += 3;
    let _ = writeln!(script, ".print {STEP_START_MARKER}");
    line_num += 1;

    for step in steps {
        // Normalize statement whitespace onto lines deterministically so `near line L:` maps 1:1.
        let normalized = normalize_single_line_sql(&step.sql);
        line_to_step.insert(line_num, step.id);
        let _ = writeln!(script, "{normalized}");
        line_num += 1;
        let _ = writeln!(
            script,
            ".print {STEP_END_PREFIX}{}{STEP_END_SUFFIX}",
            step.id
        );
        line_num += 1;
    }

    (script, line_to_step)
}

fn normalize_single_line_sql(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    for ch in sql.chars() {
        if ch == '\n' || ch == '\r' {
            out.push(' ');
        } else {
            out.push(ch);
        }
    }
    out
}

fn parse_epoch_output(
    steps: &[OracleStep],
    line_to_step: &BTreeMap<usize, usize>,
    stdout: &str,
    stderr: &str,
) -> Result<BTreeMap<usize, OracleOutcome>, String> {
    let mut errors_by_step: BTreeMap<usize, String> = BTreeMap::new();
    for raw_err in stderr.lines() {
        let trimmed = raw_err.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(line_no) = extract_stderr_line_number(trimmed)
            && let Some(&step_id) = line_to_step.get(&line_no)
        {
            errors_by_step
                .entry(step_id)
                .and_modify(|prev| {
                    prev.push_str("; ");
                    prev.push_str(trimmed);
                })
                .or_insert_with(|| trimmed.to_owned());
        }
    }

    let mut rows_by_step: BTreeMap<usize, Vec<Vec<Value>>> = BTreeMap::new();
    let mut current_rows: Vec<Vec<Value>> = Vec::new();
    let mut started = false;
    for raw_line in stdout.lines() {
        let line = raw_line.trim_end_matches('\r');
        if !started {
            if line == STEP_START_MARKER {
                started = true;
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix(STEP_END_PREFIX)
            && let Some(id_s) = rest.strip_suffix(STEP_END_SUFFIX)
            && let Ok(step_id) = id_s.parse::<usize>()
        {
            rows_by_step.insert(step_id, std::mem::take(&mut current_rows));
            continue;
        }
        if line.is_empty() {
            continue;
        }
        current_rows.push(parse_quote_row(line)?);
    }

    let mut outcomes = BTreeMap::new();
    for step in steps {
        if let Some(err) = errors_by_step.remove(&step.id) {
            outcomes.insert(step.id, OracleOutcome::Err(err));
        } else if let Some(rows) = rows_by_step.remove(&step.id) {
            outcomes.insert(step.id, OracleOutcome::Ok(rows));
        } else {
            return Err(format!(
                "missing oracle step marker for step {} (sql: {})",
                step.id, step.sql
            ));
        }
    }
    Ok(outcomes)
}

fn extract_stderr_line_number(line: &str) -> Option<usize> {
    let (_, after) = line.split_once("near line ")?;
    let digits: String = after
        .chars()
        .skip_while(|c| !c.is_ascii_digit())
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse::<usize>().ok()
}

/// Parses one line of SQLite `.mode quote` output into typed [`Value`] cells.
///
/// Handles `NULL`, integers, reals, `'...'` with `''` escapes, and `X'...'` hex blobs.
pub(crate) fn parse_quote_row(line: &str) -> Result<Vec<Value>, String> {
    let bytes = line.as_bytes();
    let mut pos = 0_usize;
    let mut vals = Vec::new();

    while pos < bytes.len() {
        let (val, next_pos) = parse_quote_field(line, bytes, pos)?;
        vals.push(val);
        pos = next_pos;
        if pos < bytes.len() {
            if bytes[pos] == b',' {
                pos += 1;
            } else {
                return Err(format!(
                    "expected ',' after quote field at byte {pos} in '{line}'"
                ));
            }
        }
    }
    Ok(vals)
}

fn parse_quote_field(line: &str, bytes: &[u8], start: usize) -> Result<(Value, usize), String> {
    if start >= bytes.len() {
        return Err("unexpected end of quote row".to_owned());
    }
    if bytes[start] == b'\'' {
        return parse_single_quoted_text(line, bytes, start);
    }
    if (bytes[start] == b'X' || bytes[start] == b'x')
        && start + 1 < bytes.len()
        && bytes[start + 1] == b'\''
    {
        return parse_hex_blob_field(line, bytes, start);
    }

    let mut end = start;
    while end < bytes.len() && bytes[end] != b',' {
        end += 1;
    }
    let token = line[start..end].trim();
    if token == "NULL" {
        return Ok((Value::Null, end));
    }
    if !token.contains(['.', 'e', 'E'])
        && let Ok(i) = token.parse::<i64>()
    {
        return Ok((Value::Integer(i), end));
    }
    if let Ok(f) = token.parse::<f64>() {
        return Ok((Value::Real(if f == 0.0 { 0.0 } else { f }), end));
    }
    Err(format!("unrecognized .mode quote token '{token}'"))
}

fn parse_single_quoted_text(
    line: &str,
    bytes: &[u8],
    start: usize,
) -> Result<(Value, usize), String> {
    let mut pos = start + 1;
    let mut out = String::new();
    while pos < bytes.len() {
        if bytes[pos] == b'\'' {
            if pos + 1 < bytes.len() && bytes[pos + 1] == b'\'' {
                out.push('\'');
                pos += 2;
                continue;
            }
            return Ok((Value::Text(out), pos + 1));
        }
        let ch = line[pos..]
            .chars()
            .next()
            .ok_or("invalid utf8 in quote field")?;
        out.push(ch);
        pos += ch.len_utf8();
    }
    Err(format!("unterminated quoted text in '{line}'"))
}

fn parse_hex_blob_field(line: &str, bytes: &[u8], start: usize) -> Result<(Value, usize), String> {
    let mut pos = start + 2;
    while pos < bytes.len() && bytes[pos] != b'\'' {
        pos += 1;
    }
    if pos >= bytes.len() {
        return Err(format!("unterminated hex blob in '{line}'"));
    }
    let hex = &line[start + 2..pos];
    if !hex.len().is_multiple_of(2) {
        return Err(format!("odd hex blob length in '{line}'"));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for pair in hex.as_bytes().as_chunks::<2>().0 {
        let hi = match pair[0] {
            b'0'..=b'9' => pair[0] - b'0',
            b'a'..=b'f' => pair[0] - b'a' + 10,
            b'A'..=b'F' => pair[0] - b'A' + 10,
            _ => return Err("invalid hex digit".to_owned()),
        };
        let lo = match pair[1] {
            b'0'..=b'9' => pair[1] - b'0',
            b'a'..=b'f' => pair[1] - b'a' + 10,
            b'A'..=b'F' => pair[1] - b'A' + 10,
            _ => return Err("invalid hex digit".to_owned()),
        };
        out.push((hi << 4) | lo);
    }
    Ok((Value::Blob(out), pos + 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_out_android_sdk_sqlite_paths() {
        let temp = std::env::temp_dir().join(format!("sim-oracle-test-{}", std::process::id()));
        let android_dir = temp.join("Android").join("sdk").join("platform-tools");
        let good_dir = temp.join("usr").join("bin");
        std::fs::create_dir_all(&android_dir).unwrap();
        std::fs::create_dir_all(&good_dir).unwrap();
        let android_bin = android_dir.join("sqlite3");
        let good_bin = good_dir.join("sqlite3");
        std::fs::write(&android_bin, b"").unwrap();
        std::fs::write(&good_bin, b"").unwrap();

        assert!(is_android_sdk_path(&android_bin));
        assert!(!is_android_sdk_path(&good_bin));
        assert_eq!(
            find_sqlite3_in_paths(&[android_dir, good_dir], &["sqlite3"]),
            Some(good_bin)
        );
        let _ = std::fs::remove_dir_all(&temp);
    }

    #[test]
    fn epoch_script_normalizes_auto_vacuum_and_legacy_alter_table() {
        let (script, _) = build_epoch_script(
            &[],
            true,
            true,
            SimJournalMode::Wal,
            sqlite_types::AutoVacuumMode::None,
        );
        assert!(script.contains("PRAGMA auto_vacuum = NONE;\n"));
        assert!(script.contains("PRAGMA legacy_alter_table = OFF;\n"));
        assert!(script.contains("PRAGMA journal_mode = WAL;\n"));
    }
}
