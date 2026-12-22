//! Declarative `.sqltest` differential runner for `sqlite-core`.
//!
//! Discovers and sorts `crates/sqlite-core/tests/sqltest/*.sqltest`, runs each
//! file on fresh temporary disk-backed databases in both `DELETE` and `WAL`
//! journal modes, validates `sqlite-rs` against expected output and
//! `PRAGMA integrity_check == "ok"`, and cross-checks against an external
//! SQLite oracle (`sqlite3` CLI or `python3` stdlib `sqlite3`).

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::{Database, ExecutionResult, Value};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Temporary directory that removes itself (and all DB/WAL/SHM/journal files) on drop.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Result<Self, String> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| format!("system clock error: {e}"))?
            .as_nanos();
        let pid = std::process::id();
        let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("sqlite_rs_sqltest_{label}_{pid}_{nanos}_{seq}"));
        std::fs::create_dir_all(&path)
            .map_err(|e| format!("failed to create temp dir {}: {e}", path.display()))?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NamedSqlBlock {
    name: String,
    sql: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Expectation {
    Rows(Vec<String>),
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SqlTestCase {
    name: String,
    sql: String,
    expectation: Expectation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SqlTestFile {
    setups: Vec<NamedSqlBlock>,
    tests: Vec<SqlTestCase>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JournalMode {
    Delete,
    Wal,
}

impl JournalMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Delete => "DELETE",
            Self::Wal => "WAL",
        }
    }

    fn pragma_sql(self) -> &'static str {
        match self {
            Self::Delete => "PRAGMA journal_mode = DELETE;",
            Self::Wal => "PRAGMA journal_mode = WAL;",
        }
    }
}

#[derive(Debug, Clone)]
enum Oracle {
    SqliteCli { path: PathBuf, version: String },
    PythonSqlite { python: PathBuf, version: String },
    None,
}

impl Oracle {
    fn describe(&self) -> String {
        match self {
            Self::SqliteCli { path, version } => {
                format!("sqlite3 CLI {} ({version})", path.display())
            }
            Self::PythonSqlite { python, version } => {
                format!(
                    "python3 sqlite3 module via {} (SQLite {version})",
                    python.display()
                )
            }
            Self::None => {
                "none (validating sqlite-rs expectations and integrity_check only)".to_string()
            }
        }
    }

    fn version_tuple(&self) -> Option<(u32, u32, u32)> {
        let ver = match self {
            Self::SqliteCli { version, .. } | Self::PythonSqlite { version, .. } => version,
            Self::None => return None,
        };
        parse_sqlite_version(ver)
    }

    fn run_sql(&self, db_path: &Path, sql: &str) -> Option<Result<Vec<String>, String>> {
        match self {
            Self::SqliteCli { path, .. } => Some(run_sqlite_cli(path, db_path, sql)),
            Self::PythonSqlite { python, .. } => Some(run_python_sqlite(python, db_path, sql)),
            Self::None => None,
        }
    }
}

fn resolve_oracle() -> Oracle {
    if let Some(cli) = find_sqlite_cli()
        && let Ok(out) = Command::new(&cli).arg("--version").output()
        && out.status.success()
    {
        let version = String::from_utf8_lossy(&out.stdout).trim().to_string();
        return Oracle::SqliteCli { path: cli, version };
    }

    let python_candidates: &[&str] = if cfg!(windows) {
        &["python3", "python"]
    } else {
        &["python3"]
    };

    for candidate in python_candidates {
        if let Ok(out) = Command::new(candidate)
            .args(["-c", "import sqlite3; print(sqlite3.sqlite_version)"])
            .output()
            && out.status.success()
        {
            let version = String::from_utf8_lossy(&out.stdout).trim().to_string();
            return Oracle::PythonSqlite {
                python: PathBuf::from(candidate),
                version,
            };
        }
    }

    Oracle::None
}

fn parse_sqlite_version(raw: &str) -> Option<(u32, u32, u32)> {
    let token = raw.split_whitespace().next()?;
    let mut parts = token.split('.');
    let major: u32 = parts.next()?.parse().ok()?;
    let minor: u32 = parts.next().unwrap_or("0").parse().ok()?;
    let patch: u32 = parts.next().unwrap_or("0").parse().ok()?;
    Some((major, minor, patch))
}

fn is_android_sdk_path(path: &Path) -> bool {
    let lower = path.to_string_lossy().to_ascii_lowercase();
    lower.contains("android") && (lower.contains("sdk") || lower.contains("platform-tools"))
}

fn find_sqlite_cli_in_paths(dirs: &[PathBuf], exe_name: &str) -> Option<PathBuf> {
    for dir in dirs {
        let candidate = dir.join(exe_name);
        if is_android_sdk_path(&candidate) {
            continue;
        }
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn oracle_required() -> bool {
    let is_ci =
        std::env::var("CI").is_ok_and(|v| v.eq_ignore_ascii_case("true") || v.trim() == "1");
    let explicit = std::env::var("SQLITE_RS_REQUIRE_ORACLE")
        .is_ok_and(|v| v.eq_ignore_ascii_case("true") || v.trim() == "1");
    is_ci || explicit
}

fn should_skip_oracle_mismatch(
    oracle_ver: Option<(u32, u32, u32)>,
    test_name: &str,
    sql: &str,
) -> Option<&'static str> {
    let ver = oracle_ver?;
    if ver < (3, 44, 0) {
        let lower = sql.to_ascii_lowercase();
        if lower.contains("concat(")
            || lower.contains("concat_ws(")
            || sql.contains("%e")
            || sql.contains("%F")
            || sql.contains("%I")
            || sql.contains("%k")
            || sql.contains("%l")
            || sql.contains("%p")
            || sql.contains("%P")
            || sql.contains("%R")
            || sql.contains("%T")
            || sql.contains("%u")
        {
            return Some("pre-3.44.0 oracle");
        }
    }
    if ver < (3, 46, 0) {
        return Some("pre-3.46.0 oracle");
    }
    if ver < (3, 49, 0) && test_name == "iif_two_arg_and_multi_branch" {
        return Some("pre-3.49.0 oracle (2-arg/multi-branch iif)");
    }
    if ver < (3, 50, 2) && test_name == "concat_ws_skips_null_keeps_empty" {
        return Some("pre-3.50.2 oracle (concat_ws empty-string bug)");
    }
    if ver < (3, 54, 0) && test_name == "strftime-subsecond-rounding" {
        return Some("pre-3.54.0 oracle (strftime %f sub-ms truncation)");
    }
    None
}

fn find_sqlite_cli() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("SQLITE3_BIN")
        && !explicit.trim().is_empty()
    {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            return Some(path);
        }
    }

    let exe_name = if cfg!(windows) {
        "sqlite3.exe"
    } else {
        "sqlite3"
    };

    #[cfg(target_os = "macos")]
    {
        let brew_dirs = [
            PathBuf::from("/opt/homebrew/opt/sqlite/bin"),
            PathBuf::from("/usr/local/opt/sqlite/bin"),
        ];
        if let Some(found) = find_sqlite_cli_in_paths(&brew_dirs, exe_name) {
            return Some(found);
        }
    }

    if let Some(path_var) = std::env::var_os("PATH") {
        let dirs: Vec<PathBuf> = std::env::split_paths(&path_var).collect();
        if let Some(found) = find_sqlite_cli_in_paths(&dirs, exe_name) {
            return Some(found);
        }
    }

    #[cfg(windows)]
    {
        let msys = PathBuf::from(r"C:\msys64\ucrt64\bin\sqlite3.exe");
        if msys.is_file() {
            return Some(msys);
        }
    }

    #[cfg(not(windows))]
    {
        let std_dirs = [PathBuf::from("/usr/bin"), PathBuf::from("/usr/local/bin")];
        if let Some(found) = find_sqlite_cli_in_paths(&std_dirs, exe_name) {
            return Some(found);
        }
    }

    None
}

fn run_sqlite_cli(cli: &Path, db_path: &Path, sql: &str) -> Result<Vec<String>, String> {
    use std::io::Write as _;
    use std::process::Stdio;

    const BOUNDARY: &str = "__SQLTEST_STMT_BOUNDARY__";

    let batches = group_sql_batches(sql);
    if batches.is_empty() {
        return Ok(Vec::new());
    }

    let mut script = String::from(".bail on\nPRAGMA legacy_alter_table = OFF;\n");
    for (idx, stmt) in batches.iter().enumerate() {
        if idx > 0 {
            script.push_str(".print ");
            script.push_str(BOUNDARY);
            script.push('\n');
        }
        script.push_str(stmt);
        script.push('\n');
    }

    let mut cmd = Command::new(cli);
    cmd.args([
        "-batch",
        "-noheader",
        "-list",
        "-separator",
        "|",
        "-nullvalue",
        "NULL",
    ])
    .arg(db_path)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed to spawn {}: {e}", cli.display()))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(script.as_bytes())
            .map_err(|e| format!("failed to write UTF-8 SQL to {}: {e}", cli.display()))?;
    }
    let output = child
        .wait_with_output()
        .map_err(|e| format!("failed to wait for {}: {e}", cli.display()))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(if stderr.is_empty() {
            format!("sqlite3 exited with status {}", output.status)
        } else {
            stderr
        });
    }

    let stdout = String::from_utf8_lossy(&output.stdout).replace("\r\n", "\n");
    let last_output = if batches.len() > 1 {
        let marker = format!("{BOUNDARY}\n");
        stdout
            .rsplit_once(&marker)
            .map_or(stdout.as_str(), |(_, tail)| tail)
    } else {
        stdout.as_str()
    };

    Ok(split_output_lines(last_output))
}

const PYTHON_ORACLE_SCRIPT: &str = r#"
import json
import sqlite3
import sys

db_path = sys.argv[1]
stmts = json.loads(sys.stdin.read())

def fmt(v):
    if v is None:
        return "NULL"
    if isinstance(v, (bytes, bytearray)):
        return "X'" + bytes(v).hex().upper() + "'"
    if isinstance(v, float):
        return str(v)
    return str(v)

conn = sqlite3.connect(db_path, isolation_level=None)
try:
    cur = conn.cursor()
    last_rows = []
    for stmt in stmts:
        cur.execute(stmt)
        if cur.description is not None:
            last_rows = ["|".join(fmt(c) for c in row) for row in cur.fetchall()]
        else:
            last_rows = []
    print(json.dumps({"ok": True, "rows": last_rows}))
except sqlite3.Error as exc:
    print(json.dumps({"ok": False, "error": str(exc)}))
finally:
    conn.close()
"#;

fn run_python_sqlite(python: &Path, db_path: &Path, sql: &str) -> Result<Vec<String>, String> {
    let stmts = split_sql_statements(sql);
    let payload = encode_json_string_array(&stmts);

    let mut child = Command::new(python)
        .args(["-c", PYTHON_ORACLE_SCRIPT, &db_path.to_string_lossy()])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| format!("failed to spawn {}: {e}", python.display()))?;

    if let Some(mut stdin) = child.stdin.take() {
        use std::io::Write as _;
        stdin
            .write_all(payload.as_bytes())
            .map_err(|e| format!("failed to write stdin to python oracle: {e}"))?;
    }

    let output = child
        .wait_with_output()
        .map_err(|e| format!("failed waiting on python oracle: {e}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(format!("python oracle process failed: {stderr}"));
    }

    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    parse_python_oracle_response(&stdout)
}

fn encode_json_string_array(items: &[String]) -> String {
    let mut out = String::from("[");
    for (idx, item) in items.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push('"');
        for ch in item.chars() {
            match ch {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c if (c as u32) < 0x20 => {
                    let _ = write!(out, "\\u{:04x}", c as u32);
                }
                c => out.push(c),
            }
        }
        out.push('"');
    }
    out.push(']');
    out
}

fn parse_python_oracle_response(raw: &str) -> Result<Vec<String>, String> {
    let trimmed = raw.trim();
    if trimmed.contains("\"ok\": true") || trimmed.contains("\"ok\":true") {
        let key_idx = trimmed
            .find("\"rows\"")
            .ok_or_else(|| format!("malformed python oracle output: {trimmed}"))?;
        let after_key = &trimmed[key_idx + "\"rows\"".len()..];
        let arr_start = after_key
            .find('[')
            .ok_or_else(|| format!("malformed python oracle rows array: {trimmed}"))?;
        let (items, _) = parse_json_string_array(&after_key[arr_start..])?;
        Ok(items)
    } else if let Some(key_idx) = trimmed.find("\"error\"") {
        let after_key = &trimmed[key_idx + "\"error\"".len()..];
        let colon = after_key
            .find(':')
            .ok_or_else(|| format!("malformed python oracle error: {trimmed}"))?;
        let rest = after_key[colon + 1..].trim_start();
        let (msg, _) = parse_json_string(rest)?;
        Err(msg)
    } else {
        Err(format!("unexpected python oracle output: {trimmed}"))
    }
}

fn parse_json_string_array(input: &str) -> Result<(Vec<String>, usize), String> {
    let mut chars = input.char_indices().peekable();
    match chars.next() {
        Some((_, '[')) => {}
        _ => return Err(format!("expected '[' in JSON array: {input}")),
    }

    let mut out = Vec::new();
    loop {
        while let Some(&(_, ch)) = chars.peek() {
            if ch.is_whitespace() {
                chars.next();
            } else {
                break;
            }
        }
        match chars.peek() {
            Some(&(idx, ']')) => return Ok((out, idx + 1)),
            Some(&(idx, '"')) => {
                let (s, consumed) = parse_json_string(&input[idx..])?;
                out.push(s);
                while let Some(&(next_idx, _)) = chars.peek() {
                    if next_idx < idx + consumed {
                        chars.next();
                    } else {
                        break;
                    }
                }
            }
            other => return Err(format!("unexpected token in JSON array: {other:?}")),
        }

        while let Some(&(_, ch)) = chars.peek() {
            if ch.is_whitespace() {
                chars.next();
            } else {
                break;
            }
        }
        match chars.peek() {
            Some(&(_, ',')) => {
                chars.next();
            }
            Some(&(idx, ']')) => return Ok((out, idx + 1)),
            other => return Err(format!("expected ',' or ']' in JSON array: {other:?}")),
        }
    }
}

fn parse_json_string(input: &str) -> Result<(String, usize), String> {
    let mut iter = input.char_indices();
    match iter.next() {
        Some((_, '"')) => {}
        _ => return Err(format!("expected '\"' in JSON string: {input}")),
    }

    let mut out = String::new();
    while let Some((idx, ch)) = iter.next() {
        match ch {
            '"' => return Ok((out, idx + 1)),
            '\\' => match iter.next() {
                Some((_, '"')) => out.push('"'),
                Some((_, '\\')) => out.push('\\'),
                Some((_, '/')) => out.push('/'),
                Some((_, 'n')) => out.push('\n'),
                Some((_, 'r')) => out.push('\r'),
                Some((_, 't')) => out.push('\t'),
                Some((_, 'b')) => out.push('\u{0008}'),
                Some((_, 'f')) => out.push('\u{000C}'),
                Some((_, 'u')) => {
                    let mut hex = String::with_capacity(4);
                    for _ in 0..4 {
                        let (_, h) = iter
                            .next()
                            .ok_or_else(|| "truncated \\u escape in JSON string".to_string())?;
                        hex.push(h);
                    }
                    let code = u32::from_str_radix(&hex, 16)
                        .map_err(|e| format!("invalid \\u escape '{hex}': {e}"))?;
                    let decoded = char::from_u32(code)
                        .ok_or_else(|| format!("invalid unicode scalar 0x{code:x}"))?;
                    out.push(decoded);
                }
                Some((_, other)) => out.push(other),
                None => return Err("unterminated escape in JSON string".to_string()),
            },
            c => out.push(c),
        }
    }
    Err("unterminated JSON string".to_string())
}

fn split_output_lines(raw: &str) -> Vec<String> {
    if raw.is_empty() {
        return Vec::new();
    }
    raw.split('\n')
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn format_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Integer(i) => i.to_string(),
        Value::Real(r) => sqlite_core::__internal::format_sqlite_real(*r),
        Value::Text(s) => s.clone(),
        Value::Blob(bytes) => {
            let mut out = String::with_capacity(bytes.len() * 2 + 3);
            out.push_str("X'");
            for byte in bytes {
                let _ = write!(out, "{byte:02X}");
            }
            out.push('\'');
            out
        }
    }
}

fn format_rows(rows: &[Vec<Value>]) -> Vec<String> {
    rows.iter()
        .map(|row| row.iter().map(format_value).collect::<Vec<_>>().join("|"))
        .collect()
}

fn group_sql_batches(sql: &str) -> Vec<String> {
    let statements = split_sql_statements(sql);
    let mut batches = Vec::new();
    let mut i = 0;
    while i < statements.len() {
        let first_word = statements[i]
            .split_whitespace()
            .next()
            .unwrap_or("")
            .trim_end_matches(';');
        if first_word.eq_ignore_ascii_case("BEGIN") || first_word.eq_ignore_ascii_case("SAVEPOINT")
        {
            let mut batch = vec![statements[i].clone()];
            i += 1;
            while i < statements.len() {
                let w = statements[i]
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .trim_end_matches(';');
                batch.push(statements[i].clone());
                i += 1;
                let is_rollback_tx = w.eq_ignore_ascii_case("ROLLBACK")
                    && !batch
                        .last()
                        .is_some_and(|s| s.to_ascii_uppercase().contains(" TO "));
                let closes_savepoint = first_word.eq_ignore_ascii_case("SAVEPOINT")
                    && w.eq_ignore_ascii_case("RELEASE");
                if w.eq_ignore_ascii_case("COMMIT")
                    || w.eq_ignore_ascii_case("END")
                    || is_rollback_tx
                    || closes_savepoint
                {
                    break;
                }
            }
            batches.push(batch.join("\n"));
        } else {
            batches.push(statements[i].clone());
            i += 1;
        }
    }
    batches
}

fn execute_on_sqlite_rs(
    db: &mut Database<
        sqlite_core::__internal::DatabaseFile,
        sqlite_core::__internal::FileJournalStore,
    >,
    sql: &str,
) -> Result<Vec<String>, String> {
    let batches = group_sql_batches(sql);
    let mut last_rows = Vec::new();
    for exec_sql in batches {
        let results = db.execute(&exec_sql).map_err(|e| e.to_string())?;
        if let Some(last) = results.last() {
            last_rows = match last {
                ExecutionResult::Query(q) => format_rows(&q.rows),
                ExecutionResult::RowsAffected(_) | ExecutionResult::Ok => Vec::new(),
            };
        } else {
            last_rows = Vec::new();
        }
    }
    Ok(last_rows)
}

/// Splits SQL text into executable statements on `;` outside quotes, identifiers, and comments.
#[allow(clippy::too_many_lines)]
fn split_sql_statements(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut has_code = false;
    let mut trigger_depth: usize = 0;
    let mut saw_create = false;
    let mut is_trigger = false;

    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
                has_code = true;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                has_code = true;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'`' => {
                has_code = true;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'`' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'[' => {
                has_code = true;
                i += 1;
                while i < bytes.len() && bytes[i] != b']' {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
            }
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b';' if trigger_depth == 0 => {
                if has_code {
                    let stmt = sql[start..=i].trim();
                    if !stmt.is_empty() {
                        statements.push(stmt.to_string());
                    }
                }
                i += 1;
                start = i;
                has_code = false;
                saw_create = false;
                is_trigger = false;
            }
            b';' => {
                i += 1;
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                has_code = true;
                let wstart = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &sql[wstart..i];
                if word.eq_ignore_ascii_case("CREATE") {
                    saw_create = true;
                } else if saw_create && word.eq_ignore_ascii_case("TRIGGER") {
                    is_trigger = true;
                } else if is_trigger && word.eq_ignore_ascii_case("BEGIN") {
                    trigger_depth += 1;
                } else if is_trigger && trigger_depth > 0 && word.eq_ignore_ascii_case("END") {
                    trigger_depth -= 1;
                }
            }
            c if !c.is_ascii_whitespace() => {
                has_code = true;
                i += 1;
            }
            _ => {
                i += 1;
            }
        }
    }

    if has_code {
        let stmt = sql[start..].trim();
        if !stmt.is_empty() {
            statements.push(stmt.to_string());
        }
    }

    statements
}

fn skip_ws_and_comments(input: &str, mut pos: usize) -> usize {
    let bytes = input.as_bytes();
    while pos < bytes.len() {
        let b = bytes[pos];
        if b.is_ascii_whitespace() {
            pos += 1;
        } else if b == b'#' {
            while pos < bytes.len() && bytes[pos] != b'\n' {
                pos += 1;
            }
        } else if b == b'-' && pos + 1 < bytes.len() && bytes[pos + 1] == b'-' {
            pos += 2;
            while pos < bytes.len() && bytes[pos] != b'\n' {
                pos += 1;
            }
        } else {
            break;
        }
    }
    pos
}

fn read_ident(input: &str, start: usize) -> Result<(String, usize), String> {
    let bytes = input.as_bytes();
    let mut pos = start;
    while pos < bytes.len() && !bytes[pos].is_ascii_whitespace() && bytes[pos] != b'{' {
        pos += 1;
    }
    if pos == start {
        return Err(format!("expected identifier at byte offset {start}"));
    }
    Ok((input[start..pos].to_string(), pos))
}

fn read_braced_block(
    input: &str,
    open_idx: usize,
    sql_aware: bool,
) -> Result<(String, usize), String> {
    let bytes = input.as_bytes();
    if bytes.get(open_idx) != Some(&b'{') {
        return Err(format!("expected '{{' at byte offset {open_idx}"));
    }

    let mut depth = 1usize;
    let mut i = open_idx + 1;
    while i < bytes.len() {
        let b = bytes[i];
        if sql_aware {
            match b {
                b'\'' => {
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'\'' {
                            if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                                i += 2;
                                continue;
                            }
                            i += 1;
                            break;
                        }
                        i += 1;
                    }
                    continue;
                }
                b'"' => {
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'"' {
                            if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                                i += 2;
                                continue;
                            }
                            i += 1;
                            break;
                        }
                        i += 1;
                    }
                    continue;
                }
                b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                    i += 2;
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                    continue;
                }
                b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                    i += 2;
                    while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                        i += 1;
                    }
                    i = (i + 2).min(bytes.len());
                    continue;
                }
                _ => {}
            }
        }

        if b == b'{' {
            depth += 1;
        } else if b == b'}' {
            depth -= 1;
            if depth == 0 {
                return Ok((input[open_idx + 1..i].to_string(), i + 1));
            }
        }
        i += 1;
    }

    Err(format!("unclosed '{{' starting at byte offset {open_idx}"))
}

fn read_expect_block(input: &str, open_idx: usize) -> Result<(String, usize), String> {
    let bytes = input.as_bytes();
    if bytes.get(open_idx) != Some(&b'{') {
        return Err(format!("expected '{{' at byte offset {open_idx}"));
    }

    let rest = &input[open_idx + 1..];
    if let Some(newline_rel) = rest.find('\n') {
        let first_line = &rest[..newline_rel];
        if let Some(close_rel) = first_line.find('}') {
            let content = first_line[..close_rel].to_string();
            return Ok((content, open_idx + 1 + close_rel + 1));
        }
        let mut cursor = open_idx + 1 + newline_rel + 1;
        while cursor <= input.len() {
            let line_end = input[cursor..]
                .find('\n')
                .map_or(input.len(), |rel| cursor + rel);
            let line = &input[cursor..line_end];
            if let Some(ws_len) = line.bytes().position(|b| !b.is_ascii_whitespace())
                && line[ws_len..].trim_end() == "}"
            {
                let close_idx = cursor + ws_len;
                let content = input[open_idx + 1..cursor].to_string();
                return Ok((content, close_idx + 1));
            }
            if line_end == input.len() {
                break;
            }
            cursor = line_end + 1;
        }
        Err(format!(
            "unclosed 'expect {{' starting at byte offset {open_idx}"
        ))
    } else if let Some(close_rel) = rest.find('}') {
        let content = rest[..close_rel].to_string();
        Ok((content, open_idx + 1 + close_rel + 1))
    } else {
        Err(format!(
            "unclosed 'expect {{' starting at byte offset {open_idx}"
        ))
    }
}

fn parse_sqltest(input: &str) -> Result<SqlTestFile, String> {
    let mut setups = Vec::new();
    let mut tests = Vec::new();
    let mut pos = 0usize;

    loop {
        pos = skip_ws_and_comments(input, pos);
        if pos >= input.len() {
            break;
        }

        let (keyword, after_kw) = read_ident(input, pos)?;
        pos = skip_ws_and_comments(input, after_kw);

        match keyword.as_str() {
            "setup" => {
                let (name, after_name) = read_ident(input, pos)?;
                pos = skip_ws_and_comments(input, after_name);
                let (sql, after_block) = read_braced_block(input, pos, true)?;
                setups.push(NamedSqlBlock {
                    name,
                    sql: sql.trim().to_string(),
                });
                pos = after_block;
            }
            "test" => {
                let (name, after_name) = read_ident(input, pos)?;
                pos = skip_ws_and_comments(input, after_name);
                let (sql, after_sql) = read_braced_block(input, pos, true)?;
                pos = skip_ws_and_comments(input, after_sql);

                let (expect_kw, after_expect) = read_ident(input, pos)?;
                if expect_kw != "expect" {
                    return Err(format!(
                        "test '{name}': expected 'expect' keyword at byte offset {pos}, found '{expect_kw}'"
                    ));
                }
                pos = skip_ws_and_comments(input, after_expect);

                let expectation = if input.as_bytes().get(pos) == Some(&b'{') {
                    let (body, after_body) = read_expect_block(input, pos)?;
                    pos = after_body;
                    let lines = body
                        .lines()
                        .filter(|line| !line.trim().is_empty())
                        .map(|line| {
                            let stripped = line.strip_prefix("    ").unwrap_or(line);
                            stripped.strip_suffix('\r').unwrap_or(stripped).to_owned()
                        })
                        .collect();
                    Expectation::Rows(lines)
                } else {
                    let (mode_kw, after_mode) = read_ident(input, pos)?;
                    if mode_kw != "error" {
                        return Err(format!(
                            "test '{name}': expected '{{' or 'error' after 'expect' at byte offset {pos}, found '{mode_kw}'"
                        ));
                    }
                    pos = after_mode;
                    Expectation::Error
                };

                tests.push(SqlTestCase {
                    name,
                    sql: sql.trim().to_string(),
                    expectation,
                });
            }
            other => {
                return Err(format!(
                    "unexpected directive '{other}' at byte offset {pos}; expected 'setup' or 'test'"
                ));
            }
        }
    }

    Ok(SqlTestFile { setups, tests })
}

fn discover_sqltest_files(dir: &Path) -> Result<Vec<PathBuf>, String> {
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    let entries =
        std::fs::read_dir(dir).map_err(|e| format!("failed to read {}: {e}", dir.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("failed to read dir entry: {e}"))?;
        let path = entry.path();
        if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("sqltest") {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

fn format_diagnostic(
    file: &Path,
    test_name: &str,
    mode: JournalMode,
    sql: &str,
    expected: &str,
    rust_out: &str,
    oracle_out: Option<&str>,
) -> String {
    let mut msg = String::new();
    let _ = writeln!(msg, "=== SQLTEST FAILURE ===");
    let _ = writeln!(msg, "file:         {}", file.display());
    let _ = writeln!(msg, "test:         {test_name}");
    let _ = writeln!(msg, "journal_mode: {}", mode.as_str());
    let _ = writeln!(msg, "sql:\n{sql}");
    let _ = writeln!(msg, "expected:\n{expected}");
    let _ = writeln!(msg, "sqlite-rs:\n{rust_out}");
    if let Some(oracle) = oracle_out {
        let _ = writeln!(msg, "oracle:\n{oracle}");
    }
    msg
}

#[allow(clippy::too_many_lines)]
fn run_sqltest_file(
    file: &Path,
    parsed: &SqlTestFile,
    mode: JournalMode,
    oracle: &Oracle,
) -> Vec<String> {
    let mut failures = Vec::new();
    let stem = file
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("unknown");
    let label = format!("{stem}_{}", mode.as_str().to_ascii_lowercase());

    let temp = match TempDir::new(&label) {
        Ok(t) => t,
        Err(e) => {
            failures.push(format_diagnostic(
                file,
                "<tempdir>",
                mode,
                "",
                "temp dir created",
                &e,
                None,
            ));
            return failures;
        }
    };

    let rust_db_path = temp.path().join("rust.db");
    let oracle_db_path = temp.path().join("oracle.db");

    let mut rust_db = match Database::create(
        &rust_db_path,
        sqlite_core::PageSize::new(4096).expect("valid page size"),
    ) {
        Ok(db) => db,
        Err(e) => {
            failures.push(format_diagnostic(
                file,
                "<open>",
                mode,
                "",
                "database opened",
                &e.to_string(),
                None,
            ));
            return failures;
        }
    };

    if let Err(e) = execute_on_sqlite_rs(&mut rust_db, mode.pragma_sql()) {
        failures.push(format_diagnostic(
            file,
            "<journal_mode>",
            mode,
            mode.pragma_sql(),
            mode.as_str(),
            &e,
            None,
        ));
        return failures;
    }

    if let Some(Err(e)) = oracle.run_sql(&oracle_db_path, mode.pragma_sql()) {
        failures.push(format_diagnostic(
            file,
            "<oracle_journal_mode>",
            mode,
            mode.pragma_sql(),
            mode.as_str(),
            "(skipped)",
            Some(&e),
        ));
        return failures;
    }

    for setup in &parsed.setups {
        let rust_res = execute_on_sqlite_rs(&mut rust_db, &setup.sql);
        let oracle_res = oracle.run_sql(&oracle_db_path, &setup.sql);
        if let Err(e) = &rust_res {
            let oracle_str = oracle_res.as_ref().map(|r| format!("{r:?}"));
            failures.push(format_diagnostic(
                file,
                &format!("setup::{}", setup.name),
                mode,
                &setup.sql,
                "Ok",
                &format!("Err({e})"),
                oracle_str.as_deref(),
            ));
            return failures;
        }
        if let Some(Err(e)) = oracle_res {
            failures.push(format_diagnostic(
                file,
                &format!("setup::{}", setup.name),
                mode,
                &setup.sql,
                "Ok",
                "Ok",
                Some(&format!("Err({e})")),
            ));
            return failures;
        }
    }

    for case in &parsed.tests {
        let rust_res = execute_on_sqlite_rs(&mut rust_db, &case.sql);
        let oracle_res = oracle.run_sql(&oracle_db_path, &case.sql);

        match &case.expectation {
            Expectation::Rows(expected_lines) => {
                let rust_ok = match &rust_res {
                    Ok(rows) => rows == expected_lines,
                    Err(_) => false,
                };
                let oracle_ok = match &oracle_res {
                    Some(Ok(rows)) => rows == expected_lines,
                    Some(Err(_)) => false,
                    None => true,
                };
                if !rust_ok || !oracle_ok {
                    if rust_ok
                        && let Some(reason) = should_skip_oracle_mismatch(
                            oracle.version_tuple(),
                            &case.name,
                            &case.sql,
                        )
                    {
                        let oracle_note = match &oracle_res {
                            Some(Ok(rows)) => rows.join(" | "),
                            Some(Err(e)) => format!("ERROR: {e}"),
                            None => String::new(),
                        };
                        if oracle_required() {
                            failures.push(format_diagnostic(
                                file,
                                &case.name,
                                mode,
                                &case.sql,
                                &format!(
                                    "no oracle-version-skip allowed in CI/strict mode ({reason})"
                                ),
                                "matched expect",
                                Some(&oracle_note),
                            ));
                        } else {
                            eprintln!(
                                "[sqltest_runner] oracle-version-skip {file}::{name} ({mode:?}, {reason}): sqlite-rs matched expect, legacy oracle returned `{oracle_note}`",
                                file = file.display(),
                                name = case.name,
                            );
                        }
                        continue;
                    }
                    let expected_str = if expected_lines.is_empty() {
                        "<0 rows>".to_string()
                    } else {
                        expected_lines.join("\n")
                    };
                    let rust_str = match &rust_res {
                        Ok(rows) if rows.is_empty() => "<0 rows>".to_string(),
                        Ok(rows) => rows.join("\n"),
                        Err(e) => format!("ERROR: {e}"),
                    };
                    let oracle_str = oracle_res.as_ref().map(|res| match res {
                        Ok(rows) if rows.is_empty() => "<0 rows>".to_string(),
                        Ok(rows) => rows.join("\n"),
                        Err(e) => format!("ERROR: {e}"),
                    });
                    failures.push(format_diagnostic(
                        file,
                        &case.name,
                        mode,
                        &case.sql,
                        &expected_str,
                        &rust_str,
                        oracle_str.as_deref(),
                    ));
                }
            }
            Expectation::Error => {
                let rust_errored = rust_res.is_err();
                let oracle_errored = match &oracle_res {
                    Some(res) => res.is_err(),
                    None => true,
                };
                if !rust_errored || !oracle_errored {
                    if rust_errored
                        && let Some(reason) = should_skip_oracle_mismatch(
                            oracle.version_tuple(),
                            &case.name,
                            &case.sql,
                        )
                    {
                        let oracle_note = match &oracle_res {
                            Some(Ok(rows)) => format!("OK ({} rows)", rows.len()),
                            Some(Err(e)) => format!("ERROR: {e}"),
                            None => String::new(),
                        };
                        if oracle_required() {
                            failures.push(format_diagnostic(
                                file,
                                &case.name,
                                mode,
                                &case.sql,
                                &format!(
                                    "no oracle-version-skip allowed in CI/strict mode ({reason})"
                                ),
                                "errored as expected",
                                Some(&oracle_note),
                            ));
                        } else {
                            eprintln!(
                                "[sqltest_runner] oracle-version-skip {file}::{name} ({mode:?}, {reason}): sqlite-rs errored as expected, legacy oracle returned `{oracle_note}`",
                                file = file.display(),
                                name = case.name,
                            );
                        }
                        continue;
                    }
                    let rust_str = match &rust_res {
                        Ok(rows) => format!("OK ({} rows): {}", rows.len(), rows.join("\n")),
                        Err(e) => format!("ERROR: {e}"),
                    };
                    let oracle_str = oracle_res.as_ref().map(|res| match res {
                        Ok(rows) => format!("OK ({} rows): {}", rows.len(), rows.join("\n")),
                        Err(e) => format!("ERROR: {e}"),
                    });
                    failures.push(format_diagnostic(
                        file,
                        &case.name,
                        mode,
                        &case.sql,
                        "ERROR",
                        &rust_str,
                        oracle_str.as_deref(),
                    ));
                }
            }
        }
    }

    let integrity_sql = "PRAGMA integrity_check;";
    let rust_integrity = execute_on_sqlite_rs(&mut rust_db, integrity_sql);
    let oracle_integrity = oracle.run_sql(&oracle_db_path, integrity_sql);
    let expected_ok = vec!["ok".to_string()];

    if rust_integrity.as_ref().ok() != Some(&expected_ok)
        || oracle_integrity
            .as_ref()
            .is_some_and(|r| r.as_ref().ok() != Some(&expected_ok))
    {
        let rust_str = match &rust_integrity {
            Ok(rows) => rows.join("\n"),
            Err(e) => format!("ERROR: {e}"),
        };
        let oracle_str = oracle_integrity.as_ref().map(|res| match res {
            Ok(rows) => rows.join("\n"),
            Err(e) => format!("ERROR: {e}"),
        });
        failures.push(format_diagnostic(
            file,
            "<integrity_check>",
            mode,
            integrity_sql,
            "ok",
            &rust_str,
            oracle_str.as_deref(),
        ));
    }

    failures
}

#[test]
fn run_all_sqltest_files() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/sqltest");
    assert!(dir.is_dir(), "sqltest directory missing: {}", dir.display());
    let files = discover_sqltest_files(&dir).expect("discover .sqltest files");
    assert!(
        !files.is_empty(),
        "no .sqltest files found in {}",
        dir.display()
    );
    let oracle = resolve_oracle();
    eprintln!("[sqltest_runner] oracle: {}", oracle.describe());
    if oracle_required() {
        assert!(
            !matches!(oracle, Oracle::None),
            "SQLite oracle is required when CI=true or SQLITE_RS_REQUIRE_ORACLE=1"
        );
    }
    eprintln!(
        "[sqltest_runner] discovered {} .sqltest file(s) in {}",
        files.len(),
        dir.display()
    );

    let mut all_failures = Vec::new();
    for file in &files {
        let content = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", file.display()));
        let parsed = parse_sqltest(&content)
            .unwrap_or_else(|e| panic!("failed to parse {}: {e}", file.display()));
        for mode in [JournalMode::Delete, JournalMode::Wal] {
            let mut failures = run_sqltest_file(file, &parsed, mode, &oracle);
            all_failures.append(&mut failures);
        }
    }

    assert!(
        all_failures.is_empty(),
        "\n{} sqltest failure(s):\n\n{}",
        all_failures.len(),
        all_failures.join("\n")
    );
}

#[test]
#[allow(clippy::needless_raw_string_hashes)]
fn parser_handles_comments_setup_expect_empty_and_error() {
    let src = r#"
# Top-level hash comment
-- Top-level SQL comment

setup seed_data {
    CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);
    INSERT INTO items VALUES (1, 'alpha'), (2, NULL);
}

# Select rows
test basic_select {
    SELECT id, name FROM items ORDER BY id;
} expect {
    1|alpha
    2|NULL
}

-- Empty expectation
test empty_result {
    SELECT id FROM items WHERE id > 99;
} expect {}

test empty_result_multiline {
    SELECT id FROM items WHERE id < 0;
} expect {
}

# Expected error
test bad_query {
    SELECT * FROM nonexistent_table;
} expect error
"#;

    let parsed = parse_sqltest(src).expect("valid .sqltest should parse");
    assert_eq!(parsed.setups.len(), 1);
    assert_eq!(parsed.setups[0].name, "seed_data");
    assert!(parsed.setups[0].sql.contains("CREATE TABLE items"));

    assert_eq!(parsed.tests.len(), 4);
    assert_eq!(parsed.tests[0].name, "basic_select");
    assert_eq!(
        parsed.tests[0].expectation,
        Expectation::Rows(vec!["1|alpha".to_string(), "2|NULL".to_string()])
    );
    assert_eq!(parsed.tests[1].name, "empty_result");
    assert_eq!(parsed.tests[1].expectation, Expectation::Rows(Vec::new()));
    assert_eq!(parsed.tests[2].name, "empty_result_multiline");
    assert_eq!(parsed.tests[2].expectation, Expectation::Rows(Vec::new()));
    assert_eq!(parsed.tests[3].name, "bad_query");
    assert_eq!(parsed.tests[3].expectation, Expectation::Error);
}

#[test]
#[allow(clippy::needless_raw_string_hashes)]
fn parser_handles_multiline_sql_with_braces_in_strings_and_comments() {
    let src = r#"
test brace_literals {
    -- comment with } brace
    SELECT '{not a block}', '}'
    /* block comment with } */
    ;
} expect {
    {not a block}|}
}
"#;
    let parsed = parse_sqltest(src).expect("should ignore braces in strings and comments");
    assert_eq!(parsed.tests.len(), 1);
    assert_eq!(parsed.tests[0].name, "brace_literals");
    assert_eq!(
        parsed.tests[0].expectation,
        Expectation::Rows(vec!["{not a block}|}".to_string()])
    );
}

#[test]
fn split_sql_statements_respects_quotes_and_comments() {
    let sql = r#"
        -- leading comment; not a statement
        INSERT INTO t VALUES ('a;b', "c;d");
        SELECT 'it''s;fine' /* ; comment */ FROM t;
        -- trailing comment after semicolon
    "#;
    let stmts = split_sql_statements(sql);
    assert_eq!(stmts.len(), 2);
    assert!(stmts[0].contains("INSERT INTO t"));
    assert!(stmts[1].starts_with("SELECT 'it''s;fine'"));
}

#[test]
fn format_value_matches_sqltest_contract() {
    assert_eq!(format_value(&Value::Null), "NULL");
    assert_eq!(format_value(&Value::Integer(42)), "42");
    assert_eq!(format_value(&Value::Real(3.0)), "3.0");
    assert_eq!(format_value(&Value::Real(3.5)), "3.5");
    assert_eq!(format_value(&Value::Text("hi".to_string())), "hi");
    assert_eq!(format_value(&Value::Blob(vec![0x0a, 0xff])), "X'0AFF'");
}

#[test]
fn temp_dir_cleans_up_on_drop() {
    let leaked_path;
    {
        let dir = TempDir::new("cleanup_check").expect("create temp dir");
        leaked_path = dir.path().to_path_buf();
        std::fs::write(leaked_path.join("sample.db"), b"test").expect("write temp file");
        assert!(leaked_path.exists());
    }
    assert!(!leaked_path.exists());
}

#[test]
fn parses_sqlite_versions_and_gates_oracle_checks() {
    assert_eq!(
        parse_sqlite_version("3.54.1 2026-01-01 00:00:00"),
        Some((3, 54, 1))
    );
    assert_eq!(parse_sqlite_version("3.46.1"), Some((3, 46, 1)));
    assert_eq!(parse_sqlite_version("3.37.2"), Some((3, 37, 2)));
    assert_eq!(parse_sqlite_version("invalid"), None);

    // SQLite 3.54.1 must never skip any oracle check.
    for (name, sql) in [
        ("iif_two_arg_and_multi_branch", "SELECT iif(1, 2);"),
        (
            "concat_ws_skips_null_keeps_empty",
            "SELECT concat_ws(',', '', 'a');",
        ),
        (
            "strftime-subsecond-rounding",
            "SELECT strftime('%f', '2024-01-01 00:00:09.9999');",
        ),
        ("concat_basic", "SELECT concat('a', 1);"),
    ] {
        assert_eq!(
            should_skip_oracle_mismatch(Some((3, 54, 1)), name, sql),
            None
        );
    }

    // SQLite 3.46.1 gates 3.49/3.50.2/3.54 behaviors cleanly.
    assert!(
        should_skip_oracle_mismatch(
            Some((3, 46, 1)),
            "iif_two_arg_and_multi_branch",
            "SELECT 1;"
        )
        .is_some()
    );
    assert!(
        should_skip_oracle_mismatch(
            Some((3, 46, 1)),
            "concat_ws_skips_null_keeps_empty",
            "SELECT 1;"
        )
        .is_some()
    );
    assert!(
        should_skip_oracle_mismatch(Some((3, 46, 1)), "strftime-subsecond-rounding", "SELECT 1;")
            .is_some()
    );
}

#[test]
fn filters_out_android_sdk_sqlite_paths() {
    let temp = TempDir::new("sdk_filter").expect("create temp dir");
    let android_dir = temp
        .path()
        .join("Android")
        .join("sdk")
        .join("platform-tools");
    let good_dir = temp.path().join("usr").join("bin");
    std::fs::create_dir_all(&android_dir).unwrap();
    std::fs::create_dir_all(&good_dir).unwrap();
    let android_bin = android_dir.join("sqlite3");
    let good_bin = good_dir.join("sqlite3");
    std::fs::write(&android_bin, b"").unwrap();
    std::fs::write(&good_bin, b"").unwrap();

    assert!(is_android_sdk_path(&android_bin));
    assert!(!is_android_sdk_path(&good_bin));
    assert_eq!(
        find_sqlite_cli_in_paths(&[android_dir, good_dir], "sqlite3"),
        Some(good_bin)
    );
}
