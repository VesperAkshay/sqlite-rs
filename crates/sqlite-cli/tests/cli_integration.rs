//! End-to-end integration and subprocess tests for `sqlite-cli`.
#![forbid(unsafe_code)]

use std::fs;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

use sqlite_cli::run_with_io;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_cli_test_{prefix}_{}_{}",
            std::process::id(),
            id
        ));
        fs::create_dir_all(&dir).expect("create temp test directory");
        Self { path: dir }
    }

    fn child(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn cli_bin() -> &'static str {
    env!("CARGO_BIN_EXE_sqlite-rs")
}

fn run_in_process(
    args: &[&str],
    input: &str,
    interactive: bool,
) -> Result<(String, String), (sqlite_cli::CliError, String, String)> {
    let mut cursor = Cursor::new(input.as_bytes().to_vec());
    let mut out = Vec::new();
    let mut err = Vec::new();
    match run_with_io(args, &mut cursor, &mut out, &mut err, interactive) {
        Ok(()) => Ok((
            String::from_utf8_lossy(&out).into_owned(),
            String::from_utf8_lossy(&err).into_owned(),
        )),
        Err(e) => Err((
            e,
            String::from_utf8_lossy(&out).into_owned(),
            String::from_utf8_lossy(&err).into_owned(),
        )),
    }
}

fn run_cli_piped(args: &[&str], stdin_data: &str) -> (i32, String, String) {
    let mut child = Command::new(cli_bin())
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn sqlite-cli subprocess");

    if let Some(mut stdin) = child.stdin.take() {
        use std::io::Write as _;
        stdin
            .write_all(stdin_data.as_bytes())
            .expect("write piped stdin");
    }

    let output = child
        .wait_with_output()
        .expect("wait for sqlite-cli subprocess");
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn normalize_newlines(s: &str) -> String {
    s.replace("\r\n", "\n")
}

#[test]
fn disk_open_or_create_persistence_and_memory_mode() {
    let dir = TempDir::new("persist");
    let db_path = dir.child("app.db");
    let db_str = db_path.to_str().expect("utf-8 temp path");

    let (code, out, err) = run_cli_piped(
        &[
            db_str,
            "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');",
        ],
        "",
    );
    assert_eq!(code, 0, "stderr: {err}");
    assert!(out.is_empty(), "expected no stdout for DDL/DML, got: {out}");
    assert!(db_path.exists(), "database file should be created");

    let (code, out, err) = run_cli_piped(
        &[
            "--mode",
            "list",
            db_str,
            "SELECT id, name FROM items ORDER BY id;",
        ],
        "",
    );
    assert_eq!(code, 0, "stderr: {err}");
    assert_eq!(normalize_newlines(&out), "id|name\n1|alpha\n2|beta\n");

    let (code, mem_out, mem_err) = run_cli_piped(
        &[
            "--mode",
            "csv",
            ":memory:",
            "CREATE TABLE m(x INT); INSERT INTO m VALUES (42); SELECT x FROM m;",
        ],
        "",
    );
    assert_eq!(code, 0, "stderr: {mem_err}");
    assert_eq!(normalize_newlines(&mem_out), "x\n42\n");
}

#[test]
fn readonly_allows_reads_blocks_writes_and_preserves_bytes() {
    let dir = TempDir::new("readonly");
    let db_path = dir.child("ro.db");
    let db_str = db_path.to_str().expect("utf-8 temp path");

    let (code, _, err) = run_cli_piped(
        &[
            db_str,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'one');",
        ],
        "",
    );
    assert_eq!(code, 0, "stderr: {err}");
    let original_bytes = fs::read(&db_path).expect("read original db bytes");

    let (code, out, err) = run_cli_piped(
        &[
            "--readonly",
            "--mode",
            "list",
            db_str,
            ".tables",
            "SELECT * FROM t;",
        ],
        "",
    );
    assert_eq!(code, 0, "stderr: {err}");
    assert!(out.contains("t\n"));
    assert!(out.contains("id|v\n1|one\n"));

    let (code, _, err) = run_cli_piped(
        &["--readonly", db_str, "INSERT INTO t VALUES (2, 'two');"],
        "",
    );
    assert_ne!(code, 0, "expected write in --readonly mode to fail");
    assert!(
        err.to_lowercase().contains("read") || err.contains("Error:"),
        "expected read-only error message, got: {err}"
    );

    let after_bytes = fs::read(&db_path).expect("read db bytes after readonly calls");
    assert_eq!(
        original_bytes, after_bytes,
        "readonly calls must not modify database bytes"
    );

    let missing = dir.child("does_not_exist.db");
    let (code, _, _) = run_cli_piped(
        &[
            "--readonly",
            missing.to_str().expect("utf-8 path"),
            "SELECT 1;",
        ],
        "",
    );
    assert_ne!(code, 0, "readonly on missing file must fail");
}

#[test]
fn output_modes_and_header_toggles() {
    let setup = "CREATE TABLE sample (id INT, label TEXT, score REAL); \
                 INSERT INTO sample VALUES (1, 'a,b', 1.5), (2, NULL, 2.0);";
    let query = "SELECT id, label, score FROM sample ORDER BY id;";

    let (table_out, _) = run_in_process(&[":memory:", "--mode", "table", setup, query], "", false)
        .expect("table mode");
    let table_out = normalize_newlines(&table_out);
    assert!(table_out.contains("+----+-------+-------+"));
    assert!(table_out.contains("| id | label | score |"));
    assert!(table_out.contains("| 1  | a,b   | 1.5   |"));
    assert!(table_out.contains("| 2  | NULL  | 2.0   |"));

    let (col_out, _) = run_in_process(&[":memory:", "--mode", "column", setup, query], "", false)
        .expect("column mode");
    let col_out = normalize_newlines(&col_out);
    assert!(col_out.contains("id  label  score\n--  -----  -----\n"));
    assert!(col_out.contains("1   a,b    1.5"));

    let (csv_out, _) =
        run_in_process(&[":memory:", "--mode", "csv", setup, query], "", false).expect("csv mode");
    assert_eq!(
        normalize_newlines(&csv_out),
        "id,label,score\n1,\"a,b\",1.5\n2,,2.0\n"
    );

    let (json_out, _) = run_in_process(&[":memory:", "--mode", "json", setup, query], "", false)
        .expect("json mode");
    let json_out = normalize_newlines(&json_out);
    assert_eq!(
        json_out,
        "[{\"id\":1,\"label\":\"a,b\",\"score\":1.5},{\"id\":2,\"label\":null,\"score\":2.0}]\n"
    );

    let (list_no_hdr, _) = run_in_process(
        &[
            ":memory:",
            "--mode",
            "list",
            "--headers",
            "off",
            setup,
            query,
        ],
        "",
        false,
    )
    .expect("list mode without headers");
    assert_eq!(normalize_newlines(&list_no_hdr), "1|a,b|1.5\n2||2.0\n");

    let dot_toggle_input = "\
        CREATE TABLE p (k INT, v TEXT);\n\
        INSERT INTO p VALUES (7, 'x');\n\
        .mode list\n\
        .headers off\n\
        SELECT k, v FROM p;\n\
        .headers on\n\
        SELECT k, v FROM p;\n\
    ";
    let (dot_out, dot_err) =
        run_in_process(&[":memory:"], dot_toggle_input, false).expect("dot header toggle");
    assert_eq!(dot_err, "");
    assert_eq!(normalize_newlines(&dot_out), "7|x\nk|v\n7|x\n");
}

#[test]
fn dot_commands_explain_and_stats_work_end_to_end() {
    let dir = TempDir::new("dots");
    let helper_sql = dir.child("seed.sql");
    fs::write(
        &helper_sql,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);\n\
         CREATE INDEX idx_users_email ON users(email);\n\
         INSERT INTO users VALUES (1, 'a@example.com'), (2, 'b@example.com');\n\
         ANALYZE;\n",
    )
    .expect("write helper sql");

    let script = format!(
        ".help\n\
         .read \"{}\"\n\
         .tables\n\
         .tables user\n\
         .schema users\n\
         .indexes users\n\
         .mode list\n\
         .mode\n\
         .stats\n\
         .stats on\n\
         EXPLAIN QUERY PLAN SELECT id FROM users WHERE email = 'b@example.com';\n\
         SELECT id FROM users WHERE email = 'b@example.com';\n\
         .quit\n\
         SELECT 999;\n",
        helper_sql.to_string_lossy().replace('\\', "\\\\")
    );

    let (out, err) = run_in_process(&[":memory:"], &script, false).expect("dot commands");
    let out = normalize_newlines(&out);
    assert!(err.is_empty(), "unexpected stderr: {err}");
    assert!(out.contains(".tables [PATTERN]"));
    assert!(out.contains("users\n"));
    assert!(out.contains("CREATE TABLE users"));
    assert!(out.contains("idx_users_email (on users(email))"));
    assert!(out.contains("current output mode: list"));
    assert!(out.contains("table users: rows=2"));
    assert!(out.contains("index idx_users_email: stat1='2 1'"));
    assert!(out.contains("SCAN TABLE users"));
    assert!(out.contains("Execution metrics:"));
    assert!(out.contains("rows_returned       : 1"));
    assert!(out.contains("id\n2\n"));
    assert!(
        !out.contains("999"),
        ".quit must stop execution immediately"
    );
}

#[test]
fn interactive_multiline_and_cross_line_transactions() {
    let dir = TempDir::new("repl_tx");
    let db_path = dir.child("tx.db");
    let db_str = db_path.to_str().expect("utf-8 path");

    let repl_input = "\
CREATE TABLE accounts (
    id INTEGER PRIMARY KEY,
    owner TEXT
);
.mode list
BEGIN;
INSERT INTO accounts VALUES (1, 'alice');
.tables
COMMIT;
BEGIN;
INSERT INTO accounts VALUES (2, 'bob');
ROLLBACK;
SELECT nonexistent_col FROM accounts;
SELECT id, owner FROM accounts ORDER BY id;
.exit
";

    let (out, err) = run_in_process(&[db_str], repl_input, true).expect("interactive REPL session");
    let out = normalize_newlines(&out);
    let err = normalize_newlines(&err);

    assert!(out.contains("sqlite-rs> "), "missing primary prompt: {out}");
    assert!(
        out.contains("   ...> "),
        "missing continuation prompt: {out}"
    );
    assert!(
        out.contains("sqlite-rs*> "),
        "missing transaction prompt: {out}"
    );
    assert!(
        out.contains("accounts\n"),
        "expected .tables inside tx: {out}"
    );
    assert!(
        err.contains("Error:"),
        "expected interactive SQL error printed to stderr: {err}"
    );
    assert!(
        out.contains("id|owner\n1|alice\n"),
        "expected committed row only, got: {out}"
    );
    assert!(
        !out.contains("bob"),
        "rolled-back row must not appear in SELECT output: {out}"
    );

    // Reopen db and verify committed state persisted cleanly.
    let (verify_out, _) = run_in_process(
        &[
            "--mode",
            "list",
            db_str,
            "SELECT id, owner FROM accounts ORDER BY id;",
        ],
        "",
        false,
    )
    .expect("verify persisted tx");
    assert_eq!(normalize_newlines(&verify_out), "id|owner\n1|alice\n");
}

#[test]
fn subprocess_batch_file_piped_stdin_and_exit_codes() {
    let dir = TempDir::new("subprocess");
    let db_path = dir.child("batch.db");
    let script_path = dir.child("batch.sql");
    let err_script_path = dir.child("bad.sql");

    fs::write(
        &script_path,
        "CREATE TABLE logs (id INTEGER PRIMARY KEY, msg TEXT);\n\
         INSERT INTO logs VALUES (10, 'boot'), (20, 'ready');\n\
         .mode json\n\
         SELECT id, msg FROM logs ORDER BY id;\n",
    )
    .expect("write batch script");

    let (code, out, err) = run_cli_piped(
        &[
            "-f",
            script_path.to_str().expect("utf-8 path"),
            db_path.to_str().expect("utf-8 path"),
        ],
        "",
    );
    assert_eq!(code, 0, "stderr: {err}");
    assert_eq!(
        normalize_newlines(&out),
        "[{\"id\":10,\"msg\":\"boot\"},{\"id\":20,\"msg\":\"ready\"}]\n"
    );

    // Piped stdin against existing database file.
    let (code, out, err) = run_cli_piped(
        &["--mode", "list", db_path.to_str().expect("utf-8 path")],
        "SELECT COUNT(*) AS n FROM logs;\n",
    );
    assert_eq!(code, 0, "stderr: {err}");
    assert_eq!(normalize_newlines(&out), "n\n2\n");

    // Batch error in -f must return non-zero exit code.
    fs::write(&err_script_path, "SELECT * FROM no_such_table;\n").expect("write bad script");
    let (code, _, err) = run_cli_piped(
        &[
            "-f",
            err_script_path.to_str().expect("utf-8 path"),
            ":memory:",
        ],
        "",
    );
    assert_ne!(code, 0, "expected non-zero exit code on batch SQL error");
    assert!(err.contains("Error:"), "expected stderr error, got: {err}");

    // Unknown CLI option and unknown dot command in batch must return non-zero.
    let (code, _, _) = run_cli_piped(&["--bogus-flag"], "");
    assert_ne!(code, 0, "unknown flag must return non-zero exit code");

    let (code, _, err) = run_cli_piped(&[":memory:"], ".unknown_cmd\n");
    assert_ne!(code, 0, "unknown dot command in batch must return non-zero");
    assert!(err.contains("Error:"), "stderr: {err}");
}

#[test]
fn help_and_version_flags_work() {
    let (code, out, err) = run_cli_piped(&["--help"], "");
    assert_eq!(code, 0, "stderr: {err}");
    assert!(out.contains("Usage: sqlite-rs"));

    let (code, out, err) = run_cli_piped(&["--version"], "");
    assert_eq!(code, 0, "stderr: {err}");
    assert_eq!(out.trim(), concat!("sqlite-rs ", env!("CARGO_PKG_VERSION")));

    // Sanity-check that existing Path reference stays clean.
    assert!(Path::new(cli_bin()).exists());
}

#[test]
fn nullvalue_blobmode_history_and_sql_diagnostics() {
    let (out, err) = run_in_process(
        &[
            ":memory:",
            "--mode",
            "list",
            "--nullvalue",
            "<N/A>",
            "CREATE TABLE items (x TEXT, y INT); INSERT INTO items VALUES (NULL, 7); SELECT x, y FROM items;",
        ],
        "",
        false,
    )
    .expect("nullvalue flag");
    assert_eq!(err, "");
    assert_eq!(normalize_newlines(&out), "x|y\n<N/A>|7\n");

    let repl = "\
.mode list
.nullvalue \"(nil)\"
.blobmode base64
.blobmode
CREATE TABLE t (a TEXT, b INT);
INSERT INTO t VALUES (NULL, 5);
SELECT a, b FROM t;
.nullvalue \"\"
SELECT a, b FROM t;
SELECT 1 +
  FROM broken;
.history
.quit
";
    let (out, err) = run_in_process(&[":memory:"], repl, true).expect("repl usability");
    let out = normalize_newlines(&out);
    let err = normalize_newlines(&err);

    assert!(out.contains("current blob mode: base64"), "out: {out}");
    assert!(out.contains("(nil)|5"), "out: {out}");
    assert!(out.contains("|5"), "empty nullvalue failed: {out}");
    assert!(out.contains("   1  .mode list"), "history missing: {out}");
    assert!(
        err.contains("SQL syntax error at line 2, column") && err.contains('^'),
        "expected line/column caret diagnostic in stderr: {err}"
    );
}

#[test]
fn blob_mode_rendering_variants() {
    use sqlite_cli::{BlobMode, OutputMode, RenderOptions, format_query_result_with};
    use sqlite_core::{QueryResult, Value};

    let result = QueryResult {
        columns: vec!["k".to_owned(), "raw".to_owned()],
        rows: vec![vec![Value::Null, Value::Blob(b"hello".to_vec())]],
    };

    let hex = format_query_result_with(
        &result,
        OutputMode::List,
        &RenderOptions {
            headers: false,
            null_value: Some("NIL".to_owned()),
            blob_mode: BlobMode::Hex,
        },
    );
    assert_eq!(hex, "NIL|X'68656C6C6F'");

    let b64 = format_query_result_with(
        &result,
        OutputMode::List,
        &RenderOptions {
            headers: false,
            null_value: None,
            blob_mode: BlobMode::Base64,
        },
    );
    assert_eq!(b64, "|aGVsbG8=");

    let utf8 = format_query_result_with(
        &result,
        OutputMode::List,
        &RenderOptions {
            headers: false,
            null_value: None,
            blob_mode: BlobMode::Utf8,
        },
    );
    assert_eq!(utf8, "|hello");

    let summary = format_query_result_with(
        &result,
        OutputMode::Json,
        &RenderOptions {
            headers: false,
            null_value: None,
            blob_mode: BlobMode::Summary,
        },
    );
    assert_eq!(summary, "[{\"k\":null,\"raw\":\"<blob 5 bytes>\"}]");
}

#[test]
fn pragma_cli_smoke_and_readonly() {
    let dir = TempDir::new("pragma_cli");
    let db_path = dir.child("pragma_cli.db");
    let db_str = db_path.to_str().expect("utf-8 path");

    let script = "\
        CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT DEFAULT 'item');\n\
        PRAGMA user_version = 123;\n\
        PRAGMA user_version;\n\
        PRAGMA table_info(items);\n\
        PRAGMA journal_mode;\n\
        PRAGMA integrity_check;\n";
    let (out, err) =
        run_in_process(&[db_str, "--mode", "list"], script, false).expect("cli pragma write/read");
    let out = normalize_newlines(&out);
    assert!(err.is_empty(), "unexpected stderr: {err}");
    assert!(out.contains("user_version\n123\n"), "out: {out}");
    assert!(
        out.contains(
            "cid|name|type|notnull|dflt_value|pk\n0|id|INTEGER|0||1\n1|name|TEXT|0|'item'|0\n"
        ),
        "out: {out}"
    );
    assert!(out.contains("journal_mode\ndelete\n"), "out: {out}");
    assert!(out.contains("integrity_check\nok\n"), "out: {out}");

    // Read-only CLI allows PRAGMA reads and blocks PRAGMA writes.
    let (ro_out, ro_err) = run_in_process(
        &[
            db_str,
            "--readonly",
            "--mode",
            "list",
            "PRAGMA user_version; PRAGMA quick_check;",
        ],
        "",
        false,
    )
    .expect("readonly pragma reads");
    assert_eq!(ro_err, "");
    let ro_out = normalize_newlines(&ro_out);
    assert!(ro_out.contains("user_version\n123\n"));
    assert!(ro_out.contains("quick_check\nok\n"));

    let ro_write = run_in_process(
        &[db_str, "--readonly", "PRAGMA user_version = 999;"],
        "",
        false,
    );
    assert!(
        ro_write.is_err(),
        "readonly PRAGMA user_version = N must fail"
    );
}

#[test]
fn unclosed_begin_rolls_back_on_eof() {
    let dir = TempDir::new("eof_rollback");
    let db_path = dir.child("eof.db");
    let db_str = db_path.to_str().expect("utf-8 path");

    // Seed table and one committed row, then start BEGIN + INSERT and hit EOF without COMMIT.
    let input = "\
CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'committed');
BEGIN;
INSERT INTO t VALUES (2, 'uncommitted');
";
    let (_, err) = run_in_process(&[db_str], input, false).expect("run piped session");
    assert_eq!(err, "");

    let (verify_out, _) = run_in_process(
        &["--mode", "list", db_str, "SELECT id, v FROM t ORDER BY id;"],
        "",
        false,
    )
    .expect("verify eof rollback");
    assert_eq!(
        normalize_newlines(&verify_out),
        "id|v\n1|committed\n",
        "unclosed BEGIN must be rolled back on EOF"
    );
}

#[test]
fn piped_standalone_savepoint_rollback_to_and_release() {
    let dir = TempDir::new("standalone_savepoint");
    let db_path = dir.child("sp.db");
    let db_str = db_path.to_str().expect("utf-8 path");

    let input = "\
CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
SAVEPOINT sp1;
INSERT INTO t VALUES (1, 'discarded');
ROLLBACK TO sp1;
INSERT INTO t VALUES (2, 'kept');
RELEASE sp1; SELECT id, v FROM t ORDER BY id;
";
    let (out, err) =
        run_in_process(&["--mode", "list", db_str], input, false).expect("piped standalone sp");
    assert_eq!(err, "");
    assert_eq!(
        normalize_newlines(&out),
        "id|v\n2|kept\n",
        "standalone SAVEPOINT + ROLLBACK TO + RELEASE must persist only kept row"
    );

    // Reopen and verify persistence on disk.
    let (reopen_out, _) = run_in_process(
        &["--mode", "list", db_str, "SELECT id, v FROM t ORDER BY id;"],
        "",
        false,
    )
    .expect("reopen verify");
    assert_eq!(normalize_newlines(&reopen_out), "id|v\n2|kept\n");
}

#[test]
fn nested_duplicate_savepoints_and_eof_rollback() {
    let dir = TempDir::new("nested_dup_sp");
    let db_path = dir.child("sp_nested.db");
    let db_str = db_path.to_str().expect("utf-8 path");

    let input = "\
CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
SAVEPOINT s;
INSERT INTO t VALUES (1, 'outer');
SAVEPOINT s;
INSERT INTO t VALUES (2, 'inner');
RELEASE s;
ROLLBACK TO s;
INSERT INTO t VALUES (3, 'after_rollback_to');
RELEASE s;
";
    let (_, err) =
        run_in_process(&["--mode", "list", db_str], input, false).expect("nested duplicate sp");
    assert_eq!(err, "");

    let (check_out, _) = run_in_process(
        &["--mode", "list", db_str, "SELECT id, v FROM t ORDER BY id;"],
        "",
        false,
    )
    .expect("verify nested duplicate sp");
    assert_eq!(
        normalize_newlines(&check_out),
        "id|v\n3|after_rollback_to\n",
        "RELEASE inner s must keep outer s active; ROLLBACK TO s must undo 1 & 2"
    );

    // Unclosed standalone SAVEPOINT hitting EOF must roll back cleanly.
    let eof_input = "\
SAVEPOINT unclosed;
INSERT INTO t VALUES (99, 'uncommitted_sp');
";
    let (_, eof_err) =
        run_in_process(&["--mode", "list", db_str], eof_input, false).expect("unclosed sp eof");
    assert_eq!(eof_err, "");

    let (after_eof, _) = run_in_process(
        &["--mode", "list", db_str, "SELECT id, v FROM t ORDER BY id;"],
        "",
        false,
    )
    .expect("verify unclosed sp eof");
    assert_eq!(
        normalize_newlines(&after_eof),
        "id|v\n3|after_rollback_to\n",
        "unclosed standalone SAVEPOINT must roll back on EOF"
    );
}

#[test]
fn dot_tables_and_schema_include_views() {
    let input = "\
CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, active INT);
CREATE VIEW v_active AS SELECT id, name FROM items WHERE active = 1;
.tables
.tables v_
.schema
.schema v_active
";
    let (out, err) = run_in_process(&[":memory:"], input, false).expect("dot tables/schema views");
    assert_eq!(err, "");
    let out = normalize_newlines(&out);
    assert!(
        out.contains("items\nv_active\n"),
        "expected .tables to list items and v_active, got:\n{out}"
    );
    assert!(
        out.contains("CREATE VIEW v_active AS SELECT id, name FROM items WHERE active = 1;"),
        "expected .schema to include CREATE VIEW, got:\n{out}"
    );
    // `.schema v_active` must return only the view DDL.
    let tail = out.lines().last().unwrap_or("");
    assert_eq!(
        tail,
        "CREATE VIEW v_active AS SELECT id, name FROM items WHERE active = 1;"
    );
}

#[test]
fn dot_indexes_shows_partial_where_predicate() {
    let input = "\
CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, active INT);
CREATE INDEX idx_items_name ON items(name);
CREATE UNIQUE INDEX idx_items_active_name ON items(name) WHERE active = 1;
.indexes items
";
    let (out, err) = run_in_process(&[":memory:"], input, false).expect("dot indexes partial");
    assert_eq!(err, "");
    let out = normalize_newlines(&out);
    assert!(
        out.contains("idx_items_name (on items(name))\n"),
        "missing regular index line in:\n{out}"
    );
    assert!(
        out.contains("idx_items_active_name (UNIQUE on items(name) WHERE active = 1)\n"),
        "missing partial WHERE clause in:\n{out}"
    );
}

#[test]
fn multiline_comments_and_quoted_semicolons_in_transactions() {
    let (out, err) = run_in_process(
        &[":memory:", "--mode", "list", "-noheader"],
        "BEGIN DEFERRED;
CREATE TABLE [t;] (
`a;``b` INTEGER /*;
comment */);
INSERT INTO [t;] VALUES (5);
COMMIT;
BEGIN IMMEDIATE; SELECT `a;``b`&3 FROM [t;]; COMMIT;
BEGIN EXCLUSIVE; ROLLBACK;
",
        false,
    )
    .unwrap();
    assert!(err.is_empty(), "{err}");
    assert_eq!(out.trim(), "1");
}

fn oracle45(path: &Path, sql: &str) -> Option<String> {
    let bin = std::env::var_os("SQLITE3_BIN").unwrap_or_else(|| "sqlite3".into());
    let output = match Command::new(bin)
        .arg("-batch")
        .arg("-bail")
        .arg(path)
        .arg(sql)
        .output()
    {
        Ok(o) => o,
        Err(e)
            if e.kind() == std::io::ErrorKind::NotFound
                && std::env::var_os("SQLITE_RS_REQUIRE_ORACLE").is_none() =>
        {
            return None;
        }
        Err(e) => panic!("{e}"),
    };
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Some(normalize_newlines(
        &String::from_utf8(output.stdout).unwrap(),
    ))
}
#[test]
fn dump_restore_and_wal_backup() {
    let dir = TempDir::new("transfer");
    let path = dir.child("live.db");
    let backup = dir.child("backup.db");
    let script = format!(
        r#"PRAGMA journal_mode=WAL;
CREATE TABLE items(id INTEGER PRIMARY KEY AUTOINCREMENT, s TEXT, b BLOB, v INT GENERATED ALWAYS AS (id+2) VIRTUAL, g INTEGER GENERATED ALWAYS AS (id*2) STORED) STRICT;
CREATE TABLE tags(t TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE INDEX ix ON items(s);
CREATE VIEW names AS SELECT s FROM items;
CREATE TRIGGER log AFTER INSERT ON items BEGIN INSERT INTO tags VALUES(new.s); END;
INSERT INTO items(s,b) VALUES('it''s
here',X'00AB'),('other',NULL);
DELETE FROM items WHERE id=2;
.backup "{}"
.dump
"#,
        backup.display()
    );
    let (code, out, err) = run_cli_piped(&[path.to_str().unwrap()], &script);
    assert_eq!(code, 0, "{out} {err}");
    let dump = &out[out.find("PRAGMA foreign_keys=OFF;").unwrap()..];
    assert!(dump.trim_end().ends_with("COMMIT;"), "{dump}");
    let verify = "SELECT id,s,hex(b),v,g FROM items;SELECT * FROM tags ORDER BY t;SELECT * FROM names;SELECT * FROM sqlite_sequence;PRAGMA integrity_check;";
    let restored = dir.child("restored.db");
    let (code, out, err) = run_cli_piped(
        &["--mode=list", "--headers=off", restored.to_str().unwrap()],
        &format!("{dump}\n{verify}\n"),
    );
    assert_eq!(code, 0, "{dump} {out} {err}");
    let expected = "1|it's\nhere|00AB|3|2\nit's\nhere\nother\nit's\nhere\nitems|2\nok\n";
    assert_eq!(normalize_newlines(&out), expected, "{dump}");
    if let Some(result) = oracle45(&dir.child("oracle.db"), &format!("{dump}\n{verify}")) {
        assert_eq!(result, expected);
        assert_eq!(oracle45(&backup, verify).unwrap(), expected);
        assert_eq!(oracle45(&restored, verify).unwrap(), expected);
    }
    let (code, out, err) = run_cli_piped(&[path.to_str().unwrap(), ".dump tag%"], "");
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("tags") && !out.contains("items"), "{out}");
}
#[test]
fn atomic_import_and_flags() {
    let dir = TempDir::new("import");
    let db = dir.child("import.db");
    let file = dir.child("rows.csv");
    let script = dir.child("load.sql");
    fs::write(
        &file,
        "ignored\r\nk,v\r\n1,\"a,b\"\r\n2,\"line\n\"\"two\"\"\"\r\n",
    )
    .unwrap();
    fs::write(
        &script,
        format!(
            ".import --csv --skip 1 \"{}\" data\nSELECT k,v,NULL FROM data ORDER BY k;\n",
            file.display()
        ),
    )
    .unwrap();
    let (code, out, err) = run_cli_piped(
        &[
            "--cmd=.headers off",
            "--separator=~",
            "--nullvalue=NULL",
            "--mode=list",
            &format!("--file={}", script.display()),
            db.to_str().unwrap(),
        ],
        "",
    );
    assert_eq!(code, 0, "{err}");
    assert_eq!(
        normalize_newlines(&out),
        "1~a,b~NULL\n2~line\n\"two\"~NULL\n"
    );
    let db = db.to_str().unwrap();
    fs::write(&file, "3;ok\n").unwrap();
    let (code, _, err) = run_cli_piped(
        &[db],
        &format!(
            ".separator \";\"\n.import \"{}\" data\nCREATE UNIQUE INDEX key_idx ON data(k);\n",
            file.display()
        ),
    );
    assert_eq!(code, 0, "{err}");
    for bad in ["4,x\n5\n", "4,x\n3,y\n", "4,x\n5,\"oops\n"] {
        fs::write(&file, bad).unwrap();
        let (code, _, _) = run_cli_piped(
            &[db],
            &format!(".import --csv \"{}\" data\n", file.display()),
        );
        assert_ne!(code, 0);
        let (_, out, _) = run_cli_piped(
            &[
                "--mode",
                "list",
                "--headers",
                "off",
                db,
                "SELECT count(*) FROM data;",
            ],
            "",
        );
        assert_eq!(out.trim(), "3");
    }
    let (_, out, _) = run_cli_piped(&["--help"], "");
    for arg in ["--nullvalue", "--cmd", "--separator", "--file", "--mode"] {
        assert!(out.contains(arg));
    }
    let (_, out, _) = run_cli_piped(&[], ".help\n");
    for cmd in [".backup", ".dump", ".separator", ".import"] {
        assert!(out.contains(cmd));
    }
}

#[test]
fn named_backup_and_ascii_import() {
    let dir = TempDir::new("named");
    let file = dir.child("rows.txt");
    let path = dir.child("attached.db");
    fs::write(&file, b"a\x1fb\x1e1\x1f2\x1e3\x1f4\x1e").unwrap();
    let script = format!(
        ".import --ascii \"{}\" test\nSELECT * FROM test;\nATTACH ':memory:' AS aux;CREATE TABLE aux.t(x);INSERT INTO aux.t VALUES(5);\n.backup aux \"{}\"\n",
        file.display(),
        path.display()
    );
    let (code, out, err) = run_cli_piped(&["--mode=list", "--headers=off", ":memory:"], &script);
    assert_eq!(code, 0, "{err}");
    assert_eq!(normalize_newlines(&out), "1|2\n3|4\n");
    if let Some(out) = oracle45(&path, "SELECT * FROM t;PRAGMA integrity_check;") {
        assert_eq!(out, "5\nok\n");
    }
}
