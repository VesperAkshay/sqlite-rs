//! N5.3-A semantic parity and EXPLAIN QUERY PLAN tests:
//! - Non-integer `INTEGER PRIMARY KEY` rowid bounds & reverse rowid scan
//! - `IS NULL` vs `= NULL` and `IN (...)` index seeks with collation deduplication
//! - Collation-aware `ORDER BY` (index-eliminated & sorted) and Top-N `LIMIT`/`OFFSET`
//! - Streaming covering-index projection & aggregate parity

#![forbid(unsafe_code)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, ExecutionResult, PageSize, Value};

fn temp_pair(label: &str) -> (PathBuf, PathBuf) {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let pid = std::process::id();
    let base = std::env::temp_dir();
    (
        base.join(format!("sqlite_rs_n53a_rust_{label}_{pid}_{nanos}.db")),
        base.join(format!("sqlite_rs_n53a_ref_{label}_{pid}_{nanos}.db")),
    )
}

fn cleanup(path: &Path) {
    for suffix in ["", "-journal", "-wal", "-shm", "-wal-lck"] {
        let mut os = path.as_os_str().to_os_string();
        os.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(os));
    }
}

fn run_sqlite3_list(db_path: &Path, sql: &str) -> String {
    let bin = common::resolve_sqlite3_bin();
    assert!(bin.exists(), "expected sqlite3 binary at {}", bin.display());
    let mut cmd = Command::new(&bin);
    cmd.args(["-batch", "-noheader", "-list", "-nullvalue", "<NULL>"])
        .arg(db_path)
        .arg(sql);
    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }
    let output = cmd.output().expect("sqlite3 binary should execute");
    assert!(
        output.status.success(),
        "sqlite3 failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout)
        .replace("\r\n", "\n")
        .trim_end_matches('\n')
        .to_owned()
}

fn format_rust_rows(res: ExecutionResult) -> String {
    let ExecutionResult::Query(q) = res else {
        return String::new();
    };
    q.rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|v| match v {
                    Value::Null => "<NULL>".to_owned(),
                    Value::Integer(i) => i.to_string(),
                    Value::Real(f) => format!("{f}"),
                    Value::Text(s) => s,
                    Value::Blob(b) => format!("X'{b:02x?}'"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn eqp_lines(db: &mut Database<DatabaseFile, FileJournalStore>, sql: &str) -> Vec<String> {
    let Some(ExecutionResult::Query(q)) = db
        .execute(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("EXPLAIN QUERY PLAN should succeed")
        .into_iter()
        .last()
    else {
        panic!("expected query result for EXPLAIN QUERY PLAN");
    };
    q.rows
        .into_iter()
        .filter_map(|r| match r.into_iter().next() {
            Some(Value::Text(s)) => Some(s),
            _ => None,
        })
        .collect()
}

fn assert_diff_query(
    db: &mut Database<DatabaseFile, FileJournalStore>,
    ref_path: &Path,
    sql: &str,
) {
    let res = db
        .execute(sql)
        .expect("rust query should succeed")
        .into_iter()
        .last()
        .expect("at least one result");
    let rust_out = format_rust_rows(res);
    let sqlite_out = run_sqlite3_list(ref_path, sql);
    assert_eq!(rust_out, sqlite_out, "differential mismatch for SQL: {sql}");
}

#[test]
fn n53a_rowid_non_integer_bounds_and_reverse_scan() {
    let (rust_path, ref_path) = temp_pair("rowid_bounds");
    cleanup(&rust_path);
    cleanup(&ref_path);

    let mut db = Database::create(&rust_path, PageSize::new(4096).unwrap()).expect("open rust db");
    let setup = "
        CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT);
        INSERT INTO t(id, name) VALUES
            (-9223372036854775807 - 1, 'min'),
            (-2, 'neg2'),
            (1, 'one'),
            (2, 'two'),
            (5, 'five'),
            (9223372036854775807, 'max');
    ";
    db.execute(setup).expect("setup rust");
    run_sqlite3_list(&ref_path, setup);

    let queries = [
        "SELECT id, name FROM t WHERE id = 1.0;",
        "SELECT id, name FROM t WHERE id = 1.5;",
        "SELECT id, name FROM t WHERE id > 1.5 ORDER BY id;",
        "SELECT id, name FROM t WHERE id >= 1.5 ORDER BY id;",
        "SELECT id, name FROM t WHERE id < 1.5 ORDER BY id;",
        "SELECT id, name FROM t WHERE id <= 1.5 ORDER BY id;",
        "SELECT id, name FROM t WHERE id > -1.5 AND id < 2.5 ORDER BY id;",
        "SELECT id, name FROM t WHERE id < 100000000000000000000.0 ORDER BY id;",
        "SELECT id, name FROM t WHERE id >= 100000000000000000000.0 ORDER BY id;",
        "SELECT id, name FROM t WHERE id < 'abc' ORDER BY id;",
        "SELECT id, name FROM t WHERE id >= 'abc' ORDER BY id;",
        "SELECT id, name FROM t WHERE id = 'abc';",
        "SELECT id, name FROM t WHERE id = NULL;",
        "SELECT id, name FROM t WHERE id > NULL;",
        "SELECT id, name FROM t WHERE id < NULL;",
        "SELECT id, name FROM t WHERE id >= (-9223372036854775807 - 1) AND id <= 9223372036854775807 ORDER BY id DESC;",
        "SELECT id, name FROM t ORDER BY id DESC LIMIT 3;",
    ];
    for sql in queries {
        assert_diff_query(&mut db, &ref_path, sql);
    }

    let eq_plan = eqp_lines(&mut db, "SELECT id, name FROM t WHERE id = 1;");
    assert!(
        eq_plan
            .iter()
            .any(|l| l.contains("SEARCH TABLE t USING INTEGER PRIMARY KEY (rowid=?)")),
        "unexpected EQP for rowid=?: {eq_plan:?}"
    );
    let range_plan = eqp_lines(
        &mut db,
        "SELECT id, name FROM t WHERE id > 1.5 ORDER BY id DESC;",
    );
    assert!(
        range_plan
            .iter()
            .any(|l| l.contains("INTEGER PRIMARY KEY (rowid_lower=true, rowid_upper=false)")),
        "unexpected EQP for rowid range: {range_plan:?}"
    );
    assert!(
        !range_plan.iter().any(|l| l.contains("ORDER BY")),
        "expected ORDER BY id DESC elimination on RowidScan: {range_plan:?}"
    );

    drop(db);
    cleanup(&rust_path);
    cleanup(&ref_path);
}

#[test]
fn n53a_is_null_and_in_list_collation_dedup() {
    let (rust_path, ref_path) = temp_pair("in_isnull");
    cleanup(&rust_path);
    cleanup(&ref_path);

    let mut db = Database::create(&rust_path, PageSize::new(4096).unwrap()).expect("open rust db");
    let setup = "
        CREATE TABLE items(id INTEGER PRIMARY KEY, cat TEXT COLLATE NOCASE, tag TEXT COLLATE RTRIM, v INTEGER);
        CREATE INDEX idx_cat_v ON items(cat, v DESC);
        CREATE INDEX idx_tag ON items(tag);
        INSERT INTO items(id, cat, tag, v) VALUES
            (1, NULL, 'x  ', 10),
            (2, NULL, 'x', 20),
            (3, 'Alpha', 'y ', 30),
            (4, 'alpha', 'y', 40),
            (5, 'BETA', 'z', 50),
            (6, 'gamma', NULL, 60);
        ANALYZE;
    ";
    db.execute(setup).expect("setup rust");
    run_sqlite3_list(&ref_path, setup);

    let queries = [
        "SELECT id FROM items WHERE cat IS NULL ORDER BY id;",
        "SELECT id FROM items WHERE cat = NULL ORDER BY id;",
        "SELECT id, cat, v FROM items WHERE cat IN ('alpha', 'ALPHA', NULL) ORDER BY v DESC, id ASC;",
        "SELECT id, tag FROM items WHERE tag IN ('x', 'x   ', NULL) ORDER BY id;",
        "SELECT COUNT(*) FROM items WHERE cat IN ('alpha', 'ALPHA', 'beta', NULL);",
        "SELECT cat FROM items WHERE cat IN ('beta', 'ALPHA') ORDER BY cat ASC;",
        "SELECT cat FROM items WHERE cat IN ('beta', 'ALPHA') ORDER BY cat DESC;",
    ];
    for sql in queries {
        assert_diff_query(&mut db, &ref_path, sql);
    }

    let in_plan = eqp_lines(
        &mut db,
        "SELECT id, cat FROM items WHERE cat IN ('alpha', 'ALPHA', NULL);",
    );
    assert!(
        in_plan
            .iter()
            .any(|l| l.contains("idx_cat_v") && l.contains("in=3")),
        "expected IN index seek in EQP: {in_plan:?}"
    );

    drop(db);
    cleanup(&rust_path);
    cleanup(&ref_path);
}

#[test]
fn n53a_collation_sort_and_topn_limit_edge_cases() {
    let (rust_path, ref_path) = temp_pair("collation_topn");
    cleanup(&rust_path);
    cleanup(&ref_path);

    let mut db = Database::create(&rust_path, PageSize::new(4096).unwrap()).expect("open rust db");
    let setup = "
        CREATE TABLE docs(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, rtag TEXT COLLATE RTRIM, score INTEGER);
        CREATE INDEX idx_name ON docs(name);
        INSERT INTO docs(id, name, rtag, score) VALUES
            (1, 'bravo', 'b  ', 20),
            (2, 'Alpha', 'a', 50),
            (3, 'charlie', 'c ', 10),
            (4, 'delta', 'a   ', 40),
            (5, NULL, NULL, 30),
            (6, 'echo', 'b', 60);
    ";
    db.execute(setup).expect("setup rust");
    run_sqlite3_list(&ref_path, setup);

    let queries = [
        "SELECT id, name FROM docs ORDER BY name COLLATE NOCASE ASC, id ASC;",
        "SELECT id, name FROM docs ORDER BY name ASC LIMIT 0;",
        "SELECT id, name FROM docs ORDER BY score DESC LIMIT 3 OFFSET 2;",
        "SELECT id, name FROM docs ORDER BY score ASC LIMIT 9223372036854775807 OFFSET 1;",
        "SELECT id, name FROM docs ORDER BY name COLLATE NOCASE DESC LIMIT 4 OFFSET 1;",
        "SELECT id, rtag FROM docs ORDER BY rtag COLLATE RTRIM ASC, id ASC LIMIT 4;",
    ];
    for sql in queries {
        assert_diff_query(&mut db, &ref_path, sql);
    }

    let topn_plan = eqp_lines(
        &mut db,
        "SELECT id, score FROM docs ORDER BY score DESC LIMIT 3 OFFSET 2;",
    );
    assert!(
        topn_plan
            .iter()
            .any(|l| l.contains("USE TEMP B-TREE FOR ORDER BY (TOP-N LIMIT 3)")),
        "expected TOP-N LIMIT in EQP: {topn_plan:?}"
    );

    let elim_collate_plan = eqp_lines(
        &mut db,
        "SELECT name FROM docs ORDER BY name COLLATE NOCASE DESC;",
    );
    assert!(
        !elim_collate_plan.iter().any(|l| l.contains("ORDER BY")),
        "expected ORDER BY name COLLATE NOCASE DESC to use idx_name without Sort: {elim_collate_plan:?}"
    );

    drop(db);
    cleanup(&rust_path);
    cleanup(&ref_path);
}
