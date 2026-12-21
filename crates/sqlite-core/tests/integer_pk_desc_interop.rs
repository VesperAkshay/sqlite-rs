//! Bidirectional Format 3 interop and legacy `v0.8.0` fixture tests for
//! column-level `INTEGER PRIMARY KEY DESC` vs table-level `PRIMARY KEY(id DESC)`.

#![forbid(unsafe_code)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;

use sqlite_core::{Database, ExecutionResult, Value};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root should resolve")
}

fn legacy_fixture_path() -> PathBuf {
    workspace_root().join("crates/sqlite-core/tests/fixtures/legacy_v080_pk_desc.db")
}

fn run_sqlite(db_path: &Path, sql: &str) -> String {
    let sqlite = common::resolve_sqlite3_bin();
    assert!(
        sqlite.exists(),
        "expected SQLite CLI at {}",
        sqlite.display()
    );
    let mut cmd = Command::new(&sqlite);
    cmd.arg(db_path).arg(sql);
    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }
    let output = cmd.output().expect("sqlite3 should launch");
    assert!(
        output.status.success(),
        "sqlite3 failed (status={:?}):\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("utf-8 output")
        .replace("\r\n", "\n")
        .trim()
        .to_owned()
}

fn query_text<
    S: sqlite_storage::LockableStore + sqlite_storage::WritablePageStore,
    J: sqlite_journal::JournalStore,
>(
    db: &mut Database<S, J>,
    sql: &str,
) -> String {
    let res = db
        .execute(sql)
        .expect("query should succeed")
        .into_iter()
        .last()
        .expect("query should return a result");
    match res {
        ExecutionResult::Query(q) => q
            .rows
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .map(|v| match v {
                        Value::Null => String::new(),
                        Value::Integer(i) => i.to_string(),
                        Value::Real(f) => f.to_string(),
                        Value::Text(s) => s,
                        Value::Blob(b) => format!("{b:?}"),
                    })
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect::<Vec<_>>()
            .join("\n"),
        other => panic!("expected query result for `{sql}`, got {other:?}"),
    }
}

fn temp_db_path(label: &str) -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "sqlite_rs_pk_desc_{label}_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("test.db");
    (dir, db)
}

#[test]
fn legacy_v080_fixture_refuses_silent_null_readback() {
    let fixture = legacy_fixture_path();
    assert!(fixture.exists(), "missing fixture: {}", fixture.display());
    let before = std::fs::read(&fixture).expect("read fixture before open");

    let err = match Database::open(&fixture) {
        Ok(mut db) => db
            .execute("SELECT rowid, id, v FROM t;")
            .expect_err("legacy v0.8.0 fixture must not silently return NULL ids")
            .to_string(),
        Err(e) => e.to_string(),
    };
    let lower = err.to_ascii_lowercase();
    assert!(
        lower.contains("legacy") && lower.contains("integer primary key desc"),
        "expected actionable legacy format mismatch error, got: {err}"
    );

    let after = std::fs::read(&fixture).expect("read fixture after open");
    assert_eq!(before, after, "opening legacy fixture must not mutate file");
}

#[test]
fn legacy_v080_guard_catches_table_with_other_unique_column() {
    let (dir, db_path) = temp_db_path("legacy_other_unique");
    // Simulate a legacy file with `t(id INTEGER PRIMARY KEY DESC, v TEXT UNIQUE)`
    // where a single `sqlite_autoindex_t_1` exists (for `v`) but `defs.len() == 2`.
    run_sqlite(
        &db_path,
        "CREATE TABLE t(id INTEGER PRIMARY KEY DESC, v TEXT UNIQUE); \
         INSERT INTO t VALUES (1, 'a');",
    );
    {
        let store = sqlite_core::DatabaseFile::open_read_write(&db_path).expect("open raw db");
        let mut pager = sqlite_pager::Pager::open(store, 64).expect("open pager");
        let schema_root = sqlite_core::PageId::new(1).unwrap();
        let cells = pager.read_table(schema_root).expect("read sqlite_schema");
        let auto_rowid = cells
            .iter()
            .find(
                |c| matches!(c.values.get(1), Some(Value::Text(n)) if n == "sqlite_autoindex_t_2"),
            )
            .map(|c| c.rowid)
            .expect("sqlite_autoindex_t_2 should exist");
        pager
            .delete_table_row(schema_root, auto_rowid)
            .expect("delete autoindex row");
        pager.flush().expect("flush deleted autoindex row");
    }
    let err = match Database::open(&db_path) {
        Ok(mut db) => db
            .execute("SELECT * FROM t;")
            .expect_err("must reject missing PK DESC autoindex")
            .to_string(),
        Err(e) => e.to_string(),
    };
    assert!(
        err.to_ascii_lowercase().contains("legacy"),
        "expected legacy mismatch error, got: {err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn interop_rs_to_sqlite(mode: &str) {
    let (dir1, db1) = temp_db_path(&format!("rs_to_sqlite_{mode}"));
    {
        let mut db =
            Database::create(&db1, sqlite_core::PageSize::new(4096).unwrap()).expect("create db1");
        db.execute(&format!("PRAGMA journal_mode = {mode};"))
            .unwrap();
        db.execute(
            "CREATE TABLE t1(id INTEGER PRIMARY KEY DESC, v TEXT); \
             INSERT INTO t1 VALUES (10, 'a'), (20, 'b'), (NULL, 'c'), ('hello', 'd'), ('42', 'e'); \
             CREATE TABLE t3(id INTEGER, v TEXT, PRIMARY KEY(id DESC)); \
             INSERT INTO t3 VALUES (10, 'x'), (20, 'y'), (NULL, 'z'); \
             CREATE TABLE t5(id INTEGER PRIMARY KEY DESC, v TEXT) WITHOUT ROWID; \
             INSERT INTO t5 VALUES (5, 'five'), (15, 'fifteen');",
        )
        .unwrap();
        assert_eq!(query_text(&mut db, "PRAGMA integrity_check;"), "ok");
        assert_eq!(
            query_text(&mut db, "SELECT id, typeof(id), v FROM t1 ORDER BY v;"),
            "10|integer|a\n20|integer|b\n|null|c\nhello|text|d\n42|integer|e"
        );
        assert_eq!(
            query_text(&mut db, "SELECT id, typeof(id), v FROM t3 ORDER BY id;"),
            "10|integer|x\n20|integer|y\n21|integer|z"
        );
        assert_eq!(
            query_text(&mut db, "SELECT id, v FROM t5 ORDER BY id DESC;"),
            "15|fifteen\n5|five"
        );
        assert_eq!(
            query_text(&mut db, "PRAGMA index_xinfo(sqlite_autoindex_t1_1);"),
            "0|0|id|1|BINARY|1\n1|-1||0|BINARY|0"
        );
        db.execute("VACUUM;").unwrap();
        assert_eq!(query_text(&mut db, "PRAGMA integrity_check;"), "ok");
        if mode == "WAL" {
            db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
        }
    }

    assert_eq!(run_sqlite(&db1, "PRAGMA integrity_check;"), "ok");
    assert_eq!(
        run_sqlite(
            &db1,
            "SELECT rowid, id, typeof(id), v FROM t1 ORDER BY rowid;"
        ),
        "1|10|integer|a\n2|20|integer|b\n3||null|c\n4|hello|text|d\n5|42|integer|e"
    );
    assert_eq!(
        run_sqlite(
            &db1,
            "SELECT rowid, id, typeof(id), v FROM t3 ORDER BY rowid;"
        ),
        "10|10|integer|x\n20|20|integer|y\n21|21|integer|z"
    );
    assert_eq!(
        run_sqlite(&db1, "SELECT id, v FROM t5 ORDER BY id DESC;"),
        "15|fifteen\n5|five"
    );
    assert_eq!(
        run_sqlite(&db1, "PRAGMA index_xinfo(sqlite_autoindex_t1_1);"),
        "0|0|id|1|BINARY|1\n1|-1||0|BINARY|0"
    );

    run_sqlite(
        &db1,
        &format!(
            "PRAGMA journal_mode = {mode}; \
             INSERT INTO t1 VALUES (30, 'from_sqlite'), (NULL, 'null2'); \
             INSERT INTO t3 VALUES (30, 'from_sqlite'); \
             INSERT INTO t5 VALUES (25, 'twentyfive'); \
             PRAGMA wal_checkpoint(TRUNCATE);"
        ),
    );
    {
        let mut db = Database::open(&db1).expect("reopen db1");
        assert_eq!(query_text(&mut db, "PRAGMA integrity_check;"), "ok");
        assert_eq!(
            query_text(
                &mut db,
                "SELECT id, v FROM t1 WHERE v IN ('from_sqlite', 'null2') ORDER BY v;"
            ),
            "30|from_sqlite\n|null2"
        );
        assert_eq!(
            query_text(&mut db, "SELECT id, v FROM t3 WHERE id >= 30 ORDER BY id;"),
            "30|from_sqlite"
        );
        assert_eq!(
            query_text(&mut db, "SELECT id, v FROM t5 ORDER BY id DESC;"),
            "25|twentyfive\n15|fifteen\n5|five"
        );
    }
    let _ = std::fs::remove_dir_all(&dir1);
}

fn interop_sqlite_to_rs(mode: &str) {
    let (dir2, db2) = temp_db_path(&format!("sqlite_to_rs_{mode}"));
    run_sqlite(
        &db2,
        &format!(
            "PRAGMA journal_mode = {mode}; \
             CREATE TABLE t1(id INTEGER PRIMARY KEY DESC, v TEXT); \
             INSERT INTO t1 VALUES (10, 'a'), (20, 'b'), (NULL, 'c'), ('world', 'd'), ('99', 'e'); \
             CREATE TABLE t3(id INTEGER, v TEXT, PRIMARY KEY(id DESC)); \
             INSERT INTO t3 VALUES (10, 'x'), (20, 'y'); \
             CREATE TABLE t5(id INTEGER PRIMARY KEY DESC, v TEXT) WITHOUT ROWID; \
             INSERT INTO t5 VALUES (5, 'five'), (15, 'fifteen'); \
             PRAGMA wal_checkpoint(TRUNCATE);"
        ),
    );
    {
        let mut db = Database::open(&db2).expect("open db2");
        assert_eq!(query_text(&mut db, "PRAGMA integrity_check;"), "ok");
        assert_eq!(
            query_text(&mut db, "SELECT id, typeof(id), v FROM t1 ORDER BY v;"),
            "10|integer|a\n20|integer|b\n|null|c\nworld|text|d\n99|integer|e"
        );
        assert_eq!(
            query_text(&mut db, "SELECT id, typeof(id), v FROM t3 ORDER BY id;"),
            "10|integer|x\n20|integer|y"
        );
        assert_eq!(
            query_text(&mut db, "SELECT id, v FROM t5 ORDER BY id DESC;"),
            "15|fifteen\n5|five"
        );
        db.execute(
            "INSERT INTO t1 VALUES (30, 'from_rs'); \
             INSERT INTO t3 VALUES (NULL, 'next'); \
             INSERT INTO t5 VALUES (25, 'twentyfive'); \
             REINDEX t1;",
        )
        .unwrap();
        assert_eq!(query_text(&mut db, "PRAGMA integrity_check;"), "ok");
        if mode == "WAL" {
            db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
        }
    }
    assert_eq!(run_sqlite(&db2, "PRAGMA integrity_check;"), "ok");
    assert_eq!(
        run_sqlite(&db2, "SELECT rowid, id, v FROM t1 ORDER BY rowid;"),
        "1|10|a\n2|20|b\n3||c\n4|world|d\n5|99|e\n6|30|from_rs"
    );
    assert_eq!(
        run_sqlite(&db2, "SELECT rowid, id, v FROM t3 ORDER BY rowid;"),
        "10|10|x\n20|20|y\n21|21|next"
    );
    let _ = std::fs::remove_dir_all(&dir2);
}

#[test]
fn bidirectional_format3_interop_delete_and_wal() {
    for mode in ["DELETE", "WAL"] {
        interop_rs_to_sqlite(mode);
        interop_sqlite_to_rs(mode);
    }
}
