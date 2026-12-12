//! End-to-end SQLite CLI interoperability tests.
//!
//! Mutates fresh copies of immutable SQLite oracle databases with our Rust
//! `Pager` + B-tree engine, validates them with SQLite's `PRAGMA integrity_check;`
//! and SQL queries, and tests round-trip modifications between SQLite and Rust.

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;

use sqlite_core::{DatabaseFile, PageId, Value};
use sqlite_pager::Pager;

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root should resolve")
}

fn oracle_path(name: &str) -> PathBuf {
    workspace_root().join("tests/fixtures").join(name)
}

fn sqlite_cli_path() -> PathBuf {
    common::resolve_sqlite3_bin()
}

fn run_sqlite(db_path: &Path, sql: &str) -> String {
    let sqlite = sqlite_cli_path();
    assert!(
        sqlite.exists(),
        "expected SQLite CLI at {}",
        sqlite.display()
    );

    let mut cmd = Command::new(&sqlite);
    cmd.arg(db_path).arg(sql);

    // On Windows MSYS2/UCRT64 builds, ensure the UCRT64 runtime DLL directory is on PATH.
    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }

    let output = cmd.output().expect("sqlite3.exe should launch");
    assert!(
        output.status.success(),
        "sqlite3.exe failed (status={:?}):\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    String::from_utf8(output.stdout)
        .expect("sqlite3 output should be valid UTF-8")
        .replace("\r\n", "\n")
        .trim()
        .to_owned()
}

#[test]
fn sqlite_validates_rust_root_growth_splits_and_overflow() {
    let temp_db = std::env::temp_dir().join("sqlite_rs_interop_records.db");
    std::fs::copy(oracle_path("record-oracle.db"), &temp_db).unwrap();

    let root_page = PageId::new(2).unwrap();
    let overflow_text = "overflow-interop-".repeat(90);

    {
        let store = DatabaseFile::open_read_write(&temp_db).unwrap();
        let mut pager = Pager::open(store, 64).unwrap();

        // Insert 90 rows in interleaved rowid order to force root leaf split,
        // multiple leaf splits, and interior-page splitting.
        for i in 1_i64..=90 {
            let rowid = if i % 2 == 0 { i * 10 } else { 1000 - i * 5 };
            pager
                .insert_table_row(
                    root_page,
                    rowid,
                    &[
                        Value::Integer(rowid),
                        Value::Integer(rowid + 1),
                        Value::Integer(rowid + 2),
                        Value::Real(2.5),
                        Value::Text(format!("rust-row-{rowid:04}-{}", "z".repeat(20))),
                    ],
                )
                .unwrap();
        }

        // Insert a large row whose text spills across multiple overflow pages.
        pager
            .insert_table_row(
                root_page,
                9999,
                &[
                    Value::Null,
                    Value::Integer(0),
                    Value::Integer(1),
                    Value::Real(1.5),
                    Value::Text(overflow_text.clone()),
                ],
            )
            .unwrap();

        assert!(pager.flush().unwrap() > 1);
    }

    // 1. SQLite integrity_check must return "ok".
    let integrity = run_sqlite(&temp_db, "PRAGMA integrity_check;");
    assert_eq!(integrity, "ok");

    // 2. Schema and row count must match.
    let schema = run_sqlite(&temp_db, "SELECT name, rootpage FROM sqlite_schema;");
    assert_eq!(schema, "records|2");

    let count = run_sqlite(&temp_db, "SELECT COUNT(*) FROM records;");
    assert_eq!(count, "92");

    // 3. SQLite must reconstruct the overflow text value identically.
    let overflow_row = run_sqlite(
        &temp_db,
        "SELECT length(e), e FROM records WHERE rowid = 9999;",
    );
    assert_eq!(
        overflow_row,
        format!("{}|{}", overflow_text.len(), overflow_text)
    );

    // 4. Have SQLite insert additional rows (including another overflow value),
    // verify integrity_check again, then reopen and verify with Rust.
    let sqlite_overflow = "sqlite-added-".repeat(80);
    run_sqlite(
        &temp_db,
        &format!(
            "INSERT INTO records(rowid, a, b, c, d, e) VALUES (10001, 42, 43, 44, 3.5, '{sqlite_overflow}');"
        ),
    );
    assert_eq!(run_sqlite(&temp_db, "PRAGMA integrity_check;"), "ok");

    let reopened = DatabaseFile::open(&temp_db).unwrap();
    let pager = Pager::open(reopened, 8).unwrap();
    let rows = pager.read_table(root_page).unwrap();
    drop(pager);
    let _ = std::fs::remove_file(&temp_db);

    assert_eq!(rows.len(), 93);
    assert_eq!(rows[0].rowid, 1);
    assert_eq!(rows[91].rowid, 9999);
    assert_eq!(rows[91].values[4], Value::Text(overflow_text));
    assert_eq!(rows[92].rowid, 10001);
    assert_eq!(rows[92].values[4], Value::Text(sqlite_overflow));
    for pair in rows.windows(2) {
        assert!(pair[0].rowid < pair[1].rowid);
    }
}

#[test]
fn sqlite_validates_rust_insertions_into_existing_multi_page_btree() {
    let temp_db = std::env::temp_dir().join("sqlite_rs_interop_items.db");
    std::fs::copy(oracle_path("multi-page-oracle.db"), &temp_db).unwrap();

    let root_page = PageId::new(2).unwrap();

    {
        let store = DatabaseFile::open_read_write(&temp_db).unwrap();
        let mut pager = Pager::open(store, 64).unwrap();

        // multi-page-oracle.db already has rowids 10, 20, ..., 800.
        // Insert new rowids between existing pages and beyond max rowid.
        for offset in 0_i64..40 {
            let rowid = 15 + offset * 20;
            pager
                .insert_table_row(
                    root_page,
                    rowid,
                    &[
                        Value::Null,
                        Value::Text(format!("inserted-{rowid:04}-{}", "m".repeat(16))),
                        Value::Real(9.5),
                    ],
                )
                .unwrap();
        }

        pager.flush().unwrap();
    }

    assert_eq!(run_sqlite(&temp_db, "PRAGMA integrity_check;"), "ok");
    assert_eq!(run_sqlite(&temp_db, "SELECT COUNT(*) FROM items;"), "120");
    assert_eq!(
        run_sqlite(&temp_db, "SELECT id, label FROM items WHERE id = 15;"),
        format!("15|inserted-0015-{}", "m".repeat(16))
    );

    let _ = std::fs::remove_file(&temp_db);
}
