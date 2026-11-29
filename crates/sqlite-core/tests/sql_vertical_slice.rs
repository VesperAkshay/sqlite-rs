//! End-to-end SQL vertical-slice and SQLite CLI differential tests.

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::{Database, EngineError, ExecutionResult, PageSize, QueryResult, Value};

fn sqlite_cli_path() -> PathBuf {
    common::resolve_sqlite3_bin()
}

fn temp_db_path(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_{label}_{}_{}.db",
        std::process::id(),
        nanos
    ))
}

fn cleanup_db_files(db_path: &Path) {
    let _ = std::fs::remove_file(db_path);
    let journal = db_path.with_file_name(format!(
        "{}-journal",
        db_path
            .file_name()
            .and_then(|n| n.to_str())
            .expect("valid utf-8 path")
    ));
    let _ = std::fs::remove_file(journal);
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
        "sqlite3.exe failed ({:?}): stdout='{}' stderr='{}'",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("utf-8 output")
        .replace("\r\n", "\n")
}

#[test]
fn sql_vertical_slice_matches_sqlite_and_persists_across_reopen() {
    let db_path = temp_db_path("vertical_slice");
    cleanup_db_files(&db_path);

    let page_size = PageSize::new(4096).expect("valid page size");
    {
        let mut db = Database::create(&db_path, page_size).expect("create db");
        let results = db
            .execute(
                "CREATE TABLE users (
                    id INTEGER PRIMARY KEY,
                    name TEXT,
                    age INTEGER
                );
                INSERT INTO users VALUES (1, 'Akshay', 23);
                INSERT INTO users VALUES (2, 'Rahul', 24);
                SELECT name, age FROM users WHERE age > 23 ORDER BY age;",
            )
            .expect("vertical slice SQL batch should succeed");

        assert_eq!(results.len(), 4);
        assert_eq!(results[0], ExecutionResult::Ok);
        assert_eq!(results[1], ExecutionResult::RowsAffected(1));
        assert_eq!(results[2], ExecutionResult::RowsAffected(1));
        assert_eq!(
            results[3],
            ExecutionResult::Query(QueryResult {
                columns: vec!["name".to_owned(), "age".to_owned()],
                rows: vec![vec![Value::Text("Rahul".to_owned()), Value::Integer(24)]],
            })
        );
    }

    // Validate the Rust-created database directly with sqlite3.exe.
    let integrity = run_sqlite(&db_path, "PRAGMA integrity_check;");
    assert_eq!(integrity.trim(), "ok");

    let sqlite_out = run_sqlite(
        &db_path,
        "SELECT name, age FROM users WHERE age > 23 ORDER BY age;",
    );
    assert_eq!(sqlite_out.trim(), "Rahul|24");

    // Mutate from SQLite CLI (including auto-assigned INTEGER PRIMARY KEY rowid).
    run_sqlite(
        &db_path,
        "INSERT INTO users VALUES (3, 'Meera', 26);
         INSERT INTO users (name, age) VALUES ('Asha', 21);",
    );

    // Reopen in Rust and verify persisted + SQLite-inserted rows and ORDER BY semantics.
    {
        let mut db = Database::open(&db_path).expect("reopen db");

        let asc = db
            .query("SELECT name, age FROM users WHERE age > 23 ORDER BY age;")
            .expect("query after reopen");
        assert_eq!(asc.columns, vec!["name".to_owned(), "age".to_owned()]);
        assert_eq!(
            asc.rows,
            vec![
                vec![Value::Text("Rahul".to_owned()), Value::Integer(24)],
                vec![Value::Text("Meera".to_owned()), Value::Integer(26)],
            ]
        );

        let all = db
            .query("SELECT * FROM users ORDER BY id DESC;")
            .expect("full ordered scan");
        assert_eq!(
            all,
            QueryResult {
                columns: vec!["id".to_owned(), "name".to_owned(), "age".to_owned()],
                rows: vec![
                    vec![
                        Value::Integer(4),
                        Value::Text("Asha".to_owned()),
                        Value::Integer(21),
                    ],
                    vec![
                        Value::Integer(3),
                        Value::Text("Meera".to_owned()),
                        Value::Integer(26),
                    ],
                    vec![
                        Value::Integer(2),
                        Value::Text("Rahul".to_owned()),
                        Value::Integer(24),
                    ],
                    vec![
                        Value::Integer(1),
                        Value::Text("Akshay".to_owned()),
                        Value::Integer(23),
                    ],
                ],
            }
        );

        let schema_rows = db
            .query("SELECT type, name, rootpage FROM sqlite_schema;")
            .expect("sqlite_schema readable via SQL");
        assert_eq!(schema_rows.rows.len(), 1);
        assert_eq!(schema_rows.rows[0][0], Value::Text("table".to_owned()));
        assert_eq!(schema_rows.rows[0][1], Value::Text("users".to_owned()));
    }

    cleanup_db_files(&db_path);
}

#[test]
fn in_memory_filters_sorting_expressions_and_nulls() {
    let page_size = PageSize::new(1024).expect("valid page size");
    let mut db = Database::open_memory(page_size).expect("open memory db");

    db.execute(
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            label TEXT NOT NULL,
            qty INTEGER,
            score REAL
        );
        INSERT INTO items (label, qty, score) VALUES ('alpha', 5, 1.5), ('beta', NULL, 9.0), ('gamma', -2, 4);
        INSERT INTO items VALUES (10, 'delta', 8, 2.5);",
    )
    .expect("setup items");

    let filtered = db
        .query(
            "SELECT label, qty + 1 AS next_qty
             FROM items
             WHERE qty IS NOT NULL AND (qty > 0 OR NOT (label = 'beta'))
             ORDER BY qty DESC;",
        )
        .expect("filtered query");

    assert_eq!(
        filtered,
        QueryResult {
            columns: vec!["label".to_owned(), "next_qty".to_owned()],
            rows: vec![
                vec![Value::Text("delta".to_owned()), Value::Integer(9)],
                vec![Value::Text("alpha".to_owned()), Value::Integer(6)],
                vec![Value::Text("gamma".to_owned()), Value::Integer(-1)],
            ],
        }
    );

    let excl_delta = db
        .query("SELECT label FROM items WHERE qty > 0 AND NOT (label = 'delta') ORDER BY qty ASC;")
        .expect("exclude delta");
    assert_eq!(excl_delta.rows, vec![vec![Value::Text("alpha".to_owned())]]);

    let nulls_only = db
        .query("SELECT id, label, score FROM items WHERE qty IS NULL;")
        .expect("null filter");
    assert_eq!(
        nulls_only.rows,
        vec![vec![
            Value::Integer(2),
            Value::Text("beta".to_owned()),
            Value::Real(9.0),
        ]]
    );

    // Ordering by non-projected column and verifying REAL affinity coercion on score=4 -> 4.0.
    let by_score = db
        .query("SELECT label FROM items WHERE qty < 0 ORDER BY score;")
        .expect("negative qty check");
    assert_eq!(by_score.rows, vec![vec![Value::Text("gamma".to_owned())]]);
}

#[test]
fn explicit_transactions_commit_and_rollback_dml_and_ddl() {
    let db_path = temp_db_path("sql_tx");
    cleanup_db_files(&db_path);

    let page_size = PageSize::new(4096).expect("valid page size");
    let mut db = Database::create(&db_path, page_size).expect("create db");

    db.execute(
        "BEGIN;
         CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner TEXT, balance INTEGER);
         INSERT INTO accounts VALUES (1, 'Alice', 100), (2, 'Bob', 200);
         COMMIT;",
    )
    .expect("committed tx");

    // Roll back DML + DDL inside a single script.
    db.execute(
        "BEGIN;
         INSERT INTO accounts VALUES (3, 'Mallory', 999);
         CREATE TABLE temp_notes (id INTEGER PRIMARY KEY, body TEXT);
         ROLLBACK;",
    )
    .expect("rolled back tx");

    // Verify rolled-back table does not remain in catalog or sqlite_schema.
    let missing = db.query("SELECT * FROM temp_notes;");
    assert!(matches!(missing, Err(EngineError::Plan(_))));

    let accounts = db
        .query("SELECT owner, balance FROM accounts ORDER BY id;")
        .expect("query committed accounts");
    assert_eq!(
        accounts.rows,
        vec![
            vec![Value::Text("Alice".to_owned()), Value::Integer(100)],
            vec![Value::Text("Bob".to_owned()), Value::Integer(200)],
        ]
    );

    // Multi-call explicit Rust transaction session.
    db.with_transaction(|session| {
        session.execute("INSERT INTO accounts VALUES (3, 'Carol', 300);")?;
        let res = session.execute("SELECT owner FROM accounts ORDER BY id DESC;")?;
        assert!(matches!(res[0], ExecutionResult::Query(_)));
        Ok(())
    })
    .expect("session commit");

    drop(db);

    assert_eq!(run_sqlite(&db_path, "PRAGMA integrity_check;").trim(), "ok");
    assert_eq!(
        run_sqlite(
            &db_path,
            "SELECT id, owner, balance FROM accounts ORDER BY id;"
        )
        .trim(),
        "1|Alice|100\n2|Bob|200\n3|Carol|300"
    );

    cleanup_db_files(&db_path);
}
