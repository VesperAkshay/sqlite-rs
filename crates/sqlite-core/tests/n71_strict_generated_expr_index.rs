//! Differential and bidirectional Format 3 interop tests for `v0.7.0` Milestone `N7.1`:
//! - `STRICT` tables
//! - `GENERATED ALWAYS AS (...)` columns (`VIRTUAL` & `STORED`)
//! - Expression indexes

#![allow(missing_docs)]

mod common;

use std::path::PathBuf;
use std::process::Command;

use sqlite_core::{Database, EngineError, Value};
use sqlite_storage::PageSize;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_{prefix}_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run_sqlite3(db_path: &std::path::Path, script: &str) -> Result<String, String> {
    let bin = common::resolve_sqlite3_bin();
    let out = Command::new(&bin)
        .arg(db_path)
        .arg("-batch")
        .arg("-noheader")
        .arg("-separator")
        .arg("|")
        .arg(script)
        .output()
        .expect("sqlite3 binary should run");
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout)
            .replace("\r\n", "\n")
            .trim_end_matches('\n')
            .to_owned())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).trim().to_owned())
    }
}

fn format_rows(rows: &[Vec<Value>]) -> String {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|v| match v {
                    Value::Null => String::new(),
                    Value::Integer(i) => i.to_string(),
                    Value::Real(f) => {
                        if f.fract() == 0.0 && f.is_finite() {
                            format!("{f:.1}")
                        } else {
                            format!("{f}")
                        }
                    }
                    Value::Text(s) => s.clone(),
                    Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn strict_tables_semantics_and_interop() {
    let dir = TempDirGuard::new("n71_strict");
    let rs_path = dir.path().join("rs.db");
    let c_path = dir.path().join("c.db");

    let setup = r"
        CREATE TABLE s (
            id INTEGER PRIMARY KEY,
            i INT,
            r REAL,
            t TEXT,
            b BLOB,
            a ANY
        ) STRICT;
        INSERT INTO s(id, i, r, t, b, a) VALUES (1, '42', '3.5', 123, X'0102', '123');
        INSERT INTO s(id, i, r, t, b, a) VALUES (2, 42.0, 7, 9.5, X'03', 456);
        INSERT INTO s(id, i, r, t, b, a) VALUES (3, '42.0', NULL, NULL, NULL, NULL);
    ";
    let check_sql = "SELECT id, typeof(i), i, typeof(r), r, typeof(t), t, typeof(b), typeof(a), a FROM s ORDER BY id";

    let mut db = Database::create(&rs_path, PageSize::new(4096).unwrap()).unwrap();
    // Initialize a clean `auto_vacuum = NONE` Format 3 DB before invoking the SQLite CLI
    // (macOS system `sqlite3` may default new files to `auto_vacuum`, adding a ptrmap page).
    drop(Database::create(&c_path, PageSize::new(4096).unwrap()).unwrap());
    db.execute(setup).unwrap();
    run_sqlite3(&c_path, setup).unwrap();

    // OR IGNORE does NOT suppress STRICT datatype errors in SQLite 3.54.1.
    for q in [
        "INSERT OR IGNORE INTO s(id, i, r, t, b, a) VALUES (4, 'not_an_int', 1.0, 'ok', X'01', 1)",
        "INSERT OR IGNORE INTO s(id, i, r, t, b, a) VALUES (5, 1, 'bad', 'ok', X'01', 1)",
        "INSERT OR IGNORE INTO s(id, i, r, t, b, a) VALUES (6, 1, 1.0, X'01', X'01', 1)",
        "INSERT OR IGNORE INTO s(id, i, r, t, b, a) VALUES (7, 1, 1.0, 'ok', 'not_blob', 1)",
        "INSERT OR REPLACE INTO s(id, i, r, t, b, a) VALUES (1, 'not_an_int', 1.0, 'ok', X'01', 1)",
        "UPDATE OR IGNORE s SET i = 'bad' WHERE id = 1",
    ] {
        assert!(db.execute(q).is_err(), "expected sqlite-rs error for: {q}");
        assert!(
            run_sqlite3(&c_path, q).is_err(),
            "expected sqlite3 error for: {q}"
        );
    }

    let rs_out = format_rows(&db.query(check_sql).unwrap().rows);
    let c_out = run_sqlite3(&c_path, check_sql).unwrap();
    assert_eq!(rs_out, c_out);

    // Invalid DDL & DML errors match sqlite3
    let invalid_stmts = [
        "CREATE TABLE bad_strict1 (x VARCHAR(10)) STRICT",
        "CREATE TABLE bad_strict2 (x) STRICT",
        "CREATE TABLE bad_strict3 (x BOOLEAN) STRICT",
        "INSERT INTO s(id, i) VALUES (10, 42.5)",
        "INSERT INTO s(id, i) VALUES (11, 'abc')",
        "INSERT INTO s(id, i) VALUES (12, X'01')",
        "INSERT INTO s(id, r) VALUES (13, 'abc')",
        "INSERT INTO s(id, r) VALUES (14, X'01')",
        "INSERT INTO s(id, t) VALUES (15, X'01')",
        "INSERT INTO s(id, b) VALUES (16, 123)",
        "INSERT INTO s(id, b) VALUES (17, 1.5)",
        "INSERT INTO s(id, b) VALUES (18, 'abc')",
        "UPDATE s SET i = 'bad' WHERE id = 1",
        "ALTER TABLE s ADD COLUMN bad_col VARCHAR",
    ];
    for q in invalid_stmts {
        assert!(db.execute(q).is_err(), "expected sqlite-rs error for: {q}");
        assert!(
            run_sqlite3(&c_path, q).is_err(),
            "expected sqlite3 error for: {q}"
        );
    }

    // Valid ALTER TABLE ADD COLUMN + UPDATE ... FROM + UPSERT + OR ROLLBACK + VACUUM
    db.execute("ALTER TABLE s ADD COLUMN extra TEXT;").unwrap();
    db.execute("INSERT INTO s(id, i, extra) VALUES (1, 99, 'upd') ON CONFLICT(id) DO UPDATE SET i = excluded.i, extra = excluded.extra;").unwrap();
    db.execute("CREATE TABLE src (id INT PRIMARY KEY, v INT); INSERT INTO src VALUES (2, 88);")
        .unwrap();
    db.execute("UPDATE s SET i = src.v FROM src WHERE s.id = src.id;")
        .unwrap();
    let rb_err = db
        .execute(
            "BEGIN; INSERT INTO s(id, i) VALUES (20, 1); INSERT OR ROLLBACK INTO s(id, i) VALUES (21, 'bad');",
        )
        .expect_err("OR ROLLBACK should fail");
    assert!(matches!(rb_err, EngineError::Constraint { .. }));
    assert_eq!(
        db.query("SELECT COUNT(*) FROM s WHERE id = 20")
            .unwrap()
            .rows,
        vec![vec![Value::Integer(0)]]
    );
    db.execute("VACUUM;").unwrap();
    assert_eq!(
        db.query("PRAGMA integrity_check;").unwrap().rows,
        vec![vec![Value::Text("ok".to_owned())]]
    );
    drop(db);

    // sqlite-rs -> sqlite3 interop
    let c_ic = run_sqlite3(&rs_path, "PRAGMA integrity_check;").unwrap();
    assert_eq!(c_ic, "ok");

    // sqlite3 -> sqlite-rs interop
    let mut reopened = Database::open(&c_path).unwrap();
    let reopened_out = format_rows(&reopened.query(check_sql).unwrap().rows);
    assert_eq!(reopened_out, c_out);
    assert_eq!(
        reopened.query("PRAGMA integrity_check;").unwrap().rows,
        vec![vec![Value::Text("ok".to_owned())]]
    );
}

#[test]
fn generated_columns_format3_interop_and_pragmas() {
    let dir = TempDirGuard::new("n71_generated");
    let rs_path = dir.path().join("rs.db");
    let c_path = dir.path().join("c.db");

    let setup = r"
        CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            price INT NOT NULL,
            qty INT NOT NULL,
            subtotal INT GENERATED ALWAYS AS (price * qty) VIRTUAL,
            taxed REAL AS (subtotal * 1.1) STORED,
            CHECK (subtotal >= 0)
        ) STRICT;
        CREATE INDEX idx_subtotal ON items(subtotal);
        INSERT INTO items VALUES (1, 10, 3), (2, 20, 5);
        INSERT INTO items(id, price, qty) VALUES (3, 7, 2);
    ";
    let queries = [
        "SELECT id, price, qty, subtotal, ROUND(taxed, 2) FROM items ORDER BY id",
        "SELECT id, subtotal FROM items WHERE subtotal >= 20 ORDER BY subtotal DESC",
        "PRAGMA table_info(items)",
        "PRAGMA table_xinfo(items)",
    ];

    let mut db = Database::create(&rs_path, PageSize::new(4096).unwrap()).unwrap();
    // Initialize a clean `auto_vacuum = NONE` Format 3 DB before invoking the SQLite CLI
    // (macOS system `sqlite3` may default new files to `auto_vacuum`, adding a ptrmap page).
    drop(Database::create(&c_path, PageSize::new(4096).unwrap()).unwrap());
    db.execute(setup).unwrap();
    run_sqlite3(&c_path, setup).unwrap();

    for q in queries {
        let rs_out = format_rows(&db.query(q).unwrap().rows);
        let c_out = run_sqlite3(&c_path, q).unwrap();
        assert_eq!(rs_out, c_out, "mismatch for query: {q}");
    }

    // UPDATE + RETURNING sees updated generated values
    let ret = db
        .query("UPDATE items SET qty = 4 WHERE id = 1 RETURNING id, subtotal, ROUND(taxed, 2);")
        .unwrap();
    assert_eq!(format_rows(&ret.rows), "1|40|44.0");

    // ALTER TABLE ADD COLUMN VIRTUAL allowed, STORED rejected
    db.execute("ALTER TABLE items ADD COLUMN label TEXT GENERATED ALWAYS AS ('item') VIRTUAL;")
        .unwrap();
    assert!(
        db.execute("ALTER TABLE items ADD COLUMN bad_s INT AS (price + 1) STORED;")
            .is_err()
    );

    // Invalid generated column DDL & DML
    let invalid_stmts = [
        "CREATE TABLE g1 (a INT, b INT AS (a + 1) DEFAULT 0)",
        "CREATE TABLE g2 (a INT, b INT AS (a + 1) PRIMARY KEY)",
        "CREATE TABLE g3 (a INT AS (b + 1), b INT AS (a + 1))",
        "CREATE TABLE g4 (a INT, b INT AS (missing + 1))",
        "CREATE TABLE g5 (a INT, b INT AS ((SELECT 1)))",
        "CREATE TABLE g6 (a INT, b INT AS (SUM(a)))",
        "INSERT INTO items(id, price, qty, subtotal) VALUES (9, 1, 1, 2)",
        "UPDATE items SET subtotal = 99 WHERE id = 1",
    ];
    for q in invalid_stmts {
        assert!(db.execute(q).is_err(), "expected error for: {q}");
    }

    db.execute("VACUUM;").unwrap();
    assert_eq!(
        db.query("PRAGMA integrity_check;").unwrap().rows,
        vec![vec![Value::Text("ok".to_owned())]]
    );
    drop(db);

    // Bidirectional Format 3 interop (critical: VIRTUAL omitted on disk, STORED stored on disk)
    assert_eq!(
        run_sqlite3(&rs_path, "PRAGMA integrity_check;").unwrap(),
        "ok"
    );
    let c_read_rs = run_sqlite3(
        &rs_path,
        "SELECT id, price, qty, subtotal, ROUND(taxed, 2), label FROM items ORDER BY id",
    )
    .unwrap();
    assert_eq!(
        c_read_rs,
        "1|10|4|40|44.0|item\n2|20|5|100|110.0|item\n3|7|2|14|15.4|item"
    );

    let mut c_db = Database::open(&c_path).unwrap();
    let rs_read_c = format_rows(
        &c_db
            .query("SELECT id, price, qty, subtotal, ROUND(taxed, 2) FROM items ORDER BY id")
            .unwrap()
            .rows,
    );
    let c_read_c = run_sqlite3(
        &c_path,
        "SELECT id, price, qty, subtotal, ROUND(taxed, 2) FROM items ORDER BY id",
    )
    .unwrap();
    assert_eq!(rs_read_c, c_read_c);
    assert_eq!(
        c_db.query("PRAGMA integrity_check;").unwrap().rows,
        vec![vec![Value::Text("ok".to_owned())]]
    );
}

#[test]
fn expression_indexes_dml_planner_and_wal_interop() {
    let dir = TempDirGuard::new("n71_expr_idx");
    let rs_path = dir.path().join("rs.db");
    let c_path = dir.path().join("c.db");

    let setup = r"
        PRAGMA journal_mode = WAL;
        CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, a INT, b INT, active INT);
        INSERT INTO users VALUES
            (1, 'Alice@Example.com', 2, 3, 1),
            (2, 'BOB@Example.com', 10, 5, 1),
            (3, 'carol@example.com', 4, 4, 0);
        CREATE UNIQUE INDEX idx_lower_email ON users(LOWER(email));
        CREATE INDEX idx_sum_active ON users(a + b) WHERE active = 1;
    ";
    let mut db = Database::create(&rs_path, PageSize::new(4096).unwrap()).unwrap();
    // Initialize a clean `auto_vacuum = NONE` Format 3 DB before invoking the SQLite CLI
    // (macOS system `sqlite3` may default new files to `auto_vacuum`, adding a ptrmap page).
    drop(Database::create(&c_path, PageSize::new(4096).unwrap()).unwrap());
    db.execute(setup).unwrap();
    run_sqlite3(&c_path, setup).unwrap();

    // PRAGMA index_info / index_xinfo match sqlite3 (cid = -2 for expression keys)
    for pragma in [
        "PRAGMA index_info(idx_lower_email)",
        "PRAGMA index_xinfo(idx_lower_email)",
        "PRAGMA index_info(idx_sum_active)",
    ] {
        assert_eq!(
            format_rows(&db.query(pragma).unwrap().rows),
            run_sqlite3(&c_path, pragma).unwrap(),
            "mismatch for {pragma}"
        );
    }

    // EXPLAIN QUERY PLAN uses expression index for WHERE and ORDER BY
    let eqp_where = format_rows(
        &db.query("EXPLAIN QUERY PLAN SELECT id, email FROM users WHERE LOWER(email) = 'alice@example.com'")
            .unwrap()
            .rows,
    );
    assert!(
        eqp_where.contains("idx_lower_email"),
        "expected idx_lower_email in EQP: {eqp_where}"
    );
    let eqp_order = format_rows(
        &db.query("EXPLAIN QUERY PLAN SELECT id, email FROM users ORDER BY LOWER(email)")
            .unwrap()
            .rows,
    );
    assert!(
        eqp_order.contains("idx_lower_email"),
        "expected idx_lower_email in ORDER BY EQP: {eqp_order}"
    );

    // Query results match sqlite3
    assert_eq!(
        format_rows(
            &db.query("SELECT id, email FROM users WHERE LOWER(email) = 'bob@example.com'")
                .unwrap()
                .rows
        ),
        "2|BOB@Example.com"
    );

    // UNIQUE expression index rejects case-insensitive duplicate
    assert!(
        db.execute("INSERT INTO users VALUES (4, 'ALICE@example.com', 1, 1, 1)")
            .is_err()
    );
    // Invalid expression indexes rejected
    for bad in [
        "CREATE INDEX b1 ON users(LOWER(missing))",
        "CREATE INDEX b2 ON users(SUM(a))",
        "CREATE INDEX b3 ON users((SELECT 1))",
        "CREATE INDEX b4 ON users(ROW_NUMBER() OVER ())",
    ] {
        assert!(db.execute(bad).is_err(), "expected error for: {bad}");
    }

    // DML maintenance + VACUUM + integrity check in WAL mode
    db.execute("UPDATE users SET email = 'dave@example.com', a = 20 WHERE id = 2;")
        .unwrap();
    db.execute("DELETE FROM users WHERE id = 3;").unwrap();
    db.execute("VACUUM;").unwrap();
    assert_eq!(
        db.query("PRAGMA integrity_check;").unwrap().rows,
        vec![vec![Value::Text("ok".to_owned())]]
    );
    drop(db);

    assert_eq!(
        run_sqlite3(&rs_path, "PRAGMA integrity_check;").unwrap(),
        "ok"
    );
}
