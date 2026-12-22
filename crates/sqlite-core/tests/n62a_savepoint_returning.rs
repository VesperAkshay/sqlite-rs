//! Differential and Rust API tests for `v0.6.0` Milestone `N6.2-A`:
//! nested `SAVEPOINT`/`RELEASE`/`ROLLBACK TO`, `OR IGNORE|REPLACE|ABORT|FAIL|ROLLBACK`,
//! `INSERT ... DEFAULT VALUES`, and `RETURNING`.

#![allow(missing_docs)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;

use sqlite_core::{Database, EngineError, ExecutionResult, Value};
use sqlite_storage::PageSize;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_{tag}_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn page_size_4096() -> PageSize {
    PageSize::new(4096).expect("4096 is valid page size")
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
                        if f.fract() == 0.0 {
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

fn format_outcomes(outcomes: &[ExecutionResult]) -> String {
    let mut parts = Vec::new();
    for out in outcomes {
        if let ExecutionResult::Query(qr) = out {
            let formatted = format_rows(&qr.rows);
            if !formatted.is_empty() {
                parts.push(formatted);
            }
        }
    }
    parts.join("\n")
}

fn verify_integrity_both(
    db: &mut Database<
        sqlite_core::__internal::DatabaseFile,
        sqlite_core::__internal::FileJournalStore,
    >,
    path: &Path,
) {
    let rs_check = db
        .query("PRAGMA integrity_check;")
        .expect("rs integrity_check");
    assert_eq!(rs_check.rows, vec![vec![Value::Text("ok".to_owned())]]);
    let c_check = run_sqlite3(path, "PRAGMA integrity_check;").expect("c integrity_check");
    assert_eq!(c_check, "ok");
}

#[test]
fn savepoint_nested_duplicate_ddl_upsert_differential() {
    let dir = TempDirGuard::new("n62a_sp_diff");
    let rs_path = dir.path("rs.db");
    let c_path = dir.path("c.db");

    let script = "\
CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT UNIQUE);\n\
BEGIN;\n\
INSERT INTO t VALUES (1, 'a');\n\
SAVEPOINT sp;\n\
INSERT INTO t VALUES (2, 'b');\n\
SAVEPOINT sp;\n\
INSERT INTO t VALUES (3, 'c');\n\
ROLLBACK TO sp;\n\
INSERT INTO t VALUES (4, 'd');\n\
RELEASE sp;\n\
SELECT id, val FROM t ORDER BY id;\n\
ROLLBACK TO SAVEPOINT sp;\n\
SELECT id, val FROM t ORDER BY id;\n\
INSERT INTO t VALUES (5, 'e');\n\
RELEASE SAVEPOINT sp;\n\
COMMIT;\n\
SELECT id, val FROM t ORDER BY id;\n";

    let mut rs_db = Database::create(&rs_path, page_size_4096()).expect("open rs");
    let rs_out = format_outcomes(&rs_db.execute(script).expect("rs exec"));
    let c_out = run_sqlite3(&c_path, script).expect("c exec");
    assert_eq!(rs_out, c_out);
    assert_eq!(rs_out, "1|a\n2|b\n4|d\n1|a\n1|a\n5|e");

    // Top-level SAVEPOINT outside BEGIN + DDL + UPSERT error inside SAVEPOINT.
    let top_script = "\
SAVEPOINT outer_sp;\n\
CREATE TABLE ddl_t (x INTEGER PRIMARY KEY, u TEXT UNIQUE);\n\
INSERT INTO ddl_t VALUES (1, 'one');\n\
SAVEPOINT inner_sp;\n\
CREATE TABLE temp_drop (k INTEGER PRIMARY KEY);\n\
INSERT INTO temp_drop VALUES (99);\n\
ROLLBACK TO inner_sp;\n\
INSERT INTO ddl_t VALUES (2, 'two');\n\
RELEASE outer_sp;\n\
SELECT name FROM sqlite_master WHERE type='table' ORDER BY name;\n\
SELECT x, u FROM ddl_t ORDER BY x;\n";

    let rs_top = format_outcomes(&rs_db.execute(top_script).expect("rs top_script"));
    let c_top = run_sqlite3(&c_path, top_script).expect("c top_script");
    assert_eq!(rs_top, c_top);

    // UPSERT constraint failure inside SAVEPOINT + ROLLBACK TO.
    rs_db
        .execute(
            "CREATE TABLE up (id INTEGER PRIMARY KEY, a INTEGER UNIQUE, b INTEGER CHECK (b > 0));",
        )
        .expect("create up");
    run_sqlite3(
        &c_path,
        "CREATE TABLE up (id INTEGER PRIMARY KEY, a INTEGER UNIQUE, b INTEGER CHECK (b > 0));",
    )
    .expect("c create up");

    rs_db
        .with_transaction(|tx| {
            tx.execute("INSERT INTO up VALUES (1, 10, 5);")?;
            tx.execute("SAVEPOINT s1;")?;
            tx.execute("INSERT INTO up VALUES (2, 20, 6);")?;
            let err = tx
                .execute("INSERT INTO up VALUES (1, 99, 7) ON CONFLICT(id) DO UPDATE SET b = -1;")
                .expect_err("check constraint should fail");
            assert!(matches!(err, EngineError::Constraint { .. }));
            tx.execute("ROLLBACK TO s1; RELEASE s1;")?;
            Ok(())
        })
        .expect("tx upsert_sp");
    let rows = rs_db
        .query("SELECT id, a, b FROM up ORDER BY id;")
        .expect("select up");
    assert_eq!(format_rows(&rows.rows), "1|10|5");

    drop(rs_db);
    let mut rs_db = Database::open(&rs_path).expect("reopen rs");
    verify_integrity_both(&mut rs_db, &rs_path);
}

#[test]
fn rust_savepoint_raii_commit_rollback_and_drop() {
    let mut db = Database::open_in_memory().expect("open mem");
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT);")
        .expect("create");

    db.with_transaction(|tx| {
        tx.execute("INSERT INTO items VALUES (1, 'base');")?;
        {
            let mut sp = tx.savepoint("s_commit")?;
            sp.execute("INSERT INTO items VALUES (2, 'committed');")?;
            sp.commit()?;
        }
        {
            let mut sp = tx.savepoint("s_rollback")?;
            sp.execute("INSERT INTO items VALUES (3, 'rolled_back');")?;
            sp.rollback()?;
        }
        {
            let mut sp = tx.savepoint("s_drop")?;
            sp.execute("INSERT INTO items VALUES (4, 'dropped');")?;
            // Dropped without commit -> automatic ROLLBACK TO + RELEASE.
        }
        Ok(())
    })
    .expect("tx ok");

    let qr = db
        .query("SELECT id, v FROM items ORDER BY id;")
        .expect("query");
    assert_eq!(format_rows(&qr.rows), "1|base\n2|committed");
}

#[test]
fn conflict_clauses_delete_and_wal_differential() {
    for wal in [false, true] {
        let dir = TempDirGuard::new(if wal { "n62a_or_wal" } else { "n62a_or_del" });
        let rs_path = dir.path("rs.db");
        let c_path = dir.path("c.db");

        let setup = "\
CREATE TABLE ctest (\n\
    id INTEGER PRIMARY KEY,\n\
    u INTEGER UNIQUE,\n\
    nn INTEGER NOT NULL DEFAULT 77,\n\
    chk INTEGER CHECK (chk >= 0)\n\
);\n\
INSERT INTO ctest VALUES (1, 100, 10, 5), (2, 200, 20, 6);\n";

        let mut rs_db = Database::create(&rs_path, page_size_4096()).expect("open rs");
        if wal {
            rs_db.execute("PRAGMA journal_mode = WAL;").expect("rs wal");
            run_sqlite3(&c_path, "PRAGMA journal_mode = WAL;").expect("c wal");
        }
        rs_db.execute(setup).expect("rs setup");
        run_sqlite3(&c_path, setup).expect("c setup");

        let dml_script = "\
INSERT OR IGNORE INTO ctest VALUES (1, 999, 1, 1), (3, 200, 1, 1), (4, 400, NULL, 1), (5, 500, 1, -1), (6, 600, 60, 6);\n\
SELECT changes();\n\
INSERT OR REPLACE INTO ctest VALUES (1, 200, NULL, 9);\n\
SELECT id, u, nn, chk FROM ctest ORDER BY id;\n\
REPLACE INTO ctest VALUES (6, 600, 66, 66);\n\
UPDATE OR IGNORE ctest SET u = 200 WHERE id = 6;\n\
UPDATE OR REPLACE ctest SET u = 200 WHERE id = 6;\n\
SELECT id, u, nn, chk FROM ctest ORDER BY id;\n";

        let rs_res = format_outcomes(&rs_db.execute(dml_script).expect("rs dml"));
        let c_res = run_sqlite3(&c_path, dml_script).expect("c dml");
        assert_eq!(rs_res, c_res, "wal={wal}");

        // OR FAIL keeps earlier rows in multi-row statement.
        let fail_sql = "INSERT OR FAIL INTO ctest VALUES (10, 1000, 10, 1), (11, 200, 11, 1);";
        assert!(rs_db.execute(fail_sql).is_err());
        assert!(run_sqlite3(&c_path, fail_sql).is_err());
        let after_fail_rs = format_rows(
            &rs_db
                .query("SELECT id, u FROM ctest ORDER BY id;")
                .expect("rs after fail")
                .rows,
        );
        let after_fail_c =
            run_sqlite3(&c_path, "SELECT id, u FROM ctest ORDER BY id;").expect("c after fail");
        assert_eq!(after_fail_rs, after_fail_c, "wal={wal}");

        // OR ROLLBACK aborts the entire active transaction.
        let rb_err = rs_db.with_transaction(|tx| {
            tx.execute("INSERT INTO ctest VALUES (20, 2000, 20, 1);")?;
            tx.execute("INSERT OR ROLLBACK INTO ctest VALUES (21, 200, 21, 1);")?;
            Ok(())
        });
        assert!(rb_err.is_err());
        let after_rb = format_rows(
            &rs_db
                .query("SELECT id FROM ctest WHERE id = 20;")
                .expect("rs after rb")
                .rows,
        );
        assert_eq!(after_rb, "", "OR ROLLBACK must roll back whole tx");

        drop(rs_db);
        let mut rs_db = Database::open(&rs_path).expect("reopen");
        verify_integrity_both(&mut rs_db, &rs_path);
    }
}

#[test]
fn returning_dml_and_rust_api_differential() {
    let dir = TempDirGuard::new("n62a_returning");
    let rs_path = dir.path("rs.db");
    let c_path = dir.path("c.db");

    let script = "\
CREATE TABLE rtest (id INTEGER PRIMARY KEY, name TEXT, score REAL DEFAULT 1.5);\n\
INSERT INTO rtest (name, score) VALUES ('alice', 10), ('bob', '20') RETURNING id, name, score * 2 AS doubled;\n\
INSERT INTO rtest DEFAULT VALUES RETURNING *, rowid;\n\
INSERT OR IGNORE INTO rtest (id, name, score) VALUES (1, 'dup', 99), (4, 'carol', 30) RETURNING *;\n\
INSERT INTO rtest (id, name, score) VALUES (1, 'alice2', 50) ON CONFLICT(id) DO UPDATE SET name = UPPER(excluded.name), score = excluded.score + 1 RETURNING id, name, score;\n\
UPDATE rtest SET score = score + 5 WHERE id >= 2 RETURNING id, name, score;\n\
DELETE FROM rtest WHERE id <= 2 RETURNING id, name;\n\
SELECT id, name, score FROM rtest ORDER BY id;\n";

    let mut rs_db = Database::create(&rs_path, page_size_4096()).expect("open rs");
    let rs_out = format_outcomes(&rs_db.execute(script).expect("rs exec"));
    let c_out = run_sqlite3(&c_path, script).expect("c exec");
    assert_eq!(rs_out, c_out);

    // Rust query_rows / query_map / PreparedStatement / TransactionSession with RETURNING.
    let mapped: Vec<(i64, String)> = rs_db
        .query_rows(
            "INSERT INTO rtest (name, score) VALUES (?, ?), (?, ?) RETURNING id, name;",
            ("dave", 40_i64, "eve", 50_i64),
        )
        .expect("query_rows returning")
        .mapped(|r| Ok((r.get::<i64>(0)?, r.get::<String>(1)?)))
        .collect::<Result<Vec<_>, _>>()
        .expect("collect mapped");
    assert_eq!(mapped, vec![(5, "dave".to_owned()), (6, "eve".to_owned())]);

    let mut prep = rs_db
        .prepare("UPDATE rtest SET score = score + ? WHERE id = ? RETURNING id, score;")
        .expect("prepare returning");
    let updated: Vec<(i64, f64)> = rs_db
        .query_rows_prepared(&mut prep, (2.5_f64, 5_i64))
        .expect("query_rows_prepared")
        .mapped(|r| Ok((r.get::<i64>(0)?, r.get::<f64>(1)?)))
        .collect::<Result<Vec<_>, _>>()
        .expect("collect prep");
    assert_eq!(updated, vec![(5, 42.5)]);

    rs_db
        .with_transaction(|tx| {
            let deleted: Vec<i64> = tx
                .query_rows("DELETE FROM rtest WHERE id = ? RETURNING id;", (6_i64,))?
                .mapped(|r| r.get::<i64>(0))
                .collect::<Result<Vec<_>, _>>()?;
            assert_eq!(deleted, vec![6]);
            Ok(())
        })
        .expect("tx returning");

    // Aggregate, subquery, and TABLE.* wildcard in RETURNING must be rejected.
    assert!(
        rs_db
            .execute("INSERT INTO rtest (name) VALUES ('bad') RETURNING COUNT(*);")
            .is_err()
    );
    assert!(
        rs_db
            .execute("INSERT INTO rtest (name) VALUES ('bad') RETURNING (SELECT 1);")
            .is_err()
    );
    assert!(
        rs_db
            .execute("INSERT INTO rtest (name) VALUES ('bad') RETURNING rtest.*;")
            .is_err()
    );
}
