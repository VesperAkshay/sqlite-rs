//! Differential and regression tests for `N6.1-A` write-path optimizations.

#![allow(missing_docs)]

mod common;

use std::fmt::Write as _;
use std::process::Command;

use sqlite_core::{Database, ExecutionResult, Value};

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

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("sqlite_rs_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn format_rs_result(res: &ExecutionResult) -> String {
    let ExecutionResult::Query(q) = res else {
        return String::new();
    };
    let mut out = String::new();
    for (r_idx, row) in q.rows.iter().enumerate() {
        if r_idx > 0 {
            out.push('\n');
        }
        for (c_idx, val) in row.iter().enumerate() {
            if c_idx > 0 {
                out.push('|');
            }
            match val {
                Value::Null => {}
                Value::Integer(i) => {
                    let _ = write!(out, "{i}");
                }
                Value::Real(f) => {
                    let _ = write!(out, "{f}");
                }
                Value::Text(s) => out.push_str(s),
                Value::Blob(b) => out.push_str(&String::from_utf8_lossy(b)),
            }
        }
    }
    out
}

#[test]
fn max_table_rowid_cache_invalidation_differential() {
    let dir = temp_dir("n61a_max_rowid");
    let rs_path = dir.join("rs.db");
    let c_path = dir.join("c.db");

    let setup = "
        CREATE TABLE t(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, v INTEGER CHECK(v > 0));
        INSERT INTO t VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3);
    ";
    let mut db =
        Database::open_or_create(&rs_path, sqlite_storage::PageSize::new(4096).expect("ps"))
            .expect("open rs");
    db.execute(setup).expect("setup rs");
    run_sqlite3(&c_path, setup).expect("setup c");

    // 1. Delete max rowid inside explicit transaction, then insert NULL rowid.
    db.transaction(|tx| -> Result<(), sqlite_core::EngineError> {
        tx.execute("DELETE FROM t WHERE id = 3;")?;
        tx.execute("INSERT INTO t(id, u, v) VALUES (NULL, 40, 4);")?;
        // 2. Update rowid downward, then insert NULL rowid.
        tx.execute("UPDATE t SET id = 10 WHERE id = 2;")?;
        tx.execute("UPDATE t SET id = 2 WHERE id = 10;")?;
        tx.execute("INSERT INTO t(id, u, v) VALUES (NULL, 50, 5);")?;
        // 3. Rolled-back multi-row UPSERT (row 1 inserts id=5, row 2 fails CHECK -> rollback).
        let err = tx.execute(
            "INSERT INTO t(id, u, v) VALUES (NULL, 60, 6), (NULL, 10, -1)
             ON CONFLICT(u) DO UPDATE SET v = excluded.v;",
        );
        assert!(err.is_err(), "CHECK failure should roll back UPSERT");
        tx.execute("INSERT INTO t(id, u, v) VALUES (NULL, 70, 7);")?;
        Ok(())
    })
    .expect("tx");

    let c_script = "
        BEGIN;
        DELETE FROM t WHERE id = 3;
        INSERT INTO t(id, u, v) VALUES (NULL, 40, 4);
        UPDATE t SET id = 10 WHERE id = 2;
        UPDATE t SET id = 2 WHERE id = 10;
        INSERT INTO t(id, u, v) VALUES (NULL, 50, 5);
        SAVEPOINT sp;
        INSERT INTO t(id, u, v) VALUES (NULL, 60, 6), (NULL, 10, -1)
         ON CONFLICT(u) DO UPDATE SET v = excluded.v;
    ";
    let _ = run_sqlite3(&c_path, c_script); // fails on CHECK
    // Run exact sequence without the failing statement in C to match statement-level rollback:
    let c_path2 = dir.join("c2.db");
    run_sqlite3(
        &c_path2,
        "
        CREATE TABLE t(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, v INTEGER CHECK(v > 0));
        INSERT INTO t VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3);
        BEGIN;
        DELETE FROM t WHERE id = 3;
        INSERT INTO t(id, u, v) VALUES (NULL, 40, 4);
        UPDATE t SET id = 10 WHERE id = 2;
        UPDATE t SET id = 2 WHERE id = 10;
        INSERT INTO t(id, u, v) VALUES (NULL, 50, 5);
        INSERT INTO t(id, u, v) VALUES (NULL, 70, 7);
        COMMIT;
    ",
    )
    .expect("c2");

    let rs_rows = format_rs_result(
        &db.execute("SELECT id, u, v FROM t ORDER BY id;")
            .expect("rs select")[0],
    );
    let c_rows = run_sqlite3(&c_path2, "SELECT id, u, v FROM t ORDER BY id;").expect("c select");
    assert_eq!(rs_rows, c_rows);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn autocommit_multirow_insert_rollback_on_row2() {
    let dir = temp_dir("n61a_autocommit");
    let rs_path = dir.join("rs.db");
    let mut db =
        Database::open_or_create(&rs_path, sqlite_storage::PageSize::new(4096).expect("ps"))
            .expect("open");
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER CHECK(v > 0));")
        .expect("create");

    let err = db.execute("INSERT INTO t VALUES (1, 10), (2, -5);");
    assert!(err.is_err(), "row 2 CHECK should fail");
    let count: i64 = db
        .query_row("SELECT COUNT(*) FROM t;", (), |r| r.get(0))
        .expect("count");
    assert_eq!(count, 0, "autocommit failure must leave 0 rows");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn streaming_insert_select_and_halloween_differential() {
    let dir = temp_dir("n61a_ins_sel");
    let rs_path = dir.join("rs.db");
    let c_path = dir.join("c.db");

    let setup = "
        CREATE TABLE src(k INTEGER, v TEXT);
        INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c');
        CREATE TABLE dst(k INTEGER PRIMARY KEY, v TEXT CHECK(length(v) <= 2));
        CREATE TABLE self_t(x INTEGER);
        INSERT INTO self_t VALUES (1), (2), (3);
    ";
    let mut db =
        Database::open_or_create(&rs_path, sqlite_storage::PageSize::new(4096).expect("ps"))
            .expect("open rs");
    db.execute(setup).expect("setup rs");
    run_sqlite3(&c_path, setup).expect("setup c");

    // 1. Streaming non-overlapping INSERT INTO dst SELECT ... FROM src
    db.execute("INSERT INTO dst SELECT k, v FROM src ORDER BY k;")
        .expect("stream insert");
    run_sqlite3(&c_path, "INSERT INTO dst SELECT k, v FROM src ORDER BY k;")
        .expect("c stream insert");

    // 2. Mid-stream CHECK failure in explicit transaction rolls back the failing statement only.
    db.transaction(|tx| -> Result<(), sqlite_core::EngineError> {
        tx.execute("INSERT INTO src VALUES (4, 'ok'), (5, 'toolong');")?;
        let err = tx.execute("INSERT INTO dst SELECT k, v FROM src WHERE k >= 4;");
        assert!(err.is_err(), "row (5, 'toolong') must fail CHECK");
        Ok(())
    })
    .expect("tx");
    run_sqlite3(&c_path, "INSERT INTO src VALUES (4, 'ok'), (5, 'toolong');").expect("c ins src");

    // 3. Halloween protection: direct self-insert, CTE self-insert, and derived-table self-insert.
    let halloween = "
        INSERT INTO self_t SELECT x + 10 FROM self_t;
        INSERT INTO self_t SELECT y FROM (WITH c AS (SELECT x + 100 AS y FROM self_t) SELECT y FROM c);
        INSERT INTO self_t SELECT z FROM (SELECT x + 1000 AS z FROM self_t);
    ";
    db.execute(halloween).expect("rs halloween");
    run_sqlite3(&c_path, halloween).expect("c halloween");

    let rs_dst = format_rs_result(
        &db.execute("SELECT k, v FROM dst ORDER BY k;")
            .expect("rs dst")[0],
    );
    let c_dst = run_sqlite3(&c_path, "SELECT k, v FROM dst ORDER BY k;").expect("c dst");
    assert_eq!(rs_dst, c_dst);

    let rs_self = format_rs_result(
        &db.execute("SELECT x FROM self_t ORDER BY x;")
            .expect("rs self")[0],
    );
    let c_self = run_sqlite3(&c_path, "SELECT x FROM self_t ORDER BY x;").expect("c self");
    assert_eq!(rs_self, c_self);

    let _ = std::fs::remove_dir_all(&dir);
}
