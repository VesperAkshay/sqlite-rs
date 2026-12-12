//! Differential regression tests for `v0.5.1-B` SQL, planner, executor, aggregate, and API fixes.

#![allow(missing_docs)]

mod common;

use std::fmt::Write as _;
use std::process::Command;

use sqlite_core::{Database, EngineError, ExecutionResult, FromSql, Value};
use sqlite_storage::PageSize;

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

fn sqlite3_version_at_least(req_major: u64, req_minor: u64, req_patch: u64) -> bool {
    let bin = common::resolve_sqlite3_bin();
    let Ok(out) = Command::new(&bin)
        .arg(":memory:")
        .arg("-batch")
        .arg("-noheader")
        .arg("SELECT sqlite_version();")
        .output()
    else {
        return false;
    };
    if !out.status.success() {
        return false;
    }
    let ver = String::from_utf8_lossy(&out.stdout);
    let mut parts = ver.trim().split('.');
    let major = parts
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let minor = parts
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let patch = parts
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    (major, minor, patch) >= (req_major, req_minor, req_patch)
}

fn format_rows(rows: &[Vec<Value>]) -> String {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|v| match v {
                    Value::Null => String::new(),
                    Value::Integer(i) => i.to_string(),
                    Value::Real(f) => format!("{f}"),
                    Value::Text(s) => s.clone(),
                    Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn assert_differential(setup: &[&str], query: &str) {
    let dir = std::env::temp_dir().join(format!(
        "sqlite_rs_v051b_diff_{}_{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let rs_db = dir.join("rs.db");
    let c_db = dir.join("c.db");

    let mut db = Database::create(&rs_db, PageSize::new(4096).unwrap()).unwrap();
    let mut c_script = String::new();
    for stmt in setup {
        db.execute(stmt).unwrap();
        c_script.push_str(stmt);
        c_script.push('\n');
    }
    c_script.push_str(query);
    c_script.push('\n');

    let rs_res = db.query(query).map(|qr| format_rows(&qr.rows));
    let c_res = run_sqlite3(&c_db, &c_script);

    match (rs_res, c_res) {
        (Ok(rs_out), Ok(c_out)) => assert_eq!(rs_out, c_out, "query mismatch for: {query}"),
        (Err(_), Err(_)) => {}
        (rs, c) => panic!("parity mismatch for `{query}`: rs={rs:?}, sqlite3={c:?}"),
    }

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bug06_rows_and_query_row_bind_session_counters() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    db.execute("INSERT INTO t (v) VALUES ('a'), ('b'), ('c');")
        .unwrap();

    let (last_id, chg) = db
        .query_row("SELECT last_insert_rowid(), changes();", (), |row| {
            Ok((row.get::<i64>(0)?, row.get::<i64>(1)?))
        })
        .unwrap();
    assert_eq!((last_id, chg), (3, 3));

    // Also verify Rows / MappedRows streaming cursor.
    let mut rows = db
        .query_rows("SELECT last_insert_rowid(), changes();", ())
        .unwrap();
    let row = rows.next_row().unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 3);
    assert_eq!(row.get::<i64>(1).unwrap(), 3);
    drop(rows);

    // Also verify TransactionSession and ReadSession.
    db.with_transaction(|tx| {
        tx.execute("INSERT INTO t (v) VALUES ('d');")?;
        let pair = tx.query_row("SELECT last_insert_rowid(), changes();", (), |r| {
            Ok((r.get::<i64>(0)?, r.get::<i64>(1)?))
        })?;
        assert_eq!(pair, (4, 1));
        Ok(())
    })
    .unwrap();

    let pair = db
        .read_transaction(|rx| {
            rx.query_row("SELECT last_insert_rowid(), changes();", (), |r| {
                Ok((r.get::<i64>(0)?, r.get::<i64>(1)?))
            })
        })
        .unwrap();
    assert_eq!(pair, (4, 1));
}

#[test]
fn bug07_correlated_inner_hash_and_index_nested_loop_joins() {
    let setup = [
        "CREATE TABLE a (id INT, x INT);",
        "CREATE TABLE b (id INT, y INT);",
        "CREATE TABLE c (id INT, x INT);",
        "CREATE INDEX idx_c_id ON c(id);",
        "INSERT INTO a VALUES (1, 10), (2, 20), (3, 30);",
        "INSERT INTO b VALUES (1, 100), (2, 200);",
        "INSERT INTO c VALUES (1, 10), (2, 999);",
    ];
    // Residual predicate `c.x = a.x` inside a correlated EXISTS over a join.
    assert_differential(
        &setup,
        "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON b.id = c.id AND c.x = a.x) ORDER BY a.id;",
    );
    // Also test with unindexed tables so HashJoinStream is chosen.
    let setup_hash = [
        "CREATE TABLE a (id INT, x INT);",
        "CREATE TABLE b (id INT, y INT);",
        "CREATE TABLE c (id INT, x INT);",
        "INSERT INTO a VALUES (1, 10), (2, 20), (3, 30);",
        "INSERT INTO b VALUES (1, 100), (2, 200), (3, 300);",
        "INSERT INTO c VALUES (1, 10), (2, 999), (3, 30);",
    ];
    assert_differential(
        &setup_hash,
        "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON b.id = c.id AND c.x = a.x) ORDER BY a.id;",
    );
}

#[test]
fn bug08_covering_index_collects_group_by_having_and_correlated_subquery_cols() {
    let setup = [
        "CREATE TABLE t (a INT, b INT, c INT);",
        "CREATE INDEX idx_t_a ON t(a);",
        "CREATE TABLE u (k INT);",
        "INSERT INTO t VALUES (1, 10, 100), (1, 20, 200), (2, 30, 300);",
        "INSERT INTO u VALUES (10), (30);",
    ];
    // `b` is in GROUP BY / HAVING and not in `idx_t_a` -> must NOT treat `idx_t_a` as covering!
    assert_differential(
        &setup,
        "SELECT a, COUNT(*) FROM t WHERE a >= 1 GROUP BY a, b HAVING b > 15 ORDER BY a, b;",
    );
    // `b` is only referenced inside a correlated subquery in WHERE -> must NOT treat `idx_t_a` as covering!
    assert_differential(
        &setup,
        "SELECT a FROM t WHERE a >= 1 AND EXISTS (SELECT 1 FROM u WHERE u.k = t.b) ORDER BY a;",
    );
}

#[test]
fn bug09_three_level_correlated_subquery_propagates_correlation() {
    let setup = [
        "CREATE TABLE t1 (a INT);",
        "CREATE TABLE t2 (b INT);",
        "CREATE TABLE t3 (c INT);",
        "INSERT INTO t1 VALUES (1), (2), (3);",
        "INSERT INTO t2 VALUES (10), (20);",
        "INSERT INTO t3 VALUES (1), (3);",
    ];
    assert_differential(
        &setup,
        "SELECT t1.a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE EXISTS (SELECT 1 FROM t3 WHERE t3.c = t1.a)) ORDER BY t1.a;",
    );
}

#[test]
fn bug10_and_11_upsert_excluded_in_functions_and_duplicate_conflict_targets() {
    let setup = [
        "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE, name TEXT);",
        "INSERT INTO users VALUES (1, 'a@x', 'alice');",
        "INSERT INTO users VALUES (1, 'a@x', 'bob') ON CONFLICT(id) DO UPDATE SET name = UPPER(excluded.name);",
    ];
    assert_differential(&setup, "SELECT id, email, name FROM users ORDER BY id;");

    // Bug #11: ON CONFLICT(a, a) must NOT match UNIQUE(a, b).
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE p (a INT, b INT, UNIQUE(a, b));")
        .unwrap();
    let err = db
        .execute("INSERT INTO p VALUES (1, 2) ON CONFLICT(a, a) DO NOTHING;")
        .unwrap_err();
    assert!(
        err.to_string().contains("ON CONFLICT"),
        "expected ON CONFLICT mismatch error, got {err}"
    );
}

#[test]
fn bug12_alter_add_column_validates_check_and_existing_rows() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t (a INT);").unwrap();
    db.execute("INSERT INTO t VALUES (1);").unwrap();

    // Unknown column in CHECK must fail.
    assert!(
        db.execute("ALTER TABLE t ADD COLUMN b INT CHECK (missing_col > 0);")
            .is_err()
    );
    // Bound parameter in CHECK must fail.
    assert!(
        db.execute("ALTER TABLE t ADD COLUMN b INT CHECK (b > ?);")
            .is_err()
    );
    // Existing row failing DEFAULT + CHECK must fail.
    assert!(
        db.execute("ALTER TABLE t ADD COLUMN b INT DEFAULT -5 CHECK (b > 0);")
            .is_err()
    );
    // Existing row failing CHECK on another column must fail.
    assert!(
        db.execute("ALTER TABLE t ADD COLUMN b INT CHECK (a > 10);")
            .is_err()
    );
    // Valid ADD COLUMN CHECK succeeds and enforces on future inserts.
    db.execute("ALTER TABLE t ADD COLUMN b INT DEFAULT 5 CHECK (b > 0);")
        .unwrap();
    assert!(db.execute("INSERT INTO t VALUES (2, -1);").is_err());
    assert_eq!(
        db.query("SELECT a, b FROM t;").unwrap().rows,
        vec![vec![Value::Integer(1), Value::Integer(5)]]
    );
}

#[test]
fn medium_sql_fixes_differential_parity() {
    // 1. ALTER TABLE RENAME TO with qualified CHECK.
    // Older system `sqlite3` (e.g. macOS < 3.54) rejects table-qualified CHECK on RENAME;
    // SQLite 3.54+ / 3.55.0 rewrites `t1.a` to `"t2".a` and succeeds.
    if sqlite3_version_at_least(3, 54, 0) {
        assert_differential(
            &[
                "CREATE TABLE t1 (a INT, CHECK (t1.a > 0));",
                "INSERT INTO t1 VALUES (1);",
                "ALTER TABLE t1 RENAME TO t2;",
            ],
            "SELECT a FROM t2;",
        );
    }
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t1 (a INT, CHECK (t1.a > 0));")
        .unwrap();
    db.execute("INSERT INTO t1 VALUES (1);").unwrap();
    db.execute("ALTER TABLE t1 RENAME TO t2;").unwrap();
    assert_eq!(
        db.query("SELECT a FROM t2;").unwrap().rows,
        vec![vec![Value::Integer(1)]]
    );
    assert!(db.execute("INSERT INTO t2 VALUES (-1);").is_err());

    // 2. Duplicate PRIMARY KEY constraints rejected.
    assert!(
        db.execute("CREATE TABLE dup1 (a INT PRIMARY KEY, b INT, PRIMARY KEY(b));")
            .is_err()
    );
    assert!(
        db.execute("CREATE TABLE dup2 (a INT, b INT, PRIMARY KEY(a), PRIMARY KEY(b));")
            .is_err()
    );

    // 3. WITH RECURSIVE > 2 UNION ALL arms.
    assert_differential(
        &[],
        "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT x+1 FROM cnt WHERE x<4) SELECT x FROM cnt;",
    );
    assert_differential(
        &[],
        "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x<3 UNION ALL SELECT 10) SELECT x FROM cnt;",
    );

    // 4. ORDER BY / HAVING ambiguity vs projection aliases.
    let join_setup = [
        "CREATE TABLE a (x INT);",
        "CREATE TABLE b (x INT);",
        "INSERT INTO a VALUES (1), (2);",
        "INSERT INTO b VALUES (10), (20);",
    ];
    assert_differential(&join_setup, "SELECT a.x AS x FROM a JOIN b ORDER BY x;");
    assert_differential(&join_setup, "SELECT a.x AS x FROM a JOIN b ORDER BY x + 1;");
    assert_differential(
        &join_setup,
        "SELECT a.x AS x FROM a JOIN b GROUP BY a.x HAVING x > 1;",
    );
    assert_differential(
        &join_setup,
        "SELECT a.x AS z FROM a JOIN b GROUP BY a.x HAVING z > 1;",
    );

    // 5. Non-reserved keywords (`key`, `plan`, `query`) in implicit aliases, `t.*`, functions.
    assert_differential(
        &["CREATE TABLE t (x INT);", "INSERT INTO t VALUES (7);"],
        "SELECT 1 key, 2 plan, 3 query, key.* FROM t AS key;",
    );

    // 6. FromSql strictness: f32 overflow + u64/usize.
    let overflow_val = Value::Real(1e40_f64);
    assert!(matches!(
        f32::from_sql(&overflow_val),
        Err(EngineError::TypeMismatch { .. })
    ));
    assert_eq!(u64::from_sql(&Value::Integer(42)).unwrap(), 42);
    assert!(matches!(
        u64::from_sql(&Value::Integer(-1)),
        Err(EngineError::TypeMismatch { .. })
    ));
    assert_eq!(usize::from_sql(&Value::Integer(99)).unwrap(), 99);
    assert!(matches!(
        usize::from_sql(&Value::Integer(-5)),
        Err(EngineError::TypeMismatch { .. })
    ));

    // 7. Hash-based COUNT(DISTINCT) / SUM(DISTINCT) parity on larger input.
    let mut big_setup = vec!["CREATE TABLE nums (v INT);".to_owned()];
    let mut vals = String::from("INSERT INTO nums VALUES ");
    for i in 0..300 {
        if i > 0 {
            vals.push(',');
        }
        let _ = write!(vals, "({})", i % 50);
    }
    vals.push(';');
    big_setup.push(vals);
    let setup_refs: Vec<&str> = big_setup.iter().map(String::as_str).collect();
    assert_differential(
        &setup_refs,
        "SELECT COUNT(DISTINCT v), SUM(DISTINCT v) FROM nums;",
    );
    let mut db2 = Database::open_in_memory().unwrap();
    db2.execute("CREATE TABLE mix (v); INSERT INTO mix VALUES (1), (1.0), ('1'), (2);")
        .unwrap();
    assert_eq!(
        db2.query("SELECT COUNT(DISTINCT v), SUM(DISTINCT v) FROM mix;")
            .unwrap()
            .rows,
        vec![vec![Value::Integer(3), Value::Integer(4)]]
    );
    let _ = ExecutionResult::Ok;
}
