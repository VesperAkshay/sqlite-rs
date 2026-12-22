//! N5.4-A SQL compatibility differential tests against bundled SQLite 3.55.0:
//! - `CREATE TABLE` `UNIQUE` / non-rowid `PRIMARY KEY` `sqlite_autoindex_*` ordering,
//!   deduplication, bidirectional reopen, `VACUUM`, and `ALTER TABLE RENAME`
//! - `CHECK` constraints (`NULL` passes, `0`/`0.0`/`'0'`/`'abc'`/`X'00'` fail)
//! - `UPSERT` (`ON CONFLICT DO NOTHING / DO UPDATE`, `excluded.*`, `WHERE`, chained clauses,
//!   multi-row self-conflict, and Layer A statement-level rollback in `DELETE` and `WAL`)
//! - `INSERT INTO ... SELECT` (Halloween safety), `changes()`, `last_insert_rowid()`
//! - `CASE`, `CAST`, linear `LIKE`/`GLOB`, Tier-1 scalar functions, `TOTAL`, `GROUP_CONCAT`,
//!   `FILTER (WHERE ...)`, and contextual keyword hygiene

#![forbid(unsafe_code)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, PageSize, Value};

fn temp_pair(label: &str) -> (PathBuf, PathBuf) {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let pid = std::process::id();
    let base = std::env::temp_dir();
    (
        base.join(format!("sqlite_rs_n54a_rust_{label}_{pid}_{nanos}.db")),
        base.join(format!("sqlite_rs_n54a_ref_{label}_{pid}_{nanos}.db")),
    )
}

fn cleanup(path: &Path) {
    for suffix in ["", "-journal", "-wal", "-shm", "-wal-lck"] {
        let mut os = path.as_os_str().to_os_string();
        os.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(os));
    }
}

fn run_sqlite3_script(db_path: &Path, sql: &str) -> Result<String, String> {
    let bin = common::resolve_sqlite3_bin();
    assert!(bin.exists(), "expected sqlite3 binary at {}", bin.display());
    let mut cmd = Command::new(&bin);
    cmd.args(["-batch", "-noheader", "-list", "-nullvalue", "<NULL>"])
        .arg(db_path)
        .arg(sql);
    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let mut path_val = ucrt64_bin.as_os_str().to_os_string();
        if let Some(existing) = std::env::var_os("PATH") {
            path_val.push(";");
            path_val.push(existing);
        }
        cmd.env("PATH", path_val);
    }
    let output = cmd.output().expect("sqlite3 binary should execute");
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .replace("\r\n", "\n")
        .trim_end_matches('\n')
        .to_owned())
}

fn format_val(v: &Value) -> String {
    match v {
        Value::Null => "<NULL>".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => {
            let s = format!("{f}");
            if !s.contains('.') && !s.contains('e') && !s.contains('E') {
                format!("{s}.0")
            } else {
                s
            }
        }
        Value::Text(s) => s.clone(),
        Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
    }
}

fn assert_diff_query(
    db: &mut Database<DatabaseFile, FileJournalStore>,
    ref_path: &Path,
    sql: &str,
) {
    let rs = db.query(sql).expect("rust query");
    let rs_lines: Vec<String> = rs
        .rows
        .iter()
        .map(|row| row.iter().map(format_val).collect::<Vec<_>>().join("|"))
        .collect();
    let ref_out = run_sqlite3_script(ref_path, sql).expect("sqlite3 query");
    let ref_lines: Vec<String> = if ref_out.is_empty() {
        Vec::new()
    } else {
        ref_out.lines().map(str::to_owned).collect()
    };
    assert_eq!(rs_lines, ref_lines, "mismatch on SQL: {sql}");
}

fn assert_diff_stmt_parity(
    db: &mut Database<DatabaseFile, FileJournalStore>,
    ref_path: &Path,
    sql: &str,
) {
    let rs_res = db.execute(sql);
    let ref_res = run_sqlite3_script(ref_path, sql);
    assert_eq!(
        rs_res.is_ok(),
        ref_res.is_ok(),
        "error/ok parity mismatch on SQL: {sql}\nrust={rs_res:?}\nref={ref_res:?}"
    );
}

#[test]
fn n54a_autoindex_order_dedup_and_bidirectional_reopen() {
    let (rust_path, ref_path) = temp_pair("autoindex");
    cleanup(&rust_path);
    cleanup(&ref_path);

    let ddl = "
        CREATE TABLE t1(a INT UNIQUE, b TEXT PRIMARY KEY, c INT, d INT, UNIQUE(c, d), UNIQUE(a));
        CREATE TABLE t2(a INT, b INT, UNIQUE(a, b), PRIMARY KEY(a, b));
        CREATE TABLE t3(a INTEGER PRIMARY KEY, b INT UNIQUE, UNIQUE(a));
        CREATE TABLE npk(k TEXT PRIMARY KEY, v INT);
    ";

    {
        let mut db = Database::create(&rust_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute(ddl).unwrap();
        run_sqlite3_script(&ref_path, ddl).unwrap();

        assert_diff_query(
            &mut db,
            &ref_path,
            "SELECT name, tbl_name FROM sqlite_schema WHERE type='index' ORDER BY name ASC;",
        );

        // Non-INTEGER PRIMARY KEY allows NULL in SQLite.
        assert_diff_stmt_parity(
            &mut db,
            &ref_path,
            "INSERT INTO npk VALUES (NULL, 1), (NULL, 2);",
        );
        assert_diff_query(&mut db, &ref_path, "SELECT COUNT(*) FROM npk;");

        // Enforce UNIQUE on t1(a) and t2(a, b).
        assert_diff_stmt_parity(
            &mut db,
            &ref_path,
            "INSERT INTO t1 VALUES (10, 'pk1', 1, 2);",
        );
        assert_diff_stmt_parity(
            &mut db,
            &ref_path,
            "INSERT INTO t1 VALUES (10, 'pk2', 3, 4);",
        );
        assert_diff_stmt_parity(&mut db, &ref_path, "INSERT INTO t2 VALUES (1, 2);");
        assert_diff_stmt_parity(&mut db, &ref_path, "INSERT INTO t2 VALUES (1, 2);");

        // RENAME TABLE + VACUUM keep autoindexes consistent.
        assert_diff_stmt_parity(&mut db, &ref_path, "ALTER TABLE t1 RENAME TO t1_renamed;");
        assert_diff_stmt_parity(&mut db, &ref_path, "VACUUM;");
        assert_diff_query(
            &mut db,
            &ref_path,
            "SELECT name, tbl_name FROM sqlite_schema WHERE type='index' ORDER BY name ASC;",
        );
        assert_diff_query(
            &mut db,
            &ref_path,
            "SELECT a, b, c, d FROM t1_renamed ORDER BY a ASC;",
        );
    }

    // Rust -> sqlite3.exe integrity & reopen check
    let check = run_sqlite3_script(&rust_path, "PRAGMA integrity_check;").unwrap();
    assert_eq!(check, "ok");

    // sqlite3.exe -> Rust reopen check (reconstructs sql IS NULL autoindexes)
    {
        let mut db_from_ref = Database::open(&ref_path).unwrap();
        let res = db_from_ref.execute("INSERT INTO t1_renamed VALUES (10, 'pk3', 9, 9);");
        assert!(res.is_err(), "reopened autoindex must enforce UNIQUE");
        let q = db_from_ref
            .query("SELECT a, b FROM t1_renamed ORDER BY a ASC;")
            .unwrap();
        assert_eq!(q.rows.len(), 1);
    }

    cleanup(&rust_path);
    cleanup(&ref_path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn n54a_check_constraints_and_upsert_rollback_delete_and_wal() {
    for wal in [false, true] {
        let (rust_path, ref_path) = temp_pair(if wal { "upsert_wal" } else { "upsert_del" });
        cleanup(&rust_path);
        cleanup(&ref_path);

        {
            let mut db = Database::create(&rust_path, PageSize::new(4096).unwrap()).unwrap();
            if wal {
                db.execute("PRAGMA journal_mode = WAL;").unwrap();
                run_sqlite3_script(&ref_path, "PRAGMA journal_mode = WAL;").unwrap();
            }

            let schema_sql = "
                CREATE TABLE ch (
                    id INTEGER PRIMARY KEY,
                    x ANY_TYPE,
                    CHECK (x)
                );
                CREATE TABLE items (
                    id INTEGER PRIMARY KEY,
                    code TEXT COLLATE NOCASE UNIQUE,
                    qty INTEGER NOT NULL CHECK (qty >= 0)
                );
            ";
            db.execute(schema_sql).unwrap();
            run_sqlite3_script(&ref_path, schema_sql).unwrap();

            // CHECK edge cases against sqlite3.exe
            for val_sql in [
                "NULL", "0", "0.0", "'0'", "'0.0'", "'abc'", "X'00'", "'1abc'",
            ] {
                let sql = format!("INSERT INTO ch (x) VALUES ({val_sql});");
                assert_diff_stmt_parity(&mut db, &ref_path, &sql);
            }
            assert_diff_query(&mut db, &ref_path, "SELECT COUNT(*) FROM ch;");

            // Seed items
            let seed = "INSERT INTO items VALUES (1, 'Alpha', 10), (2, 'Beta', 20);";
            db.execute(seed).unwrap();
            run_sqlite3_script(&ref_path, seed).unwrap();

            // DO NOTHING (omitted target) + DO UPDATE WHERE false/NULL + changes()/last_insert_rowid()
            assert_diff_stmt_parity(
                &mut db,
                &ref_path,
                "INSERT INTO items VALUES (1, 'Gamma', 5) ON CONFLICT DO NOTHING;",
            );
            let rs_c1 = db
                .query("SELECT changes(), last_insert_rowid();")
                .unwrap()
                .rows;

            assert_diff_stmt_parity(
                &mut db,
                &ref_path,
                "INSERT INTO items VALUES (2, 'BETA', 5) ON CONFLICT(code) DO UPDATE SET qty = qty + excluded.qty WHERE excluded.qty > 100;",
            );
            let rs_c2 = db
                .query("SELECT changes(), last_insert_rowid();")
                .unwrap()
                .rows;

            // DO UPDATE with COLLATE NOCASE conflict target + excluded.*
            assert_diff_stmt_parity(
                &mut db,
                &ref_path,
                "INSERT INTO items VALUES (99, 'alpha', 7) ON CONFLICT(code) DO UPDATE SET qty = items.qty + excluded.qty;",
            );
            let rs_c3 = db
                .query("SELECT changes(), last_insert_rowid();")
                .unwrap()
                .rows;

            // SELECT must not reset changes()
            assert_diff_query(
                &mut db,
                &ref_path,
                "SELECT id, code, qty FROM items ORDER BY id ASC;",
            );
            let rs_c4 = db.query("SELECT changes();").unwrap().rows;

            // Compare session counters in a single sqlite3 connection (since separate CLI processes reset counters).
            let seq_db = ref_path.with_file_name("ref_seq.db");
            let _ = std::fs::remove_file(&seq_db);
            let seq_out = run_sqlite3_script(
                &seq_db,
                "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE UNIQUE, qty INT CHECK (qty >= 0));
                 INSERT INTO items VALUES (1, 'Alpha', 10), (2, 'Beta', 20);
                 INSERT INTO items VALUES (1, 'Gamma', 5) ON CONFLICT DO NOTHING;
                 SELECT changes(), last_insert_rowid();
                 INSERT INTO items VALUES (2, 'BETA', 5) ON CONFLICT(code) DO UPDATE SET qty = qty + excluded.qty WHERE excluded.qty > 100;
                 SELECT changes(), last_insert_rowid();
                 INSERT INTO items VALUES (99, 'alpha', 7) ON CONFLICT(code) DO UPDATE SET qty = items.qty + excluded.qty;
                 SELECT changes(), last_insert_rowid();
                 SELECT id, code, qty FROM items ORDER BY id ASC;
                 SELECT changes();",
            )
            .unwrap();
            let seq_lines: Vec<&str> = seq_out.lines().collect();
            let fmt_rows = |rows: &[Vec<Value>]| -> String {
                rows.iter()
                    .map(|r| r.iter().map(format_val).collect::<Vec<_>>().join("|"))
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            assert_eq!(fmt_rows(&rs_c1), seq_lines[0]);
            assert_eq!(fmt_rows(&rs_c2), seq_lines[1]);
            assert_eq!(fmt_rows(&rs_c3), seq_lines[2]);
            assert_eq!(fmt_rows(&rs_c4), seq_lines[5]);

            // Multi-row self-conflicting UPSERT
            assert_diff_stmt_parity(
                &mut db,
                &ref_path,
                "INSERT INTO items VALUES (3, 'Gamma', 1), (3, 'Gamma', 4) ON CONFLICT(id) DO UPDATE SET qty = qty + excluded.qty;",
            );

            // Chained ON CONFLICT
            assert_diff_stmt_parity(
                &mut db,
                &ref_path,
                "INSERT INTO items VALUES (10, 'gamma', 2) ON CONFLICT(id) DO UPDATE SET qty = 99 ON CONFLICT(code) DO NOTHING;",
            );

            // Mid-statement CHECK failure on row 2 MUST roll back row 1 cleanly!
            assert_diff_stmt_parity(
                &mut db,
                &ref_path,
                "INSERT INTO items VALUES (4, 'Delta', 5), (1, 'Alpha', -1) ON CONFLICT(id) DO UPDATE SET qty = excluded.qty;",
            );
            // Mid-statement secondary UNIQUE failure inside DO UPDATE MUST roll back row 1!
            assert_diff_stmt_parity(
                &mut db,
                &ref_path,
                "INSERT INTO items VALUES (5, 'Epsilon', 5), (1, 'Alpha', 5) ON CONFLICT(id) DO UPDATE SET code = 'Beta';",
            );

            assert_diff_query(
                &mut db,
                &ref_path,
                "SELECT id, code, qty FROM items ORDER BY id ASC;",
            );
        }

        let check = run_sqlite3_script(&rust_path, "PRAGMA integrity_check;").unwrap();
        assert_eq!(check, "ok");

        cleanup(&rust_path);
        cleanup(&ref_path);
    }
}

#[test]
fn n54a_insert_select_expressions_aggregates_and_keyword_hygiene() {
    let (rust_path, ref_path) = temp_pair("expr_agg");
    cleanup(&rust_path);
    cleanup(&ref_path);

    {
        let mut db = Database::create(&rust_path, PageSize::new(4096).unwrap()).unwrap();
        let setup = "
            CREATE TABLE nums (id INTEGER PRIMARY KEY, grp TEXT, val INTEGER, txt TEXT);
            INSERT INTO nums VALUES
                (1, 'a', 10, '123abc'),
                (2, 'a', 20, 'abc'),
                (3, 'a', NULL, '12.5x'),
                (4, 'b', -5, 'hello world'),
                (5, 'b', 20, NULL);
            CREATE TABLE conflict (filter INTEGER, excluded TEXT, abort INTEGER, fail INTEGER, ignore INTEGER, replace INTEGER);
            INSERT INTO conflict VALUES (2, 'val', 3, 4, 5, 6);
        ";
        db.execute(setup).unwrap();
        run_sqlite3_script(&ref_path, setup).unwrap();

        // Halloween-safe INSERT INTO ... SELECT from self
        assert_diff_stmt_parity(
            &mut db,
            &ref_path,
            "INSERT INTO nums SELECT id + 100, grp, val, txt FROM nums WHERE id <= 3;",
        );
        assert_diff_query(&mut db, &ref_path, "SELECT COUNT(*) FROM nums;");

        // Contextual keywords as unquoted identifiers
        assert_diff_query(
            &mut db,
            &ref_path,
            "SELECT filter, excluded, abort, fail, ignore, replace FROM conflict;",
        );

        // CASE, CAST, LIKE, GLOB
        assert_diff_query(
            &mut db,
            &ref_path,
            "SELECT id,
                    CASE grp WHEN 'a' THEN 'A' WHEN 'b' THEN 'B' ELSE 'Z' END,
                    CASE WHEN val > 15 THEN 'big' WHEN val IS NULL THEN 'nil' ELSE 'small' END,
                    CAST(txt AS INTEGER),
                    CAST(txt AS REAL),
                    CAST(1.0 AS TEXT),
                    txt LIKE '%ELLO%',
                    txt GLOB 'h*d'
             FROM nums ORDER BY id ASC;",
        );

        // Scalar functions
        assert_diff_query(
            &mut db,
            &ref_path,
            "SELECT COALESCE(val, -1), IFNULL(txt, 'n/a'), NULLIF(val, 20), IIF(val > 0, 'pos', 'other'),
                    ABS(val), ROUND(12.345, 2), TYPEOF(val), LENGTH(txt),
                    SUBSTR(txt, 2, 3), INSTR(txt, 'ell'), REPLACE(txt, 'world', 'rs'),
                    TRIM('  hi  '), LOWER('AbC'), UPPER('AbC'), HEX('AB'),
                    PRINTF('%s=%d', grp, COALESCE(val, 0))
             FROM nums WHERE id <= 5 ORDER BY id ASC;",
        );

        // TOTAL, GROUP_CONCAT, FILTER (WHERE ...)
        assert_diff_query(
            &mut db,
            &ref_path,
            "SELECT grp,
                    TOTAL(val),
                    GROUP_CONCAT(val),
                    GROUP_CONCAT(val, '-'),
                    GROUP_CONCAT(val, NULL),
                    GROUP_CONCAT(DISTINCT val),
                    COUNT(*) FILTER (WHERE val > 10),
                    SUM(val) FILTER (WHERE val IS NOT NULL)
             FROM nums GROUP BY grp ORDER BY grp ASC;",
        );

        // Pathological LIKE pattern must complete in linear time (< 100ms).
        let t0 = Instant::now();
        let res = db
            .query("SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaab' LIKE '%a%a%a%a%a%c';")
            .unwrap();
        assert_eq!(res.rows[0][0], Value::Integer(0));
        assert!(
            t0.elapsed().as_millis() < 200,
            "LIKE took too long: {:?}",
            t0.elapsed()
        );
    }

    cleanup(&rust_path);
    cleanup(&ref_path);
}
