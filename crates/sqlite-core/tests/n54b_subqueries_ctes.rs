//! N5.4-B SQL compatibility differential tests against bundled SQLite 3.55.0:
//! - Compound `SELECT` (`UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`, left-associative
//!   equal precedence, `NULL == NULL` & `1 == 1.0` dedup, compound `ORDER BY`/`LIMIT`/`OFFSET`)
//! - Derived tables in `FROM` (aliased, unaliased, joined, compound, correlated rejection)
//! - `IN` / `NOT IN (SELECT ...)` 4-case 3-valued `NULL` matrix, `COLLATE NOCASE`/affinity, multi-col rejection
//! - `EXISTS` / `NOT EXISTS` & scalar subqueries (`0`, `1`, `>1` rows, multi-col rejection)
//! - Correlated subqueries (single-level, 2-level nested, inner shadowing, prepared `?1` re-execution)
//! - `WITH` & `WITH RECURSIVE` CTEs (chaining, multi-ref, shadowing, rename, `[NOT] MATERIALIZED`,
//!   `WITH ... INSERT INTO ... SELECT`, hierarchy traversal, cycle dedup, runaway cap, non-linear/agg rejection)

#![forbid(unsafe_code)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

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
        base.join(format!("sqlite_rs_n54b_rust_{label}_{pid}_{nanos}.db")),
        base.join(format!("sqlite_rs_n54b_ref_{label}_{pid}_{nanos}.db")),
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

fn assert_diff_exec(db: &mut Database<DatabaseFile, FileJournalStore>, ref_path: &Path, sql: &str) {
    let rs = db.execute(sql);
    let rf = run_sqlite3_script(ref_path, sql);
    assert_eq!(
        rs.is_ok(),
        rf.is_ok(),
        "exec parity mismatch on `{sql}`:\nrust={rs:?}\nref={rf:?}"
    );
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

fn assert_diff_query_err_parity(
    db: &mut Database<DatabaseFile, FileJournalStore>,
    ref_path: &Path,
    sql: &str,
) {
    let rs = db.query(sql);
    let rf = run_sqlite3_script(ref_path, sql);
    assert!(
        rs.is_err() && rf.is_err(),
        "expected both engines to error on `{sql}`:\nrust={rs:?}\nref={rf:?}"
    );
}

#[test]
fn compound_select_precedence_null_dedup_and_order_limit_parity() {
    let (rust_path, ref_path) = temp_pair("compound");
    cleanup(&rust_path);
    cleanup(&ref_path);
    {
        let mut db =
            Database::create(&rust_path, PageSize::new(4096).expect("4096")).expect("create rust");
        let setup = [
            "CREATE TABLE a(x INT, y TEXT);",
            "CREATE TABLE b(x INT, y TEXT);",
            "CREATE TABLE c(x INT, y TEXT);",
            "INSERT INTO a VALUES (1, 'one'), (2, 'two'), (NULL, 'n1'), (NULL, 'n1');",
            "INSERT INTO b VALUES (2, 'two'), (3, 'three'), (NULL, 'n1'), (1, 'one');",
            "INSERT INTO c VALUES (2, 'two'), (3, 'three'), (4, 'four');",
        ];
        for s in setup {
            assert_diff_exec(&mut db, &ref_path, s);
        }

        let queries = [
            // Basic UNION / UNION ALL / INTERSECT / EXCEPT with NULL == NULL dedup
            "SELECT x, y FROM a UNION SELECT x, y FROM b ORDER BY 1, 2;",
            "SELECT x, y FROM a UNION ALL SELECT x, y FROM b ORDER BY 1, 2;",
            "SELECT x, y FROM a INTERSECT SELECT x, y FROM b ORDER BY 1, 2;",
            "SELECT x, y FROM a EXCEPT SELECT x, y FROM b ORDER BY 1, 2;",
            // Left-associative equal precedence: (a UNION b) INTERSECT c
            "SELECT x FROM a UNION SELECT x FROM b INTERSECT SELECT x FROM c ORDER BY 1;",
            // (a INTERSECT b) EXCEPT c
            "SELECT x FROM a INTERSECT SELECT x FROM b EXCEPT SELECT x FROM c ORDER BY 1;",
            // 1 == 1.0 exact numeric dedup in set ops
            "SELECT COUNT(*) FROM (SELECT 1 AS v UNION SELECT 1.0);",
            "SELECT 1 AS v INTERSECT SELECT 1.0;",
            "SELECT 1 AS v EXCEPT SELECT 1.0;",
            // Compound ORDER BY using leftmost column name + LIMIT + OFFSET
            "SELECT x AS k, y FROM a UNION ALL SELECT x, y FROM c ORDER BY k DESC, y ASC LIMIT 3 OFFSET 1;",
        ];
        for q in queries {
            assert_diff_query(&mut db, &ref_path, q);
        }

        // Error parity: column count mismatch, intermediate ORDER BY / LIMIT, out-of-range pos
        let bad_queries = [
            "SELECT x FROM a UNION SELECT x, y FROM b;",
            "SELECT x FROM a ORDER BY x UNION SELECT x FROM b;",
            "SELECT x FROM a LIMIT 1 UNION SELECT x FROM b;",
            "SELECT x FROM a UNION SELECT x FROM b ORDER BY 2;",
            "SELECT x FROM a UNION SELECT x FROM b ORDER BY nonexistent;",
        ];
        for q in bad_queries {
            assert_diff_query_err_parity(&mut db, &ref_path, q);
        }
    }
    cleanup(&rust_path);
    cleanup(&ref_path);
}

#[test]
fn subqueries_from_in_exists_scalar_and_correlated_parity() {
    let (rust_path, ref_path) = temp_pair("subqueries");
    cleanup(&rust_path);
    cleanup(&ref_path);
    {
        let mut db =
            Database::create(&rust_path, PageSize::new(4096).expect("4096")).expect("create rust");
        let setup = [
            "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, name TEXT COLLATE NOCASE);",
            "CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
            "CREATE TABLE t3(id INTEGER PRIMARY KEY, ref_id INTEGER, score INTEGER);",
            "INSERT INTO t1 VALUES (1, 10, 'Alpha'), (2, 20, 'Beta'), (3, NULL, 'Gamma'), (4, 30, 'Delta');",
            "INSERT INTO t2 VALUES (1, 10, 'alpha'), (2, NULL, 'BETA'), (3, 40, '10');",
            "INSERT INTO t3 VALUES (1, 1, 5), (2, 1, 15), (3, 2, 25);",
        ];
        for s in setup {
            assert_diff_exec(&mut db, &ref_path, s);
        }

        let queries = [
            // Derived tables in FROM (aliased, unaliased, joined, compound)
            "SELECT s.id, s.a FROM (SELECT id, a FROM t1 WHERE id <= 3) AS s ORDER BY s.id;",
            "SELECT id, name FROM (SELECT id, name FROM t1 WHERE id > 1) ORDER BY id;",
            "SELECT d1.id, d2.score FROM (SELECT id, a FROM t1) d1 INNER JOIN (SELECT ref_id, score FROM t3) d2 ON d1.id = d2.ref_id ORDER BY d1.id, d2.score;",
            "SELECT v FROM (SELECT 1 AS v UNION SELECT 2 UNION ALL SELECT 2) ORDER BY v;",
            // IN / NOT IN 4-case 3-valued NULL matrix
            "SELECT 1 IN (SELECT a FROM t2 WHERE 0), 1 NOT IN (SELECT a FROM t2 WHERE 0), NULL IN (SELECT a FROM t2 WHERE 0), NULL NOT IN (SELECT a FROM t2 WHERE 0), 1 NOT IN (SELECT NULL WHERE 0);",
            "SELECT NULL IN (SELECT a FROM t2), NULL NOT IN (SELECT a FROM t2);",
            "SELECT 10 IN (SELECT a FROM t2), 10 NOT IN (SELECT a FROM t2);",
            "SELECT 99 IN (SELECT a FROM t2), 99 NOT IN (SELECT a FROM t2);",
            "SELECT 99 IN (SELECT a FROM t2 WHERE a IS NOT NULL), 99 NOT IN (SELECT a FROM t2 WHERE a IS NOT NULL);",
            // COLLATE NOCASE & affinity parity in IN (SELECT ...)
            "SELECT id FROM t1 WHERE name IN (SELECT b FROM t2) ORDER BY id;",
            "SELECT id FROM t1 WHERE a IN (SELECT b FROM t2) ORDER BY id;",
            // EXISTS / NOT EXISTS (including SELECT NULL -> true)
            "SELECT EXISTS(SELECT NULL), NOT EXISTS(SELECT NULL), EXISTS(SELECT 1 WHERE 0), NOT EXISTS(SELECT 1 WHERE 0);",
            // Scalar subqueries (0, 1, >1 rows)
            "SELECT (SELECT a FROM t2 WHERE 0), (SELECT a FROM t2 WHERE id = 1), (SELECT a FROM t2 ORDER BY id);",
            // Correlated EXISTS, IN, Scalar, and 2-level nesting + inner shadowing
            "SELECT t1.id, (SELECT COUNT(*) FROM t3 WHERE t3.ref_id = t1.id), (SELECT MAX(score) FROM t3 WHERE t3.ref_id = t1.id) FROM t1 ORDER BY t1.id;",
            "SELECT id FROM t1 WHERE EXISTS (SELECT 1 FROM t3 WHERE t3.ref_id = t1.id AND t3.score > 10) ORDER BY id;",
            "SELECT id FROM t1 WHERE id IN (SELECT ref_id FROM t3 WHERE t3.score > t1.a) ORDER BY id;",
            // 2-level nested correlation
            "SELECT t1.id FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.id = t1.id AND EXISTS (SELECT 1 FROM t3 WHERE t3.ref_id = t1.id AND t3.score > t2.a)) ORDER BY t1.id;",
            // Inner column shadows outer column of same unqualified name
            "SELECT t1.id FROM t1 WHERE EXISTS (SELECT 1 FROM t3 WHERE id = 1 AND t3.ref_id = t1.id) ORDER BY t1.id;",
        ];
        for q in queries {
            assert_diff_query(&mut db, &ref_path, q);
        }

        // Prepared statement (?1) re-execution with both uncorrelated and correlated subqueries
        let mut prep = db
            .prepare("SELECT id FROM t1 WHERE a > (SELECT MIN(score) FROM t3 WHERE score >= ?1) AND EXISTS (SELECT 1 FROM t3 WHERE t3.ref_id = t1.id AND t3.score >= ?1) ORDER BY id;")
            .expect("prepare");
        prep.bind(1, 10i64).expect("bind 10");
        let r1 = db.query_prepared(&mut prep).expect("exec 10");
        assert_eq!(r1.rows, vec![vec![Value::Integer(2)]]);
        prep.bind(1, 5i64).expect("bind 5");
        let r2 = db.query_prepared(&mut prep).expect("exec 5");
        assert_eq!(
            r2.rows,
            vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
        );

        // Error parity: correlated FROM subquery, multi-col scalar/IN subquery
        let bad_queries = [
            "SELECT * FROM t1, (SELECT t1.a);",
            "SELECT (SELECT id, a FROM t1);",
            "SELECT 1 IN (SELECT id, a FROM t1);",
        ];
        for q in bad_queries {
            assert_diff_query_err_parity(&mut db, &ref_path, q);
        }
    }
    cleanup(&rust_path);
    cleanup(&ref_path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn with_and_with_recursive_ctes_and_eqp_parity() {
    let (rust_path, ref_path) = temp_pair("cte");
    cleanup(&rust_path);
    cleanup(&ref_path);
    {
        let mut db =
            Database::create(&rust_path, PageSize::new(4096).expect("4096")).expect("create rust");
        let setup = [
            "CREATE TABLE tree(id INTEGER PRIMARY KEY, parent_id INTEGER, name TEXT);",
            "INSERT INTO tree VALUES (1, NULL, 'root'), (2, 1, 'left'), (3, 1, 'right'), (4, 2, 'leaf1'), (5, 2, 'leaf2');",
            "CREATE TABLE dst(id INTEGER PRIMARY KEY, v INTEGER);",
            // Contextual keyword hygiene: `recursive` and `materialized` as unquoted identifiers
            "CREATE TABLE kw_test(recursive INTEGER, materialized TEXT);",
            "INSERT INTO kw_test VALUES (42, 'ok');",
        ];
        for s in setup {
            assert_diff_exec(&mut db, &ref_path, s);
        }

        let queries = [
            // Multi-CTE chaining + multi-reference + column rename + [NOT] MATERIALIZED
            "WITH c1(k, v) AS MATERIALIZED (SELECT id, id * 10 FROM tree WHERE id <= 3), c2 AS NOT MATERIALIZED (SELECT k, v + 1 AS v2 FROM c1) SELECT a.k, b.v2 FROM c1 a JOIN c2 b ON a.k = b.k ORDER BY a.k;",
            // CTE shadowing base table name within statement
            "WITH tree AS (SELECT 99 AS id, 'shadow' AS name) SELECT id, name FROM tree;",
            // Base table still intact after CTE statement
            "SELECT COUNT(*) FROM tree;",
            // WITH RECURSIVE counter sequence
            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 5) SELECT x FROM cnt ORDER BY x;",
            // WITH RECURSIVE tree hierarchy traversal
            "WITH RECURSIVE sub(id, depth) AS (SELECT id, 0 FROM tree WHERE parent_id IS NULL UNION ALL SELECT t.id, s.depth + 1 FROM tree t JOIN sub s ON t.parent_id = s.id) SELECT id, depth FROM sub ORDER BY depth, id;",
            // WITH RECURSIVE UNION cycle deduplication (infinite graph cycle terminates cleanly!)
            "WITH RECURSIVE cyc(n) AS (SELECT 1 UNION SELECT CASE WHEN n < 3 THEN n + 1 ELSE 1 END FROM cyc) SELECT n FROM cyc ORDER BY n;",
            // Contextual `recursive` and `materialized` identifiers
            "SELECT recursive, materialized FROM kw_test;",
        ];
        for q in queries {
            assert_diff_query(&mut db, &ref_path, q);
        }

        // WITH ... INSERT INTO ... SELECT
        assert_diff_exec(
            &mut db,
            &ref_path,
            "WITH RECURSIVE seq(n) AS (SELECT 10 UNION ALL SELECT n + 10 FROM seq WHERE n < 30) INSERT INTO dst SELECT n, n * 2 FROM seq;",
        );
        assert_diff_query(&mut db, &ref_path, "SELECT id, v FROM dst ORDER BY id;");

        // Runaway-recursion safety cap (UNION ALL without termination fails cleanly)
        let runaway = db.query("WITH RECURSIVE inf(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM inf) SELECT n FROM inf;");
        assert!(runaway.is_err(), "runaway recursive CTE must fail cleanly");

        // Error parity: non-linear recursion, aggregate in recursive term, CTE arity mismatch
        let bad_queries = [
            "WITH RECURSIVE bad(n) AS (SELECT 1 UNION ALL SELECT a.n + b.n FROM bad a JOIN bad b ON 1=1) SELECT * FROM bad;",
            "WITH RECURSIVE bad(n) AS (SELECT 1 UNION ALL SELECT COUNT(*) FROM bad) SELECT * FROM bad;",
            "WITH RECURSIVE bad(n) AS (SELECT 1 UNION ALL SELECT n FROM bad GROUP BY n) SELECT * FROM bad;",
            "WITH c(a, b) AS (SELECT 1) SELECT * FROM c;",
        ];
        for q in bad_queries {
            assert_diff_query_err_parity(&mut db, &ref_path, q);
        }

        // EXPLAIN QUERY PLAN checks for SubqueryScan, Compound, CteScan, RecursiveCte
        let eqp_sub = db
            .query("EXPLAIN QUERY PLAN SELECT * FROM (SELECT id FROM tree);")
            .expect("eqp sub");
        assert!(
            eqp_sub
                .rows
                .iter()
                .any(|r| format_val(&r[0]).contains("SubqueryScan"))
        );
        let eqp_comp = db
            .query("EXPLAIN QUERY PLAN SELECT 1 UNION SELECT 2;")
            .expect("eqp comp");
        assert!(
            eqp_comp
                .rows
                .iter()
                .any(|r| format_val(&r[0]).contains("Compound"))
        );
        let eqp_cte = db
            .query("EXPLAIN QUERY PLAN WITH c AS (SELECT 1 AS a) SELECT * FROM c;")
            .expect("eqp cte");
        assert!(
            eqp_cte
                .rows
                .iter()
                .any(|r| format_val(&r[0]).contains("CteScan"))
        );
        let eqp_rec = db.query("EXPLAIN QUERY PLAN WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n<3) SELECT * FROM r;").expect("eqp rec");
        assert!(
            eqp_rec
                .rows
                .iter()
                .any(|r| format_val(&r[0]).contains("RecursiveCte"))
        );

        // PL-01: Ambiguous unqualified column resolution & qualified parity across joins/CTEs/derived tables
        assert_diff_exec(
            &mut db,
            &ref_path,
            "CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);",
        );
        assert_diff_exec(
            &mut db,
            &ref_path,
            "CREATE TABLE orders(id INTEGER PRIMARY KEY, user_id INTEGER);",
        );
        assert_diff_exec(
            &mut db,
            &ref_path,
            "INSERT INTO users VALUES (1, 'a'), (2, 'b');",
        );
        assert_diff_exec(
            &mut db,
            &ref_path,
            "INSERT INTO orders VALUES (1, 2), (10, 1);",
        );
        assert_diff_query_err_parity(
            &mut db,
            &ref_path,
            "SELECT * FROM users u JOIN orders o ON u.id = o.user_id WHERE id = 1;",
        );
        assert_diff_query(
            &mut db,
            &ref_path,
            "SELECT u.id, o.id FROM users u JOIN orders o ON u.id = o.user_id WHERE u.id = 1;",
        );
        assert_diff_query(
            &mut db,
            &ref_path,
            "SELECT u.id, o.id FROM users u JOIN orders o ON u.id = o.user_id WHERE o.id = 1;",
        );
        assert_diff_query_err_parity(
            &mut db,
            &ref_path,
            "WITH u AS (SELECT id FROM users), o AS (SELECT id, user_id FROM orders) SELECT * FROM u JOIN o ON u.id = o.user_id WHERE id = 1;",
        );
        assert_diff_query_err_parity(
            &mut db,
            &ref_path,
            "SELECT * FROM (SELECT id FROM users) u JOIN (SELECT id, user_id FROM orders) o ON u.id = o.user_id WHERE id = 1;",
        );
    }
    cleanup(&rust_path);
    cleanup(&ref_path);
}
