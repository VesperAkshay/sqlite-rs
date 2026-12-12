//! Differential and integrity tests for `v0.7.0` Milestone `N7.0-B`:
//! Full SQL Window Functions (`OVER`, `WINDOW`, `ROWS`/`RANGE`/`GROUPS`, `EXCLUDE`,
//! ranking, value, and aggregate window functions).

#![allow(missing_docs)]

mod common;

use std::path::PathBuf;
use std::process::Command;

use sqlite_core::{Database, EngineError, ExecutionResult, OpenOptions, Value};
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
                            let s = format!("{f:.6}");
                            let trimmed = s.trim_end_matches('0').trim_end_matches('.');
                            if trimmed.contains('.') {
                                trimmed.to_owned()
                            } else {
                                format!("{trimmed}.0")
                            }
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

fn format_sqlite3_line(line: &str) -> String {
    line.split('|')
        .map(|cell| {
            if let Ok(f) = cell.parse::<f64>()
                && cell.contains('.')
                && f.is_finite()
            {
                let s = format!("{f:.6}");
                let trimmed = s.trim_end_matches('0').trim_end_matches('.');
                if trimmed.contains('.') {
                    return trimmed.to_owned();
                }
                return format!("{trimmed}.0");
            }
            cell.to_owned()
        })
        .collect::<Vec<_>>()
        .join("|")
}

fn normalize_sqlite3_out(out: &str) -> String {
    if out.is_empty() {
        return String::new();
    }
    out.lines()
        .map(format_sqlite3_line)
        .collect::<Vec<_>>()
        .join("\n")
}

fn assert_diff_queries(setup_sql: &str, queries: &[&str]) {
    let dir = TempDirGuard::new("n70b_diff");
    let rs_path = dir.path().join("rs.db");
    let c_path = dir.path().join("c.db");

    let mut db = Database::create(&rs_path, PageSize::new(4096).unwrap()).expect("create rs db");
    db.execute(setup_sql).expect("rs setup");

    run_sqlite3(&c_path, setup_sql).expect("c setup");

    for q in queries {
        let rs_res = db
            .query(q)
            .unwrap_or_else(|e| panic!("rs query failed for `{q}`: {e}"));
        let rs_out = format_rows(&rs_res.rows);
        let c_raw = run_sqlite3(&c_path, q).unwrap_or_else(|e| panic!("c query failed `{q}`: {e}"));
        let c_out = normalize_sqlite3_out(&c_raw);
        assert_eq!(rs_out, c_out, "mismatch for query: {q}");
    }

    let ic = db.query("PRAGMA integrity_check;").expect("rs integrity");
    assert_eq!(ic.rows, vec![vec![Value::Text("ok".to_owned())]]);
    drop(db);

    let c_ic = run_sqlite3(&rs_path, "PRAGMA integrity_check;").expect("c integrity on rs db");
    assert_eq!(c_ic, "ok");
}

#[test]
fn differential_ranking_and_value_functions() {
    let setup = r"
        CREATE TABLE scores (id INT PRIMARY KEY, grp TEXT, val INT);
        INSERT INTO scores VALUES
            (1, 'A', 10),
            (2, 'A', 20),
            (3, 'A', 20),
            (4, 'A', 30),
            (5, 'A', NULL),
            (6, 'B', 100),
            (7, 'C', 5),
            (8, 'C', 5);
    ";

    let queries = [
        "SELECT id, grp, val,
                ROW_NUMBER() OVER (PARTITION BY grp ORDER BY val ASC NULLS LAST, id ASC),
                RANK() OVER (PARTITION BY grp ORDER BY val ASC NULLS LAST),
                DENSE_RANK() OVER (PARTITION BY grp ORDER BY val ASC NULLS LAST),
                NTILE(3) OVER (PARTITION BY grp ORDER BY val ASC NULLS FIRST, id ASC),
                PERCENT_RANK() OVER (PARTITION BY grp ORDER BY val ASC NULLS LAST),
                CUME_DIST() OVER (PARTITION BY grp ORDER BY val ASC NULLS LAST)
         FROM scores
         ORDER BY id",
        "SELECT id, grp, val,
                LAG(val) OVER (PARTITION BY grp ORDER BY id),
                LAG(val, 2, -1) OVER (PARTITION BY grp ORDER BY id),
                LAG(val, -1, 999) OVER (PARTITION BY grp ORDER BY id),
                LAG(val, 0, -5) OVER (PARTITION BY grp ORDER BY id),
                LAG(val, NULL, 777) OVER (PARTITION BY grp ORDER BY id),
                LEAD(val) OVER (PARTITION BY grp ORDER BY id),
                LEAD(val, 2, -2) OVER (PARTITION BY grp ORDER BY id)
         FROM scores
         ORDER BY id",
        "SELECT id, grp, val,
                FIRST_VALUE(val) OVER (PARTITION BY grp ORDER BY id),
                LAST_VALUE(val) OVER (PARTITION BY grp ORDER BY id),
                LAST_VALUE(val) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),
                NTH_VALUE(val, 2) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),
                NTH_VALUE(val, 10) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
         FROM scores
         ORDER BY id",
        "SELECT ROW_NUMBER() OVER (), SUM(10) OVER ()",
    ];

    assert_diff_queries(setup, &queries);

    // Empty table test
    let empty_setup = "CREATE TABLE empty_t (a INT, b INT);";
    assert_diff_queries(
        empty_setup,
        &[
            "SELECT a, ROW_NUMBER() OVER (ORDER BY a) FROM empty_t",
            "SELECT COUNT(*), RANK() OVER (ORDER BY COUNT(*)) FROM empty_t",
        ],
    );
}

#[test]
fn differential_aggregates_filter_frames_and_exclude() {
    let setup = r"
        CREATE TABLE sales (id INT PRIMARY KEY, dept TEXT, amt INT, active INT);
        INSERT INTO sales VALUES
            (1, 'eng', 10, 1),
            (2, 'eng', 10, 0),
            (3, 'eng', 20, 1),
            (4, 'eng', 35, 1),
            (5, 'eng', NULL, 1),
            (6, 'hr', 5, 1),
            (7, 'hr', 15, 0),
            (8, 'hr', 25, 1);
    ";

    let queries = [
        // Aggregate windows + FILTER + default frames (with ORDER BY vs without ORDER BY)
        "SELECT id, dept, amt,
                COUNT(*) OVER (PARTITION BY dept ORDER BY amt ASC NULLS FIRST),
                SUM(amt) OVER (PARTITION BY dept ORDER BY amt ASC NULLS FIRST),
                SUM(amt) FILTER (WHERE active = 1) OVER (PARTITION BY dept ORDER BY id),
                TOTAL(amt) FILTER (WHERE active = 99) OVER (PARTITION BY dept),
                AVG(amt) OVER (PARTITION BY dept),
                MIN(amt) FILTER (WHERE active = 1) OVER (PARTITION BY dept),
                MAX(amt) OVER (PARTITION BY dept),
                GROUP_CONCAT(amt, ';') FILTER (WHERE active = 1) OVER (PARTITION BY dept ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
         FROM sales
         ORDER BY id",
        // ROWS frame variations
        "SELECT id, amt,
                SUM(amt) OVER (ORDER BY id ROWS 2 PRECEDING),
                SUM(amt) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING),
                SUM(amt) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING),
                COUNT(*) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING)
         FROM sales
         ORDER BY id",
        // RANGE with numeric offsets (ASC, DESC, NULLs)
        "SELECT id, amt,
                COUNT(*) OVER (ORDER BY amt ASC RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING),
                SUM(amt) OVER (ORDER BY amt ASC RANGE BETWEEN 5 PRECEDING AND 15 FOLLOWING),
                SUM(amt) OVER (ORDER BY amt DESC RANGE BETWEEN 10 PRECEDING AND 5 FOLLOWING),
                COUNT(*) OVER (ORDER BY amt ASC RANGE BETWEEN 1 PRECEDING AND 1 PRECEDING)
         FROM sales
         ORDER BY id",
        // GROUPS frames + all 4 EXCLUDE modes
        "SELECT id, dept, amt,
                SUM(amt) OVER (ORDER BY amt ASC NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE NO OTHERS),
                SUM(amt) OVER (ORDER BY amt ASC NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW),
                SUM(amt) OVER (ORDER BY amt ASC NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE GROUP),
                SUM(amt) OVER (ORDER BY amt ASC NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES),
                COUNT(*) OVER (GROUPS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
         FROM sales
         ORDER BY id",
        // Window over GROUP BY aggregates + expressions combining windows
        "SELECT dept,
                SUM(amt) AS total_amt,
                RANK() OVER (ORDER BY SUM(amt) DESC),
                ROUND(100.0 * SUM(amt) / SUM(SUM(amt)) OVER (), 2)
         FROM sales
         GROUP BY dept
         ORDER BY dept",
    ];

    assert_diff_queries(setup, &queries);
}

#[test]
fn differential_named_windows_chaining_dml_views_and_contextual_idents() {
    let setup = r"
        CREATE TABLE items (id INT PRIMARY KEY, grp TEXT, val INT);
        INSERT INTO items VALUES
            (1, 'x', 10),
            (2, 'x', 20),
            (3, 'x', 20),
            (4, 'y', 5),
            (5, 'y', 15);
        CREATE VIEW v_ranked AS
            SELECT id, grp, val, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY val, id) AS rn
            FROM items;
        CREATE TABLE dst (id INT PRIMARY KEY, r INT, running INT);
        INSERT INTO dst
            SELECT id,
                   RANK() OVER (PARTITION BY grp ORDER BY val),
                   SUM(val) OVER (PARTITION BY grp ORDER BY id)
            FROM items;
        CREATE TABLE window (window INT, row INT, rows INT, range INT, groups INT, first INT, last INT, others INT);
        INSERT INTO window VALUES (1, 2, 3, 4, 5, 6, 7, 8);
    ";

    let queries = [
        // Named WINDOW clause + chaining + inline extension + multiple distinct OVER specs
        "SELECT id, grp, val,
                ROW_NUMBER() OVER w2 AS rn,
                SUM(val) OVER (w2 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run_sum,
                SUM(val) OVER w1 AS part_sum,
                COALESCE(val - LAG(val) OVER w2, 0) AS diff
         FROM items
         WINDOW w1 AS (PARTITION BY grp), w2 AS (w1 ORDER BY val ASC, id ASC)
         ORDER BY id",
        // DISTINCT + ORDER BY window alias + LIMIT/OFFSET
        "SELECT DISTINCT RANK() OVER (PARTITION BY grp ORDER BY val) AS rk
         FROM items
         ORDER BY rk DESC
         LIMIT 2 OFFSET 0",
        // View + CTE + Subquery + Compound query
        "WITH cte AS (
            SELECT id, DENSE_RANK() OVER (ORDER BY val DESC) AS dr FROM items
         )
         SELECT c.id, c.dr, v.rn FROM cte c JOIN v_ranked v ON c.id = v.id
         UNION ALL
         SELECT id, r, running FROM dst
         ORDER BY 1, 2, 3",
        // Contextual identifiers unquoted
        "SELECT window, row, rows, range, groups, first, last, others,
                ROW_NUMBER() OVER (ORDER BY window) AS rn
         FROM window",
    ];

    assert_diff_queries(setup, &queries);

    // UPDATE ... FROM using a CTE with window functions
    let dir = TempDirGuard::new("n70b_update_from");
    let rs_path = dir.path().join("rs.db");
    let c_path = dir.path().join("c.db");
    let mut db = Database::create(&rs_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute(setup).unwrap();
    run_sqlite3(&c_path, setup).unwrap();

    let upd =
        "WITH ranked AS (SELECT id, ROW_NUMBER() OVER (ORDER BY val DESC, id ASC) AS rn FROM items)
               UPDATE dst SET r = ranked.rn FROM ranked WHERE dst.id = ranked.id;";
    db.execute(upd).unwrap();
    run_sqlite3(&c_path, upd).unwrap();

    let rs_dst = format_rows(
        &db.query("SELECT id, r, running FROM dst ORDER BY id")
            .unwrap()
            .rows,
    );
    let c_dst = run_sqlite3(&c_path, "SELECT id, r, running FROM dst ORDER BY id").unwrap();
    assert_eq!(rs_dst, c_dst);
}

#[test]
#[allow(clippy::too_many_lines)]
fn prepared_params_wal_mode_errors_and_memory_budget() {
    let dir = TempDirGuard::new("n70b_wal_mem");
    let db_path = dir.path().join("wal.db");
    let c_path = dir.path().join("c.db");

    let setup = r"
        PRAGMA journal_mode = WAL;
        CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT);
        INSERT INTO t VALUES (1, 1, 10), (2, 1, 20), (3, 1, 30), (4, 2, 40), (5, 2, 50);
    ";
    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute(setup).unwrap();
    run_sqlite3(&c_path, setup).unwrap();

    // Prepared parameters in PARTITION BY, FILTER, LAG, NTILE, and frame offset
    {
        let mut stmt = db
            .prepare(
                "SELECT id,
                        NTILE(?1) OVER (PARTITION BY g / ?2 ORDER BY id),
                        LAG(v, ?3, ?4) OVER (ORDER BY id),
                        SUM(v) FILTER (WHERE v >= ?5) OVER (ORDER BY id ROWS BETWEEN ?6 PRECEDING AND CURRENT ROW)
                 FROM t ORDER BY id",
            )
            .unwrap();
        stmt.bind_values(&[
            Value::Integer(2),
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(-1),
            Value::Integer(20),
            Value::Integer(1),
        ])
        .unwrap();
        let ExecutionResult::Query(rows) = db.execute_prepared(&mut stmt).unwrap() else {
            panic!("expected query result");
        };
        assert_eq!(
            format_rows(&rows.rows),
            "1|1|-1|\n2|1|10|20\n3|2|20|50\n4|1|30|70\n5|2|40|90"
        );
    }

    // Invalid placement & frame errors (parity: both engines reject)
    let invalid_queries = [
        "SELECT id FROM t WHERE ROW_NUMBER() OVER () = 1",
        "SELECT id FROM t GROUP BY ROW_NUMBER() OVER ()",
        "SELECT COUNT(*) FROM t HAVING ROW_NUMBER() OVER () = 1",
        "SELECT SUM(ROW_NUMBER() OVER ()) OVER () FROM t",
        "SELECT COUNT(DISTINCT v) OVER () FROM t",
        "SELECT ROW_NUMBER() FILTER (WHERE v > 0) OVER () FROM t",
        "SELECT SUM(v) OVER (ORDER BY id ROWS UNBOUNDED FOLLOWING) FROM t",
        "SELECT SUM(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM t",
        "SELECT SUM(v) OVER (ORDER BY id, g RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t",
        "SELECT SUM(v) OVER (ORDER BY id RANGE BETWEEN -1 PRECEDING AND 1 FOLLOWING) FROM t",
        "SELECT NTILE(0) OVER (ORDER BY id) FROM t",
        "SELECT NTH_VALUE(v, 0) OVER (ORDER BY id) FROM t",
        "SELECT SUM(v) OVER missing_win FROM t",
        "SELECT SUM(v) OVER w2 FROM t WINDOW w1 AS (ORDER BY id), w2 AS (w1 ORDER BY v)",
        "CREATE TABLE bad (x INT CHECK (ROW_NUMBER() OVER () = 1))",
        "CREATE INDEX bad_idx ON t(v) WHERE ROW_NUMBER() OVER () = 1",
        "INSERT INTO t VALUES (99, 1, 1) RETURNING ROW_NUMBER() OVER ()",
    ];
    for q in invalid_queries {
        assert!(db.execute(q).is_err(), "expected sqlite-rs error for: {q}");
        assert!(
            run_sqlite3(&c_path, q).is_err(),
            "expected sqlite3 error for: {q}"
        );
    }
    assert!(
        db.execute("SELECT SUM(v) OVER w1 FROM t WINDOW w1 AS (w2), w2 AS (w1)")
            .is_err()
    );
    assert!(
        db.execute("SELECT SUM(v) OVER w1 FROM t WINDOW w1 AS (ORDER BY id), w1 AS (ORDER BY v)")
            .is_err()
    );

    // Check WAL integrity before & after memory limit failure
    let ic = db.query("PRAGMA integrity_check;").unwrap();
    assert_eq!(ic.rows, vec![vec![Value::Text("ok".to_owned())]]);
    drop(db);

    let mut limited_db = OpenOptions::default()
        .max_operator_memory(64)
        .open(&db_path)
        .unwrap();
    let err = limited_db
        .query("SELECT id, SUM(v) OVER (ORDER BY id) FROM t")
        .expect_err("window should hit tiny operator memory budget");
    assert!(
        matches!(
            err,
            EngineError::MemoryLimitExceeded {
                operator: "Window",
                ..
            }
        ),
        "unexpected error: {err:?}"
    );
    limited_db.set_max_operator_memory(1024 * 1024);
    let ok_rows = limited_db
        .query("SELECT id, SUM(v) OVER (ORDER BY id) FROM t ORDER BY id")
        .unwrap();
    assert_eq!(ok_rows.rows.len(), 5);
    let ic2 = limited_db.query("PRAGMA integrity_check;").unwrap();
    assert_eq!(ic2.rows, vec![vec![Value::Text("ok".to_owned())]]);
    drop(limited_db);

    let c_ic = run_sqlite3(&db_path, "PRAGMA integrity_check;").unwrap();
    assert_eq!(c_ic, "ok");
}
