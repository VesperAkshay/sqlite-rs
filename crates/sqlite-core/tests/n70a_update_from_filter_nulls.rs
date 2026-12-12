//! Differential and integrity tests for `v0.7.0` Milestone `N7.0-A`:
//! - `ORDER BY ... NULLS FIRST | NULLS LAST`
//! - Aggregate `FILTER (WHERE <expr>)`
//! - `UPDATE ... FROM`

#![allow(missing_docs)]

mod common;

use std::path::PathBuf;
use std::process::Command;

use sqlite_core::{Database, ExecutionResult, Value};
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

fn assert_diff_query(setup_sql: &str, query_sql: &str) {
    let dir = TempDirGuard::new("n70a_diff");
    let rs_path = dir.path().join("rs.db");
    let c_path = dir.path().join("c.db");

    let mut db = Database::create(&rs_path, PageSize::new(4096).unwrap()).expect("create rs db");
    db.execute(setup_sql).expect("rs setup");
    let rs_res = db.query(query_sql).expect("rs query");
    let rs_out = format_rows(&rs_res.rows);
    drop(db);

    let full_c = format!("{setup_sql}\n{query_sql}");
    let c_out = run_sqlite3(&c_path, &full_c).expect("sqlite3 query");

    assert_eq!(rs_out, c_out, "mismatch for query:\n{query_sql}");
}

#[test]
fn order_by_nulls_first_last_differential_and_eqp() {
    let setup = r"
        CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            a INT,
            b TEXT,
            c INT
        );
        CREATE INDEX idx_items_a ON items(a);
        CREATE INDEX idx_items_ab ON items(a ASC, b DESC);
        INSERT INTO items VALUES
            (1, NULL, 'z', 10),
            (2, 2, NULL, 20),
            (3, 1, 'a', 30),
            (4, NULL, NULL, 40),
            (5, 2, 'b', 50),
            (6, 1, NULL, 60),
            (7, 3, 'c', NULL);
    ";

    let queries = [
        "SELECT id, a FROM items ORDER BY a ASC NULLS LAST, id ASC;",
        "SELECT id, a FROM items ORDER BY a NULLS LAST, id ASC;",
        "SELECT id, a FROM items ORDER BY a ASC NULLS FIRST, id ASC;",
        "SELECT id, a FROM items ORDER BY a DESC NULLS FIRST, id ASC;",
        "SELECT id, a FROM items ORDER BY a DESC NULLS LAST, id ASC;",
        "SELECT id, a, b FROM items ORDER BY a ASC NULLS LAST, b DESC NULLS FIRST, id ASC;",
        "SELECT id, a, b FROM items ORDER BY a DESC NULLS FIRST, b ASC NULLS LAST, id DESC;",
        "SELECT id, a FROM items ORDER BY a ASC NULLS LAST, id ASC LIMIT 3 OFFSET 1;",
        "SELECT id, a FROM items ORDER BY a DESC NULLS FIRST, id ASC LIMIT 4;",
        "SELECT id, c FROM items WHERE id <= 4 UNION ALL SELECT id, c FROM items WHERE id > 4 ORDER BY c ASC NULLS LAST, id ASC;",
    ];

    for q in queries {
        assert_diff_query(setup, q);
    }

    // Verify EXPLAIN QUERY PLAN: index-order elimination only triggers when NULLS order
    // matches the index's actual null ordering (ASC = NULLS FIRST, DESC = NULLS LAST).
    let mut db = Database::open_in_memory().expect("open in-memory db");
    db.execute(setup).expect("setup");

    let mut eqp_text = |sql: &str| -> String {
        db.query(sql)
            .expect("eqp")
            .rows
            .into_iter()
            .filter_map(|r| {
                r.last().and_then(|v| match v {
                    Value::Text(s) => Some(s.clone()),
                    _ => None,
                })
            })
            .collect::<Vec<_>>()
            .join("\n")
    };

    let matching_asc =
        eqp_text("EXPLAIN QUERY PLAN SELECT id, a FROM items ORDER BY a ASC NULLS FIRST;");
    assert!(
        !matching_asc.contains("TEMP B-TREE"),
        "ASC NULLS FIRST should use idx_items_a without temp B-tree: {matching_asc}"
    );

    let conflicting_asc =
        eqp_text("EXPLAIN QUERY PLAN SELECT id, a FROM items ORDER BY a ASC NULLS LAST;");
    assert!(
        conflicting_asc.contains("TEMP B-TREE"),
        "ASC NULLS LAST must NOT eliminate sort via idx_items_a: {conflicting_asc}"
    );

    let matching_desc =
        eqp_text("EXPLAIN QUERY PLAN SELECT id, a FROM items ORDER BY a DESC NULLS LAST;");
    assert!(
        !matching_desc.contains("TEMP B-TREE"),
        "DESC NULLS LAST should use reverse idx_items_a without temp B-tree: {matching_desc}"
    );

    let conflicting_desc =
        eqp_text("EXPLAIN QUERY PLAN SELECT id, a FROM items ORDER BY a DESC NULLS FIRST;");
    assert!(
        conflicting_desc.contains("TEMP B-TREE"),
        "DESC NULLS FIRST must NOT eliminate sort via idx_items_a: {conflicting_desc}"
    );
}

#[test]
fn aggregate_filter_where_differential_and_validation() {
    let setup = r"
        CREATE TABLE sales (
            id INTEGER PRIMARY KEY,
            dept TEXT,
            amount INT,
            flag INT,
            tag TEXT
        );
        CREATE INDEX idx_sales_cov ON sales(dept, amount, flag);
        INSERT INTO sales VALUES
            (1, 'eng', 100, 1, 'a'),
            (2, 'eng', 200, 0, 'b'),
            (3, 'eng', 100, 1, 'a'),
            (4, 'hr', 50, 0, 'c'),
            (5, 'hr', NULL, 0, NULL),
            (6, 'ops', 300, 1, 'd'),
            (7, 'ops', 400, 1, 'e');
    ";

    let queries = [
        // Scalar aggregates with FILTER
        "SELECT COUNT(*) FILTER (WHERE flag = 1), COUNT(amount) FILTER (WHERE flag = 0), SUM(amount) FILTER (WHERE flag = 1), TOTAL(amount) FILTER (WHERE flag = 1), AVG(amount) FILTER (WHERE flag = 1), MIN(amount) FILTER (WHERE flag = 1), MAX(amount) FILTER (WHERE flag = 1), GROUP_CONCAT(tag, ';') FILTER (WHERE flag = 1) FROM sales;",
        // All-filtered-out / empty semantics
        "SELECT COUNT(*) FILTER (WHERE flag = 99), COUNT(amount) FILTER (WHERE flag = 99), SUM(amount) FILTER (WHERE flag = 99), TOTAL(amount) FILTER (WHERE flag = 99), AVG(amount) FILTER (WHERE flag = 99), MIN(amount) FILTER (WHERE flag = 99), MAX(amount) FILTER (WHERE flag = 99), GROUP_CONCAT(tag) FILTER (WHERE flag = 99) FROM sales;",
        "SELECT COUNT(*) FILTER (WHERE flag = 1), TOTAL(amount) FILTER (WHERE flag = 1), SUM(amount) FILTER (WHERE flag = 1) FROM sales WHERE id < 0;",
        // DISTINCT + FILTER
        "SELECT COUNT(DISTINCT amount) FILTER (WHERE flag = 1), SUM(DISTINCT amount) FILTER (WHERE flag = 1), ROUND(AVG(DISTINCT amount) FILTER (WHERE flag = 1), 6), GROUP_CONCAT(DISTINCT tag) FILTER (WHERE flag = 1) FROM sales;",
        // GROUP BY + HAVING + ORDER BY + covering index columns referenced only inside FILTER
        "SELECT dept, COUNT(*) FILTER (WHERE flag = 1) AS cnt, SUM(amount) FILTER (WHERE flag = 1) AS sm, TOTAL(amount) FILTER (WHERE flag = 0) AS tot0 FROM sales GROUP BY dept HAVING COUNT(*) FILTER (WHERE flag = 1) >= 0 ORDER BY dept ASC;",
        "SELECT dept, SUM(amount) FILTER (WHERE flag = 1) FROM sales GROUP BY dept ORDER BY dept;",
    ];

    for q in queries {
        assert_diff_query(setup, q);
    }

    // Validation: nested aggregate inside FILTER and FILTER on scalar function must be rejected.
    let mut db = Database::open_in_memory().expect("open in-memory db");
    db.execute(setup).expect("setup");

    let nested_err = db.query("SELECT COUNT(*) FILTER (WHERE MAX(amount) > 0) FROM sales;");
    assert!(
        nested_err.is_err(),
        "nested aggregate inside FILTER must fail"
    );

    let scalar_err = db.query("SELECT ABS(-5) FILTER (WHERE 1 = 1);");
    assert!(scalar_err.is_err(), "FILTER on scalar function must fail");
}

#[test]
#[allow(clippy::too_many_lines)]
fn update_from_differential_delete_and_wal_modes() {
    for wal_mode in [false, true] {
        let dir = TempDirGuard::new("n70a_upd");
        let rs_path = dir.path().join("rs.db");
        let c_path = dir.path().join("c.db");

        let pragma_mode = if wal_mode {
            "PRAGMA journal_mode = WAL;"
        } else {
            "PRAGMA journal_mode = DELETE;"
        };

        let script = format!(
            r"
            {pragma_mode}
            PRAGMA foreign_keys = ON;

            CREATE TABLE parents (
                pid INTEGER PRIMARY KEY,
                code TEXT UNIQUE
            );
            INSERT INTO parents VALUES (1, 'P1'), (2, 'P2'), (3, 'P3');

            CREATE TABLE inventory (
                id INTEGER PRIMARY KEY,
                sku TEXT UNIQUE,
                qty INT NOT NULL CHECK (qty >= 0),
                price INT DEFAULT 0,
                pid INT REFERENCES parents(pid) ON UPDATE CASCADE
            );
            CREATE INDEX idx_inv_pos ON inventory(qty) WHERE qty > 0;
            INSERT INTO inventory VALUES
                (1, 'A', 10, 100, 1),
                (2, 'B', 20, 200, 2),
                (3, 'C', 30, 300, 1),
                (4, 'D', 40, 400, 3);

            CREATE TABLE adjustments (
                sku TEXT,
                delta INT,
                new_price INT
            );
            -- Note: two rows for 'A' to test deterministic single update per target row
            INSERT INTO adjustments VALUES
                ('A', 5, 111),
                ('A', 7, 122),
                ('B', -5, 222);

            CREATE TABLE bonuses (
                id INT,
                extra INT
            );
            INSERT INTO bonuses VALUES (2, 10), (3, 25);

            CREATE VIEW v_adj AS SELECT sku, new_price FROM adjustments WHERE new_price > 120;

            -- 1. Single-table FROM with duplicate match + RETURNING
            UPDATE inventory
            SET qty = qty + adjustments.delta, price = adjustments.new_price
            FROM adjustments
            WHERE inventory.sku = adjustments.sku
            RETURNING inventory.id, inventory.sku, inventory.qty, inventory.price;

            SELECT changes();

            -- 2. Multi-table JOIN (INNER + LEFT JOIN)
            UPDATE inventory AS inv
            SET price = inv.price + COALESCE(b.extra, 0)
            FROM adjustments AS a
            LEFT JOIN bonuses AS b ON b.id = 2 AND a.sku = 'B'
            WHERE inv.sku = a.sku;

            -- 3. CTE + VIEW
            WITH cte AS (SELECT id, extra FROM bonuses WHERE extra >= 20)
            UPDATE inventory
            SET qty = qty + cte.extra
            FROM cte
            WHERE inventory.id = cte.id;

            UPDATE inventory
            SET price = v_adj.new_price + 1
            FROM v_adj
            WHERE inventory.sku = v_adj.sku;

            -- 4. Self-join with alias
            UPDATE inventory
            SET price = src.price
            FROM inventory AS src
            WHERE inventory.id = 4 AND src.id = 1;

            -- 5. OR IGNORE on CHECK violation
            UPDATE OR IGNORE inventory
            SET qty = -100
            FROM adjustments
            WHERE inventory.sku = adjustments.sku;

            -- 6. SAVEPOINT rollback
            SAVEPOINT sp1;
            UPDATE inventory SET qty = 999 FROM bonuses WHERE inventory.id = bonuses.id;
            ROLLBACK TO sp1;
            RELEASE sp1;

            -- 7. FK CASCADE on parent update
            UPDATE parents SET pid = 20 FROM bonuses WHERE parents.pid = bonuses.id AND bonuses.id = 2;

            SELECT id, sku, qty, price, pid FROM inventory ORDER BY id;
            SELECT pid, code FROM parents ORDER BY pid;
            "
        );

        let mut db =
            Database::create(&rs_path, PageSize::new(4096).unwrap()).expect("create rs db");
        let rs_results = db.execute(&script).expect("rs batch");

        let rs_queries: Vec<String> = rs_results
            .into_iter()
            .filter_map(|r| match r {
                ExecutionResult::Query(q) => Some(format_rows(&q.rows)),
                _ => None,
            })
            .collect();

        // Check integrity in sqlite-rs
        let rs_ic = db
            .query("PRAGMA integrity_check;")
            .expect("rs integrity_check");
        assert_eq!(rs_ic.rows, vec![vec![Value::Text("ok".to_owned())]]);
        drop(db);

        // Run in external sqlite3
        let c_out = run_sqlite3(&c_path, &script).expect("sqlite3 batch");
        let rs_joined = rs_queries.join("\n");
        assert_eq!(rs_joined, c_out, "mismatch in wal_mode={wal_mode}");

        // Verify external sqlite3 can open and integrity_check the sqlite-rs database!
        let ext_ic = run_sqlite3(&rs_path, "PRAGMA integrity_check;").expect("ext integrity_check");
        assert_eq!(ext_ic, "ok", "external sqlite3 integrity_check failed");
    }
}

#[test]
fn update_from_error_cases() {
    let mut db = Database::open_in_memory().expect("open in-memory db");
    db.execute(
        "
        CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, b INT);
        CREATE TABLE s (id INT, b INT);
        INSERT INTO t VALUES (1, 10, 20);
        INSERT INTO s VALUES (1, 99);
        ",
    )
    .expect("setup");

    // Ambiguous unqualified column `b`
    let ambig = db.execute("UPDATE t SET a = b FROM s WHERE t.id = s.id;");
    assert!(ambig.is_err(), "ambiguous column b must be rejected");

    // Duplicate table qualifier without alias
    let dup = db.execute("UPDATE t SET a = 1 FROM t;");
    assert!(
        dup.is_err(),
        "duplicate unaliased self-join must be rejected"
    );
}
