//! Reusable Rust-vs-SQLite differential test harness and SQL parity suites.

mod common;

use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::__internal::{
    PhysicalOperator, PhysicalPlan, PhysicalPlanner, PlanBuilder, parse_statement,
};
use sqlite_core::{Database, PageSize, Value};

fn sqlite_cli_path() -> PathBuf {
    common::resolve_sqlite3_bin()
}

fn unique_pair_paths(label: &str) -> (PathBuf, PathBuf) {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let pid = std::process::id();
    let base = std::env::temp_dir();
    (
        base.join(format!("sqlite_rs_diff_rust_{label}_{pid}_{nanos}.db")),
        base.join(format!("sqlite_rs_diff_ref_{label}_{pid}_{nanos}.db")),
    )
}

fn remove_db_and_journal(path: &Path) {
    let _ = std::fs::remove_file(path);
    if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
        let _ = std::fs::remove_file(path.with_file_name(format!("{name}-journal")));
    }
}

fn run_sqlite_raw(db_path: &Path, args: &[&str], sql: &str) -> Result<String, String> {
    let sqlite = sqlite_cli_path();
    assert!(
        sqlite.exists(),
        "expected SQLite CLI at {}",
        sqlite.display()
    );

    let mut cmd = Command::new(&sqlite);
    for arg in args {
        cmd.arg(arg);
    }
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
    if output.status.success() {
        Ok(String::from_utf8(output.stdout)
            .expect("valid utf-8 stdout")
            .replace("\r\n", "\n"))
    } else {
        Err(String::from_utf8_lossy(&output.stderr).into_owned())
    }
}

fn parse_sqlite_quote_rows(raw: &str) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    let chars: Vec<char> = raw.chars().collect();
    let mut idx = 0usize;

    while idx < chars.len() {
        while idx < chars.len() && (chars[idx] == '\n' || chars[idx] == '\r') {
            idx += 1;
        }
        if idx >= chars.len() {
            break;
        }

        let mut row = Vec::new();
        loop {
            let (val, next_idx) = parse_sqlite_quote_cell(&chars, idx);
            row.push(val);
            idx = next_idx;
            if idx < chars.len() && chars[idx] == ',' {
                idx += 1;
                continue;
            }
            if idx < chars.len() && (chars[idx] == '\n' || chars[idx] == '\r') {
                idx += 1;
            }
            break;
        }
        rows.push(row);
    }

    rows
}

fn parse_sqlite_quote_cell(chars: &[char], mut idx: usize) -> (Value, usize) {
    if chars.get(idx) == Some(&'\'') {
        idx += 1;
        let mut text = String::new();
        while idx < chars.len() {
            if chars[idx] == '\'' {
                if chars.get(idx + 1) == Some(&'\'') {
                    text.push('\'');
                    idx += 2;
                    continue;
                }
                idx += 1;
                break;
            }
            text.push(chars[idx]);
            idx += 1;
        }
        return (Value::Text(text), idx);
    }

    let start = idx;
    while idx < chars.len() && chars[idx] != ',' && chars[idx] != '\n' && chars[idx] != '\r' {
        idx += 1;
    }
    let token: String = chars[start..idx].iter().collect();
    if token == "NULL" {
        (Value::Null, idx)
    } else if token.contains('.') || token.contains('e') || token.contains('E') {
        let num = token
            .parse::<f64>()
            .unwrap_or_else(|e| panic!("unexpected float token '{token}': {e}"));
        (Value::Real(num), idx)
    } else {
        let int = token
            .parse::<i64>()
            .unwrap_or_else(|e| panic!("unexpected integer token '{token}': {e}"));
        (Value::Integer(int), idx)
    }
}

fn normalize_values_equal(rust_rows: &[Vec<Value>], sqlite_rows: &[Vec<Value>]) -> bool {
    if rust_rows.len() != sqlite_rows.len() {
        return false;
    }
    rust_rows.iter().zip(sqlite_rows).all(|(r_row, s_row)| {
        r_row.len() == s_row.len()
            && r_row.iter().zip(s_row).all(|(rv, sv)| match (rv, sv) {
                (Value::Null, Value::Null) => true,
                (Value::Integer(a), Value::Integer(b)) => a == b,
                (Value::Real(a), Value::Real(b)) => {
                    a.to_bits() == b.to_bits()
                        || (a.is_nan() && b.is_nan())
                        || (a - b).abs() < 1e-12
                }
                (Value::Text(a), Value::Text(b)) => a == b,
                (Value::Blob(a), Value::Blob(b)) => a == b,
                _ => false,
            })
    })
}

/// Executes identical SQL workloads against `sqlite_core::Database` and SQLite CLI,
/// asserting result, error, persistence, and `PRAGMA integrity_check;` parity.
struct DifferentialHarness {
    rust_path: PathBuf,
    sqlite_path: PathBuf,
    rust_db: Option<Database<DatabaseFile, FileJournalStore>>,
}

impl DifferentialHarness {
    fn new(label: &str, page_size: PageSize) -> Self {
        let (rust_path, sqlite_path) = unique_pair_paths(label);
        remove_db_and_journal(&rust_path);
        remove_db_and_journal(&sqlite_path);

        let page_pragma = format!("PRAGMA page_size = {}; VACUUM;", page_size.get());
        run_sqlite_raw(&sqlite_path, &[], &page_pragma).expect("init reference db");
        let rust_db = Database::create(&rust_path, page_size).expect("create rust db");

        Self {
            rust_path,
            sqlite_path,
            rust_db: Some(rust_db),
        }
    }

    fn db_mut(&mut self) -> &mut Database<DatabaseFile, FileJournalStore> {
        self.rust_db.as_mut().expect("rust db is open")
    }

    /// Executes DML/DDL on both engines and asserts both succeed or both fail.
    fn exec(&mut self, sql: &str) {
        let rust_res = self.db_mut().execute(sql);
        let sqlite_res = run_sqlite_raw(&self.sqlite_path, &["-bail"], sql);
        assert_eq!(
            rust_res.is_ok(),
            sqlite_res.is_ok(),
            "execution outcome mismatch for SQL:\n{sql}\nrust={rust_res:?}\nsqlite={sqlite_res:?}"
        );
    }

    /// Executes a SELECT query on both engines and compares typed values in row order.
    fn assert_query(&mut self, sql: &str) {
        let rust_q = self
            .db_mut()
            .query(sql)
            .unwrap_or_else(|e| panic!("rust query failed for `{sql}`: {e}"));
        let sqlite_raw = run_sqlite_raw(&self.sqlite_path, &["-quote"], sql)
            .unwrap_or_else(|e| panic!("sqlite query failed for `{sql}`: {e}"));
        let sqlite_rows = parse_sqlite_quote_rows(&sqlite_raw);
        assert!(
            normalize_values_equal(&rust_q.rows, &sqlite_rows),
            "query mismatch for `{sql}`:\n  rust:   {:?}\n  sqlite: {sqlite_rows:?}",
            rust_q.rows
        );
    }

    /// Closes and reopens Rust's database, checks `PRAGMA integrity_check;`, and re-runs queries.
    fn reopen_and_check(&mut self, queries: &[&str]) {
        self.rust_db = None;
        let integrity = run_sqlite_raw(&self.rust_path, &[], "PRAGMA integrity_check;")
            .expect("integrity_check should run");
        assert_eq!(
            integrity.trim(),
            "ok",
            "Rust database failed PRAGMA integrity_check: {integrity}"
        );
        self.rust_db = Some(Database::open(&self.rust_path).expect("reopen rust db"));
        for sql in queries {
            self.assert_query(sql);
        }
    }
}

impl Drop for DifferentialHarness {
    fn drop(&mut self) {
        self.rust_db = None;
        remove_db_and_journal(&self.rust_path);
        remove_db_and_journal(&self.sqlite_path);
    }
}

#[test]
fn differential_crud_update_delete_limit_offset_and_integrity() {
    let mut h = DifferentialHarness::new("crud", PageSize::new(4096).unwrap());

    h.exec(
        "CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            age INTEGER,
            score REAL
        );",
    );
    h.exec(
        "INSERT INTO users VALUES (1, 'Akshay', 23, 88), (2, 'Rahul', 24, 91.5), (3, 'Meera', 26, NULL);",
    );
    h.exec("INSERT INTO users (name, age, score) VALUES ('Asha', 21, 79.25);");

    let baseline_queries = [
        "SELECT id, name, age, score FROM users ORDER BY id;",
        "SELECT name, age FROM users WHERE age > 22 ORDER BY age DESC LIMIT 2 OFFSET 1;",
        "SELECT name FROM users WHERE score IS NULL;",
        "SELECT name FROM users WHERE score IS 91.5;",
        "SELECT name FROM users WHERE score IS NOT NULL ORDER BY id;",
    ];
    for q in &baseline_queries {
        h.assert_query(q);
    }

    // Update attributes, swap/shift primary key values, and delete rows.
    h.exec("UPDATE users SET age = age + 1, score = 100 WHERE age <= 23;");
    h.exec("UPDATE users SET id = 10 + id WHERE id <= 2;");
    h.exec("DELETE FROM users WHERE age = 26 OR id = 11;");

    let after_mutation = [
        "SELECT id, name, age, score FROM users ORDER BY id;",
        "SELECT name, score FROM users ORDER BY score DESC LIMIT 1;",
    ];
    h.reopen_and_check(&after_mutation);

    // Delete every remaining row, reopen, re-insert, and verify integrity.
    h.exec("DELETE FROM users;");
    h.reopen_and_check(&["SELECT * FROM users;"]);
    h.exec("INSERT INTO users VALUES (5, 'Fresh', 30, 12.5);");
    h.reopen_and_check(&["SELECT id, name, age, score FROM users;"]);
}

#[test]
fn differential_multi_page_and_overflow_updates_and_deletes() {
    let mut h = DifferentialHarness::new("multipage_overflow", PageSize::new(512).unwrap());
    h.exec("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, tag INTEGER);");

    // 45 inline + overflow rows forcing multi-level B-tree splits on 512-byte pages.
    for i in 1_i64..=45 {
        let len = if i % 7 == 0 { 950 } else { 48 };
        let body = format!("doc_{i:02}_{}", "x".repeat(len));
        let sql = format!("INSERT INTO docs VALUES ({i}, '{body}', {});", i % 5);
        h.exec(&sql);
    }
    h.reopen_and_check(&[
        "SELECT id, tag FROM docs WHERE id >= 35 ORDER BY id LIMIT 6 OFFSET 2;",
        "SELECT id, body FROM docs WHERE id = 14;",
    ]);

    // Shrink overflow row into inline row, grow inline row into overflow chain, and relocate keys.
    h.exec("UPDATE docs SET body = 'tiny', tag = 99 WHERE id = 14;");
    h.exec(&format!(
        "UPDATE docs SET body = '{}' WHERE id = 3;",
        "y".repeat(1200)
    ));
    h.exec("UPDATE docs SET id = 1000 + id WHERE id <= 4;");

    // Delete 35 rows including overflow and multi-page leaves to exercise page pruning & freelist.
    h.exec("DELETE FROM docs WHERE id >= 15 AND id <= 42;");
    h.exec("DELETE FROM docs WHERE id = 1003;");

    h.reopen_and_check(&[
        "SELECT id, tag FROM docs ORDER BY id;",
        "SELECT body FROM docs WHERE id = 14;",
    ]);
}

#[test]
fn differential_expression_and_three_valued_logic_matrix() {
    let mut h = DifferentialHarness::new("expr_matrix", PageSize::new(4096).unwrap());
    h.exec("CREATE TABLE vals (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);");
    h.exec(
        "INSERT INTO vals VALUES
            (1, NULL, NULL, NULL),
            (2, 0, '0', 0.0),
            (3, 1, '1', 1.0),
            (4, -5, 'alpha', 1.5);",
    );

    let expr_queries = [
        "SELECT id, a = b, a != b, a < c, a <= c, a > c, a >= c FROM vals ORDER BY id;",
        "SELECT id, a IS c, a IS NOT c, a IS NULL, a IS NOT NULL FROM vals ORDER BY id;",
        "SELECT id, (a IS NULL) AND FALSE, (a IS NULL) OR TRUE, NOT a FROM vals ORDER BY id;",
        "SELECT id FROM vals WHERE TRUE AND (a = c OR c IS NULL) ORDER BY id;",
        "SELECT id, a + c, a - c, a * 2, c / 2 FROM vals ORDER BY id;",
        "SELECT id FROM vals WHERE a = NULL ORDER BY id;",
        "SELECT id FROM vals WHERE a = 1 OR b = 'alpha' ORDER BY id;",
    ];
    for q in &expr_queries {
        h.assert_query(q);
    }
}

#[test]
fn differential_constraints_atomicity_and_transactions() {
    let mut h = DifferentialHarness::new("constraints_tx", PageSize::new(4096).unwrap());
    h.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT NOT NULL, qty INTEGER);");
    h.exec("INSERT INTO items VALUES (1, 'A', 10), (2, 'B', 20);");

    // Failing multi-row INSERT must not partially insert (3, 'C', 30).
    h.exec("INSERT INTO items VALUES (3, 'C', 30), (4, NULL, 40);");
    // Failing duplicate primary key on UPDATE must not partially modify id=1 -> 10.
    h.exec("UPDATE items SET id = 2 WHERE id = 1;");
    // Failing NOT NULL on UPDATE must fail cleanly.
    h.exec("UPDATE items SET code = NULL WHERE id = 1;");
    // Duplicate table creation must fail.
    h.exec("CREATE TABLE items (id INTEGER PRIMARY KEY);");
    // Multiple PRIMARY KEYs must fail.
    h.exec("CREATE TABLE bad (a INTEGER PRIMARY KEY, b INTEGER PRIMARY KEY);");

    h.reopen_and_check(&["SELECT id, code, qty FROM items ORDER BY id;"]);

    // Statement-level failure inside explicit session leaves prior valid statements intact on commit.
    h.db_mut()
        .with_transaction(|session| {
            session.execute("INSERT INTO items VALUES (5, 'E', 50);")?;
            assert!(
                session
                    .execute("INSERT INTO items VALUES (6, NULL, 60);")
                    .is_err()
            );
            Ok(())
        })
        .expect("outer transaction commits prior statement");

    run_sqlite_raw(
        &h.sqlite_path,
        &[],
        "INSERT INTO items VALUES (5, 'E', 50);",
    )
    .expect("sync reference db");
    h.reopen_and_check(&["SELECT id, code, qty FROM items ORDER BY id;"]);
}

#[test]
fn freelist_invariants_and_repeated_reclaim_parity() {
    let mut h = DifferentialHarness::new("freelist_audit", PageSize::new(512).unwrap());
    h.exec("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT);");

    for cycle in 0_i64..3 {
        let base = cycle * 20;
        for offset in 1_i64..=12 {
            let id = base + offset;
            let len = if offset % 2 == 0 { 900 } else { 40 };
            h.exec(&format!(
                "INSERT INTO blobs VALUES ({id}, 'c{cycle}_{}');",
                "a".repeat(len)
            ));
        }
        // Delete half the rows (including overflow rows) each cycle to populate freelist trunks.
        h.exec(&format!(
            "DELETE FROM blobs WHERE id >= {} AND id <= {};",
            base + 1,
            base + 8
        ));
    }

    h.reopen_and_check(&["SELECT id, body FROM blobs ORDER BY id;"]);

    // Verify raw SQLite freelist header matches walked trunk/leaf pages and PRAGMA freelist_count.
    h.rust_db = None;
    let bytes = std::fs::read(&h.rust_path).expect("read rust db bytes");
    let page_size = 512usize;
    let total_pages = u32::from_be_bytes([bytes[28], bytes[29], bytes[30], bytes[31]]);
    let first_trunk = u32::from_be_bytes([bytes[32], bytes[33], bytes[34], bytes[35]]);
    let header_freelist_count = u32::from_be_bytes([bytes[36], bytes[37], bytes[38], bytes[39]]);

    assert!(header_freelist_count > 0, "deletes should reclaim pages");

    let mut walked = HashSet::new();
    let mut trunk = first_trunk;
    let mut trunk_hops = HashSet::new();
    while trunk != 0 {
        assert!(trunk >= 2 && trunk <= total_pages);
        assert!(trunk_hops.insert(trunk), "cycle in freelist trunk chain");
        assert!(walked.insert(trunk), "duplicate trunk page in freelist");

        let off = (trunk as usize - 1) * page_size;
        let next_trunk =
            u32::from_be_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]]);
        let leaf_count = u32::from_be_bytes([
            bytes[off + 4],
            bytes[off + 5],
            bytes[off + 6],
            bytes[off + 7],
        ]);
        for i in 0..leaf_count as usize {
            let loff = off + 8 + i * 4;
            let leaf = u32::from_be_bytes([
                bytes[loff],
                bytes[loff + 1],
                bytes[loff + 2],
                bytes[loff + 3],
            ]);
            assert!(leaf >= 2 && leaf <= total_pages);
            assert!(
                walked.insert(leaf),
                "duplicate leaf page {leaf} in freelist"
            );
        }
        trunk = next_trunk;
    }

    assert_eq!(u32::try_from(walked.len()).unwrap(), header_freelist_count);
    let sqlite_freelist =
        run_sqlite_raw(&h.rust_path, &[], "PRAGMA freelist_count;").expect("pragma freelist_count");
    assert_eq!(
        sqlite_freelist.trim().parse::<u32>().unwrap(),
        header_freelist_count
    );
    assert_eq!(
        run_sqlite_raw(&h.rust_path, &[], "PRAGMA integrity_check;")
            .expect("integrity")
            .trim(),
        "ok"
    );
}

#[test]
fn seeded_random_100_ops_differential_crud() {
    const SEED: u64 = 0x517C_C1B7_2026_1128;

    let mut state = SEED;
    let mut next_u64 = || -> u64 {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        state
    };

    let mut h = DifferentialHarness::new("seeded_100_ops", PageSize::new(512).unwrap());
    h.exec("CREATE TABLE fuzz (id INTEGER PRIMARY KEY, val INTEGER NOT NULL, txt TEXT);");

    let mut history = Vec::new();
    for step in 0..100 {
        let id = i64::try_from((next_u64() % 30) + 1).unwrap();
        let val = i64::try_from(next_u64() % 1000).unwrap();
        let long_txt = (next_u64() % 6) == 0;
        let txt = if long_txt {
            format!("'txt_{step}_{}'", "m".repeat(650))
        } else {
            format!("'t_{step}_{}'", next_u64() % 50)
        };

        let sql = match next_u64() % 6 {
            0 => format!("INSERT INTO fuzz VALUES ({id}, {val}, {txt});"),
            1 => {
                // Deliberately fail NOT NULL on second row occasionally to verify atomicity.
                let id2 = id + 30;
                format!("INSERT INTO fuzz VALUES ({id}, {val}, {txt}), ({id2}, NULL, 'fail');")
            }
            2 => format!("UPDATE fuzz SET val = {val}, txt = {txt} WHERE id = {id};"),
            3 => {
                let target_id = i64::try_from((next_u64() % 35) + 1).unwrap();
                format!("UPDATE fuzz SET id = {target_id} WHERE id = {id};")
            }
            4 => format!("DELETE FROM fuzz WHERE id = {id};"),
            _ => {
                let commit_tx = (next_u64() % 2) == 0;
                let end_kw = if commit_tx { "COMMIT" } else { "ROLLBACK" };
                format!(
                    "BEGIN; INSERT INTO fuzz VALUES ({}, {val}, {txt}); UPDATE fuzz SET val = val + 1 WHERE id = {id}; {end_kw};",
                    id + 40
                )
            }
        };

        history.push(sql.clone());
        let rust_res = h.db_mut().execute(&sql);
        let sqlite_res = run_sqlite_raw(&h.sqlite_path, &["-bail"], &sql);
        assert_eq!(
            rust_res.is_ok(),
            sqlite_res.is_ok(),
            "seed={SEED:#x} step={step} status mismatch on:\n{sql}\nhistory={history:?}\nrust={rust_res:?}\nsqlite={sqlite_res:?}"
        );
        h.assert_query("SELECT id, val, txt FROM fuzz ORDER BY id;");
    }

    h.reopen_and_check(&[
        "SELECT id, val, txt FROM fuzz ORDER BY id;",
        "SELECT id, val FROM fuzz WHERE val > 400 ORDER BY val DESC LIMIT 5 OFFSET 1;",
    ]);
}

#[test]
fn differential_indexes_unique_nulls_nocase_maintenance_and_plan() {
    let mut h = DifferentialHarness::new("indexes_full", PageSize::new(512).unwrap());

    h.exec(
        "CREATE TABLE accounts (
            id INTEGER PRIMARY KEY,
            email TEXT,
            dept TEXT,
            code INTEGER,
            note TEXT
        );",
    );
    h.exec("INSERT INTO accounts VALUES (1, 'Alice@Ex.com', 'Eng', 10, 'ok');");
    h.exec("INSERT INTO accounts VALUES (2, NULL, 'Eng', 20, 'null_email_1');");
    h.exec("INSERT INTO accounts VALUES (3, NULL, 'Sales', 30, 'null_email_2');");

    // 1. Build indexes over populated table (including UNIQUE NOCASE & composite UNIQUE & overflow).
    h.exec("CREATE UNIQUE INDEX idx_email ON accounts(email COLLATE NOCASE);");
    h.exec("CREATE UNIQUE INDEX idx_dept_code ON accounts(dept, code DESC);");
    h.exec("CREATE INDEX idx_note ON accounts(note);");

    // Verify PhysicalPlanner selects IndexRangeScan for equality lookup on BINARY-indexed column `dept`.
    let lookup_stmt =
        parse_statement("SELECT id, email FROM accounts WHERE dept = 'Eng';").unwrap();
    let logical = PlanBuilder::build(lookup_stmt, h.db_mut().catalog()).unwrap();
    match PhysicalPlanner::plan(logical) {
        PhysicalPlan::Query(PhysicalOperator::Projection { input, .. }) => {
            assert!(
                matches!(*input, PhysicalOperator::IndexRangeScan { .. }),
                "expected IndexRangeScan for indexed equality lookup, got {input:?}"
            );
        }
        other => panic!("unexpected physical plan: {other:?}"),
    }

    // 2. Multiple NULLs in UNIQUE index allowed; duplicate NOCASE key and composite duplicate rejected atomically.
    h.exec("INSERT INTO accounts VALUES (4, NULL, 'Eng', NULL, 'multi_null_ok');");
    h.exec("INSERT INTO accounts VALUES (5, NULL, 'Eng', NULL, 'multi_comp_null_ok');");
    h.exec("INSERT INTO accounts VALUES (6, 'alice@ex.com', 'Sales', 99, 'dup_nocase_fail');");
    h.exec("INSERT INTO accounts VALUES (7, 'bob@ex.com', 'Eng', 10, 'dup_comp_fail');");

    // Multi-row statement where 2nd row fails UNIQUE index must not leave table or index partially updated.
    h.exec(
        "INSERT INTO accounts VALUES
            (8, 'fresh@ex.com', 'Ops', 50, 'ok'),
            (9, 'ALICE@EX.COM', 'Ops', 51, 'fails_late');",
    );

    // Explicitly verify failure inside `with_transaction` leaves prior committed-in-tx row intact
    // and rejected table+index mutation completely absent.
    h.db_mut()
        .with_transaction(|session| {
            session.execute(
                "INSERT INTO accounts VALUES (10, 'valid_in_tx@ex.com', 'Ops', 70, 'tx_row');",
            )?;
            let err = session.execute(
                "INSERT INTO accounts VALUES (11, 'ALICE@EX.COM', 'Ops', 71, 'atomic_abort');",
            );
            assert!(err.is_err());
            Ok(())
        })
        .expect("outer tx commits");
    run_sqlite_raw(
        &h.sqlite_path,
        &[],
        "INSERT INTO accounts VALUES (10, 'valid_in_tx@ex.com', 'Ops', 70, 'tx_row');",
    )
    .expect("sync reference tx insert");

    // 3. UPDATE indexed columns (swap composite keys, overflow -> inline -> overflow) and DELETE + reinsert.
    h.exec("UPDATE accounts SET email = 'bob_new@ex.com', code = 15 WHERE id = 2;");
    h.exec("UPDATE accounts SET code = 30 - code WHERE id = 1 OR id = 3;");
    let big_note = "z".repeat(260);
    h.exec(&format!(
        "UPDATE accounts SET note = '{big_note}' WHERE id = 4;"
    ));
    h.exec("DELETE FROM accounts WHERE id = 1;");
    h.exec("DELETE FROM accounts WHERE id = 4;");
    // Reusing deleted UNIQUE NOCASE key must succeed now that id=1 was removed.
    h.exec("INSERT INTO accounts VALUES (12, 'alice@ex.com', 'Eng', 20, 'reused_after_del');");

    h.reopen_and_check(&[
        "SELECT id, email, dept, code, note FROM accounts ORDER BY id;",
        "SELECT id, email FROM accounts WHERE dept = 'Eng' ORDER BY id;",
        "SELECT id, dept FROM accounts WHERE note = 'tx_row';",
        "SELECT id FROM accounts WHERE email = 'alice@ex.com';",
    ]);
}

#[test]
fn differential_range_scans_sort_elimination_covering_and_explain() {
    let mut h = DifferentialHarness::new("range_opt", PageSize::new(512).unwrap());

    h.exec(
        "CREATE TABLE employees (
            id INTEGER PRIMARY KEY,
            department TEXT,
            salary INTEGER,
            title TEXT
        );
        CREATE INDEX idx_dept_salary ON employees(department, salary DESC);
        CREATE INDEX idx_email_nocase ON employees(title COLLATE NOCASE);",
    );

    h.exec(
        "INSERT INTO employees VALUES
            (1, 'Engineering', 90000, 'SWE'),
            (2, 'Engineering', 125000, 'Senior'),
            (3, 'Engineering', 150000, 'Staff'),
            (4, 'Engineering', 110000, 'SWE'),
            (5, 'Engineering', 110000, 'Lead'),
            (6, 'Engineering', NULL, 'Intern'),
            (7, 'Sales', 80000, 'AE'),
            (8, 'Sales', 95000, 'Enterprise'),
            (9, 'Sales', 120000, 'VP'),
            (10, NULL, 70000, 'Contractor');",
    );

    assert_range_explain_plans(&mut h);

    // Verify all query results against live SQLite 3.55.0 (before and after reopen).
    let queries = [
        "SELECT id, department, salary, title FROM employees WHERE department = 'Engineering' AND salary > 100000 ORDER BY salary DESC, id ASC;",
        "SELECT department, salary FROM employees WHERE department = 'Engineering' AND salary > 100000 ORDER BY salary DESC;",
        "SELECT department, salary FROM employees WHERE department = 'Engineering' AND salary BETWEEN 90000 AND 125000 ORDER BY salary ASC;",
        "SELECT id, title FROM employees WHERE department = 'Engineering' AND salary = 110000 ORDER BY id;",
        "SELECT id, salary FROM employees WHERE department = 'Sales' AND salary < 100000 AND title = 'AE' ORDER BY salary DESC;",
        "SELECT id, salary FROM employees WHERE department = 'Engineering' AND salary NOT BETWEEN 100000 AND 130000 ORDER BY id;",
        "SELECT id FROM employees WHERE department = 'Engineering' AND salary > NULL;",
        "SELECT id FROM employees WHERE department = 'Engineering' AND salary BETWEEN 200000 AND 100000;",
        "SELECT id FROM employees WHERE department IS NULL;",
        "SELECT id FROM employees WHERE title = 'swe';",
        "SELECT id, department, salary FROM employees ORDER BY department ASC, salary DESC, id ASC LIMIT 5 OFFSET 2;",
    ];
    for q in &queries {
        h.assert_query(q);
    }
    h.reopen_and_check(&queries);
}

fn assert_range_explain_plans(h: &mut DifferentialHarness) {
    // 1. Equality + DESC range + ORDER BY DESC eliminated + covering!
    let eq_range_covering = h
        .db_mut()
        .query(
            "EXPLAIN QUERY PLAN
             SELECT department, salary, id
             FROM employees
             WHERE department = 'Engineering' AND salary > 100000
             ORDER BY salary DESC;",
        )
        .expect("explain covering range");
    let detail_text: Vec<String> = eq_range_covering
        .rows
        .iter()
        .map(|r| match &r[0] {
            Value::Text(s) => s.clone(),
            other => panic!("unexpected explain cell: {other:?}"),
        })
        .collect();
    assert!(
        detail_text.iter().any(|l| {
            l.contains("USING COVERING INDEX idx_dept_salary")
                && l.contains("eq=1")
                && l.contains("range=1")
                && l.contains("dir=FORWARD")
        }),
        "expected covering forward index range scan: {detail_text:?}"
    );
    assert!(
        !detail_text.iter().any(|l| l.contains("ORDER BY")),
        "expected ORDER BY to be eliminated: {detail_text:?}"
    );

    // 2. BETWEEN + ASC on DESC index -> reverse index scan with ORDER BY eliminated!
    let between_rev = h
        .db_mut()
        .query(
            "EXPLAIN QUERY PLAN
             SELECT department, salary, id
             FROM employees
             WHERE department = 'Engineering' AND salary BETWEEN 90000 AND 125000
             ORDER BY salary ASC;",
        )
        .expect("explain reverse between");
    assert!(
        matches!(&between_rev.rows[0][0], Value::Text(s) if s.contains("dir=REVERSE")),
        "expected reverse index range scan: {:?}",
        between_rev.rows
    );
    assert!(
        !between_rev
            .rows
            .iter()
            .any(|r| matches!(&r[0], Value::Text(s) if s.contains("ORDER BY")))
    );

    // 3. Non-indexed expression column retains USE TEMP B-TREE FOR ORDER BY + non-covering lookup.
    let with_sort = h
        .db_mut()
        .query(
            "EXPLAIN QUERY PLAN
             SELECT id, title
             FROM employees
             WHERE department = 'Engineering' AND salary >= 90000
             ORDER BY title;",
        )
        .expect("explain sort fallback");
    assert!(
        with_sort
            .rows
            .iter()
            .any(|r| matches!(&r[0], Value::Text(s) if s.contains("USE TEMP B-TREE FOR ORDER BY")))
    );
    assert!(
        with_sort
            .rows
            .iter()
            .any(|r| matches!(&r[0], Value::Text(s) if s.contains("covering=false")))
    );

    // 4. BINARY equality on TEXT column must NOT use COLLATE NOCASE index (`idx_email_nocase`).
    let nocase_guard = h
        .db_mut()
        .query("EXPLAIN QUERY PLAN SELECT id FROM employees WHERE title = 'swe';")
        .expect("explain nocase guard");
    assert_eq!(
        nocase_guard.rows,
        vec![
            vec![Value::Text("SCAN TABLE employees".to_owned())],
            vec![Value::Text("FILTER".to_owned())],
        ]
    );
}

// ---------------------------------------------------------------------------
// Milestone G — ANALYZE / statistics tests
// ---------------------------------------------------------------------------

/// Verifies that `ANALYZE` populates `sqlite_stat1` identically to SQLite, persists
/// across reopen, and steers index selection using collected cardinality statistics.
#[test]
fn analyze_populates_stat1_persists_and_influences_plan() {
    let mut h = DifferentialHarness::new("analyze_stat1", PageSize::new(4096).unwrap());

    // 1. Schema: table with both a low-cardinality index and a high-cardinality index,
    // plus a composite index to verify multi-column stat1 averages against SQLite.
    h.exec(
        "CREATE TABLE products (
             id INTEGER PRIMARY KEY,
             bucket TEXT NOT NULL,
             sku TEXT NOT NULL,
             price REAL NOT NULL
         );
         CREATE INDEX idx_products_bucket ON products(bucket);
         CREATE INDEX idx_products_sku ON products(sku);
         CREATE INDEX idx_products_bucket_sku ON products(bucket, sku);",
    );

    // 2. Insert 200 rows: 2 distinct buckets ('b0', 'b1'), 100 distinct SKUs ('sku00'..'sku99').
    let mut batch = String::from("BEGIN;\n");
    for i in 0..200_i32 {
        let bucket = if i % 2 == 0 { "b0" } else { "b1" };
        let sku = format!("sku{:02}", i % 100);
        writeln!(
            batch,
            "INSERT INTO products VALUES ({}, '{bucket}', '{sku}', {:.1});",
            i + 1,
            f64::from(i) * 1.5 + 10.0
        )
        .expect("write into String cannot fail");
    }
    batch.push_str("COMMIT;");
    h.exec(&batch);

    // 3. Run ANALYZE on both Rust and SQLite and compare sqlite_stat1 contents directly.
    h.exec("ANALYZE products;");
    h.assert_query("SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx;");

    // 4. Before-and-after sanity check: for `WHERE bucket = 'b0' AND sku = 'sku42'`,
    // ANALYZE collected stat1 (`200 100` vs `200 2`), so the optimizer picks the much more
    // selective index (`idx_products_sku` or composite `idx_products_bucket_sku`) over `idx_products_bucket`.
    let plan_both = h
        .db_mut()
        .query("EXPLAIN QUERY PLAN SELECT id, price FROM products WHERE bucket = 'b0' AND sku = 'sku42';")
        .expect("explain multi-predicate after analyze");
    let chosen_line = plan_both
        .rows
        .iter()
        .filter_map(|r| match &r[0] {
            Value::Text(s) => Some(s.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" | ");
    assert!(
        !chosen_line.contains("idx_products_bucket)"),
        "ANALYZE stats should steer planner away from low-selectivity idx_products_bucket; plan: {chosen_line}"
    );
    assert!(
        chosen_line.contains("idx_products_sku") || chosen_line.contains("idx_products_bucket_sku"),
        "Planner should choose selective SKU/composite index after ANALYZE; plan: {chosen_line}"
    );

    // 5. Low-selectivity single equality on `bucket` (100 of 200 rows) with non-covering projection
    // should prefer sequential TableScan over 100 random lookups.
    let plan_low_sel = h
        .db_mut()
        .query("EXPLAIN QUERY PLAN SELECT id, price FROM products WHERE bucket = 'b0';")
        .expect("explain low selectivity after analyze");
    assert_eq!(
        plan_low_sel.rows,
        vec![
            vec![Value::Text("SCAN TABLE products".to_owned())],
            vec![Value::Text("FILTER".to_owned())],
        ],
        "Expected TableScan for 50% selectivity non-covering query after ANALYZE"
    );

    // 6. High-selectivity single equality on `sku` (2 of 200 rows) should prefer `idx_products_sku`.
    let plan_high_sel = h
        .db_mut()
        .query("EXPLAIN QUERY PLAN SELECT id, price FROM products WHERE sku = 'sku42';")
        .expect("explain high selectivity after analyze");
    assert!(
        plan_high_sel
            .rows
            .iter()
            .any(|r| matches!(&r[0], Value::Text(s) if s.contains("idx_products_sku"))),
        "Expected idx_products_sku for 1% selectivity query; got {:?}",
        plan_high_sel.rows
    );

    // 7. Statistics persist across reopen and still match SQLite after integrity_check.
    let rust_path = h.rust_path.clone();
    h.reopen_and_check(&["SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx;"]);
    h.rust_db = None;
    let db2 = Database::open(&rust_path).expect("reopen after ANALYZE");
    assert!(
        !db2.stats().is_empty(),
        "Stats should be reloaded from sqlite_stat1 on reopen"
    );
    let after_reopen = db2.stats().table("products");
    assert!(
        after_reopen.is_some(),
        "TableStats for 'products' should survive reopen"
    );
    assert_eq!(
        after_reopen.unwrap().row_count,
        200,
        "row_count should be 200 after reopen"
    );
}

/// Verifies that `ANALYZE` without a target analyzes all user tables and that
/// `ANALYZE table` without an explicit index name also analyzes all indexes on that table.
#[test]
fn analyze_whole_database_and_table_level_target() {
    let mut h = DifferentialHarness::new("analyze_all", PageSize::new(4096).unwrap());

    h.exec(
        "CREATE TABLE t1 (a INTEGER PRIMARY KEY, b TEXT);
         CREATE TABLE t2 (x INTEGER PRIMARY KEY, y REAL);
         CREATE INDEX idx_t1_b ON t1(b);
         CREATE INDEX idx_t2_y ON t2(y);",
    );

    // Insert a few rows to make ANALYZE meaningful.
    // Build a single batch so BEGIN/COMMIT are in the same execute() call.
    let mut batch = String::from("BEGIN;\n");
    for i in 0..10_i32 {
        writeln!(batch, "INSERT INTO t1 VALUES ({i}, 'val{i}');")
            .expect("write into String cannot fail");
        writeln!(
            batch,
            "INSERT INTO t2 VALUES ({i}, {:.1});",
            f64::from(i) * 2.0
        )
        .expect("write into String cannot fail");
    }
    batch.push_str("COMMIT;");
    h.exec(&batch);

    // ANALYZE without arguments should analyze all tables.
    h.db_mut()
        .execute("ANALYZE;")
        .expect("ANALYZE with no target should succeed");

    let stat_rows = h
        .db_mut()
        .query("SELECT tbl FROM sqlite_stat1 ORDER BY tbl;")
        .expect("stat1 all tables");
    let tables: HashSet<String> = stat_rows
        .rows
        .iter()
        .filter_map(|r| {
            if let Value::Text(s) = &r[0] {
                Some(s.clone())
            } else {
                None
            }
        })
        .collect();
    assert!(
        tables.contains("t1"),
        "ANALYZE should cover t1; got {tables:?}"
    );
    assert!(
        tables.contains("t2"),
        "ANALYZE should cover t2; got {tables:?}"
    );

    // Now test `ANALYZE t1` — only t1 stats change; we can verify they're present.
    h.db_mut()
        .execute("ANALYZE t1;")
        .expect("ANALYZE t1 should succeed");
    let t1_stat = h
        .db_mut()
        .query("SELECT idx, stat FROM sqlite_stat1 WHERE tbl = 't1' AND idx = 'idx_t1_b';")
        .expect("t1 stat row");
    assert!(
        !t1_stat.rows.is_empty(),
        "ANALYZE t1 should produce a stat row for idx_t1_b"
    );
}

fn leaf_scan_is_index(plan: &PhysicalPlan) -> Option<bool> {
    fn visit(op: &PhysicalOperator) -> bool {
        match op {
            PhysicalOperator::IndexRangeScan { .. }
            | PhysicalOperator::IndexNestedLoopJoin { .. } => true,
            PhysicalOperator::ConstantRow
            | PhysicalOperator::Rows(_)
            | PhysicalOperator::TableScan { .. }
            | PhysicalOperator::RowidScan { .. }
            | PhysicalOperator::NestedLoopJoin { .. }
            | PhysicalOperator::HashJoin { .. }
            | PhysicalOperator::Compound { .. }
            | PhysicalOperator::CteScan { .. } => false,
            PhysicalOperator::Projection { input, .. }
            | PhysicalOperator::Filter { input, .. }
            | PhysicalOperator::Sort { input, .. }
            | PhysicalOperator::Aggregate { input, .. }
            | PhysicalOperator::Window { input, .. }
            | PhysicalOperator::Distinct { input }
            | PhysicalOperator::Limit { input, .. }
            | PhysicalOperator::SubqueryScan { input, .. }
            | PhysicalOperator::WithCtes { input, .. }
            | PhysicalOperator::SubqueryScope { input, .. } => visit(input),
        }
    }
    match plan {
        PhysicalPlan::Query(op) => Some(visit(op)),
        _ => None,
    }
}

/// Verifies that the cost model switches between `IndexRangeScan` and `TableScan`
/// depending on whether ANALYZE statistics indicate high or low selectivity.
#[test]
fn cost_model_switches_between_index_and_table_scan_with_stats() {
    use sqlite_core::__internal::{PhysicalPlanner, PlanBuilder, parse_statement};
    use sqlite_core::{DatabaseStats, IndexStats, TableStats};

    // Build a minimal in-memory database with a schema that has an index.
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).expect("in-memory db");
    db.execute(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT NOT NULL, amount REAL);
         CREATE INDEX idx_orders_status ON orders(status);",
    )
    .expect("setup schema");

    // Collect the catalog AFTER creating the schema.
    let catalog = db.catalog().clone();

    // ---- Scenario A: High-selectivity stats (1 matching row out of 10 000) ----
    // Build stats manually to control exact cardinality.
    let mut high_sel_stats = DatabaseStats::default();
    high_sel_stats.set_table(
        "orders",
        TableStats::from_row_count(10_000, catalog.get_table("orders").unwrap(), 4096),
    );
    high_sel_stats.set_index(
        "orders",
        "idx_orders_status",
        IndexStats {
            table_name: "orders".to_owned(),
            index_name: "idx_orders_status".to_owned(),
            row_count: 10_000,
            stat1_counts: vec![10_000, 1], // 1 avg row per distinct status value
        },
    );

    // Use a non-covering query (selects `amount` which is NOT in the index) so the
    // cost model must account for random table lookups in both scenarios.
    let stmt_eq = parse_statement("SELECT id, amount FROM orders WHERE status = 'pending';")
        .expect("parse eq query");
    let logical_eq = PlanBuilder::build(stmt_eq, &catalog).expect("plan eq query");
    let physical_eq = PhysicalPlanner::plan_with_stats(logical_eq, &high_sel_stats);

    assert_eq!(
        leaf_scan_is_index(&physical_eq),
        Some(true),
        "With 10 000 rows and avg 1 match, planner should choose IndexRangeScan; got {physical_eq:?}"
    );

    // ---- Scenario B: Low-selectivity stats (5 000 matching rows out of 10 000) ----
    // With 5 000 non-covering lookups, index cost ≈ 5002 > table scan cost ≈ 2550.
    let mut low_sel_stats = DatabaseStats::default();
    low_sel_stats.set_table(
        "orders",
        TableStats::from_row_count(10_000, catalog.get_table("orders").unwrap(), 4096),
    );
    low_sel_stats.set_index(
        "orders",
        "idx_orders_status",
        IndexStats {
            table_name: "orders".to_owned(),
            index_name: "idx_orders_status".to_owned(),
            row_count: 10_000,
            stat1_counts: vec![10_000, 5_000], // 5 000 avg rows per distinct value
        },
    );

    // Non-covering (selects `amount`): index cost = 2 + 5000*(0.15+0.85)=5002,
    // table scan cost ≈ 50*1 + 10000*0.25=2550. TableScan should win.
    let stmt_eq2 = parse_statement("SELECT id, amount FROM orders WHERE status = 'active';")
        .expect("parse low-sel query");
    let logical_eq2 = PlanBuilder::build(stmt_eq2, &catalog).expect("plan low-sel query");
    let physical_eq2 = PhysicalPlanner::plan_with_stats(logical_eq2, &low_sel_stats);

    assert_eq!(
        leaf_scan_is_index(&physical_eq2),
        Some(false),
        "With avg 5 000 out of 10 000 rows matched, planner should prefer TableScan; got {physical_eq2:?}"
    );
}

// ---------------------------------------------------------------------------
// Milestone H — Relational query execution (JOINs, Aggregates, GROUP BY, HAVING, DISTINCT)
// ---------------------------------------------------------------------------

fn setup_org_schema_and_data(h: &mut DifferentialHarness) {
    h.exec(
        "CREATE TABLE departments (
             id INTEGER PRIMARY KEY,
             name TEXT NOT NULL
         );
         CREATE TABLE employees (
             id INTEGER PRIMARY KEY,
             department_id INTEGER,
             name TEXT NOT NULL,
             salary REAL NOT NULL
         );
         CREATE TABLE badges (
             id INTEGER PRIMARY KEY,
             emp_id INTEGER NOT NULL,
             code TEXT NOT NULL
         );
         CREATE INDEX idx_emp_dept ON employees(department_id);",
    );

    let mut batch = String::from("BEGIN;\n");
    batch.push_str(
        "INSERT INTO departments VALUES (1, 'Eng'), (2, 'Sales'), (3, 'HR'), (4, 'EmptyDept');\n",
    );
    for i in 1..=40_i32 {
        let dept = if i <= 25 {
            1
        } else if i <= 35 {
            2
        } else {
            3
        };
        let salary = 50_000.0 + f64::from(i) * 1000.0;
        writeln!(
            batch,
            "INSERT INTO employees VALUES ({i}, {dept}, 'emp_{i}', {salary:.1});"
        )
        .expect("write into String");
    }
    batch.push_str("INSERT INTO employees VALUES (41, NULL, 'contractor', 75000.0);\n");
    batch.push_str(
        "INSERT INTO badges VALUES (1, 1, 'B-001'), (2, 2, 'B-002'), (3, 36, 'B-036');\n",
    );
    batch.push_str("COMMIT;\nANALYZE;");
    h.exec(&batch);
}

#[test]
fn differential_joins_inner_left_and_multiway() {
    let mut h = DifferentialHarness::new("milestone_h_joins", PageSize::new(512).unwrap());
    setup_org_schema_and_data(&mut h);

    // 1. INNER JOIN with aliases, selective WHERE, and ORDER BY.
    h.assert_query(
        "SELECT d.name, e.id, e.name, e.salary
         FROM departments d
         INNER JOIN employees e ON e.department_id = d.id
         WHERE e.salary >= 80000.0
         ORDER BY e.id;",
    );

    // 2. LEFT JOIN preserving EmptyDept with NULL right columns.
    h.assert_query(
        "SELECT d.id, d.name, e.id, e.name
         FROM departments d
         LEFT JOIN employees e ON e.department_id = d.id
         ORDER BY d.id, e.id;",
    );

    // 3. LEFT JOIN semantics: ON vs WHERE filtering + anti-join (`WHERE e.id IS NULL`).
    h.assert_query(
        "SELECT d.name, e.name
         FROM departments d
         LEFT JOIN employees e ON e.department_id = d.id AND e.salary > 82000.0
         ORDER BY d.id, e.id;",
    );
    h.assert_query(
        "SELECT d.id, d.name
         FROM departments d
         LEFT JOIN employees e ON e.department_id = d.id
         WHERE e.id IS NULL
         ORDER BY d.id;",
    );

    // 4. Multi-way 3-table join + qualified wildcard + unindexed NLJ (`badges` has no index on emp_id).
    h.assert_query(
        "SELECT d.name, b.*
         FROM departments d
         INNER JOIN employees e ON e.department_id = d.id
         INNER JOIN badges b ON b.emp_id = e.id
         ORDER BY b.id;",
    );

    // 5. Ambiguous unqualified column reference must fail cleanly.
    let ambig_rust = h.db_mut().query(
        "SELECT id FROM departments JOIN employees ON departments.id = employees.department_id;",
    );
    assert!(
        ambig_rust.is_err(),
        "ambiguous column id should be rejected"
    );
}

#[test]
fn differential_join_ordering_and_indexed_probe() {
    let mut h = DifferentialHarness::new("milestone_h_join_order", PageSize::new(512).unwrap());
    setup_org_schema_and_data(&mut h);

    let eqp_left = h
        .db_mut()
        .query(
            "EXPLAIN QUERY PLAN
             SELECT d.name, e.salary
             FROM departments d
             LEFT JOIN employees e ON e.department_id = d.id;",
        )
        .expect("explain left join");
    assert!(
        eqp_left.rows.iter().any(
            |r| matches!(&r[0], Value::Text(s) if s.contains("LEFT JOIN TABLE employees USING INDEX idx_emp_dept"))
        ),
        "expected IndexNestedLoopJoin via idx_emp_dept, got {:?}",
        eqp_left.rows
    );

    let eqp_reordered = h
        .db_mut()
        .query(
            "EXPLAIN QUERY PLAN
             SELECT d.name, e.name
             FROM employees e
             INNER JOIN departments d ON d.id = e.department_id;",
        )
        .expect("explain reordered inner join");
    let first_scan = eqp_reordered.rows.first().and_then(|r| match &r[0] {
        Value::Text(s) => Some(s.as_str()),
        _ => None,
    });
    assert_eq!(
        first_scan,
        Some("SCAN TABLE departments"),
        "expected cost-based join planner to drive with smaller table `departments`, got {:?}",
        eqp_reordered.rows
    );

    // Verify reordered INNER JOIN executes with exact parity (including `SELECT *` column order).
    h.assert_query(
        "SELECT *
         FROM employees e
         INNER JOIN departments d ON d.id = e.department_id
         ORDER BY e.id
         LIMIT 5;",
    );
}

#[test]
fn differential_aggregates_group_by_having_and_distinct() {
    let mut h = DifferentialHarness::new("milestone_h_agg", PageSize::new(512).unwrap());

    h.exec(
        "CREATE TABLE departments (
             id INTEGER PRIMARY KEY,
             name TEXT NOT NULL
         );
         CREATE TABLE employees (
             id INTEGER PRIMARY KEY,
             department_id INTEGER NOT NULL,
             role TEXT,
             salary REAL
         );
         CREATE INDEX idx_emp_dept ON employees(department_id);
         INSERT INTO departments VALUES
             (1, 'Engineering'),
             (2, 'Sales'),
             (3, 'Research'),
             (4, 'Empty');
         INSERT INTO employees VALUES
             (1, 1, 'SWE', 120000.0),
             (2, 1, 'SWE', 140000.0),
             (3, 1, 'Staff', 180000.0),
             (4, 1, NULL, NULL),
             (5, 2, 'AE', 90000.0),
             (6, 2, 'AE', 110000.0),
             (7, 2, 'SDR', 70000.0),
             (8, 3, 'Scientist', 160000.0),
             (9, 3, 'Scientist', 150000.0);
         ANALYZE;",
    );

    // 1. Target Milestone H query from architecture review!
    h.assert_query(
        "SELECT
             d.name,
             COUNT(e.id) AS employee_count,
             AVG(e.salary) AS average_salary
         FROM departments d
         LEFT JOIN employees e
             ON e.department_id = d.id
         GROUP BY d.id, d.name
         HAVING COUNT(e.id) > 2
         ORDER BY average_salary DESC;",
    );

    // 2. All aggregates over LEFT JOIN including empty department (`COUNT` = 0, `SUM`/`AVG`/`MIN`/`MAX` = NULL).
    h.assert_query(
        "SELECT
             d.name,
             COUNT(*) AS row_cnt,
             COUNT(e.id) AS emp_cnt,
             COUNT(e.salary) AS sal_cnt,
             COUNT(DISTINCT e.role) AS distinct_roles,
             SUM(e.salary) AS total_sal,
             AVG(e.salary) AS avg_sal,
             MIN(e.salary) AS min_sal,
             MAX(e.salary) AS max_sal
         FROM departments d
         LEFT JOIN employees e ON e.department_id = d.id
         GROUP BY d.id, d.name
         ORDER BY d.id;",
    );

    // 3. Global aggregates without GROUP BY (non-empty and empty input).
    h.assert_query(
        "SELECT COUNT(*), COUNT(role), COUNT(DISTINCT department_id), SUM(id), AVG(salary), MIN(role), MAX(role)
         FROM employees;",
    );
    h.assert_query(
        "SELECT COUNT(*), COUNT(role), SUM(salary), AVG(salary), MIN(salary), MAX(salary)
         FROM employees
         WHERE id < 0;",
    );

    // 4. Empty input WITH GROUP BY must return 0 rows.
    h.assert_query(
        "SELECT department_id, COUNT(*)
         FROM employees
         WHERE id < 0
         GROUP BY department_id;",
    );

    // 5. DISTINCT duplicate elimination with NULLs, ORDER BY, LIMIT, OFFSET.
    h.assert_query("SELECT DISTINCT role FROM employees ORDER BY role;");
    h.assert_query(
        "SELECT DISTINCT department_id, role
         FROM employees
         ORDER BY department_id DESC, role ASC
         LIMIT 4 OFFSET 1;",
    );

    h.reopen_and_check(&[
        "SELECT d.name, COUNT(e.id) AS employee_count, AVG(e.salary) AS average_salary FROM departments d LEFT JOIN employees e ON e.department_id = d.id GROUP BY d.id, d.name HAVING COUNT(e.id) > 2 ORDER BY average_salary DESC;",
        "SELECT DISTINCT role FROM employees ORDER BY role;",
    ]);
}

#[test]
fn differential_i64_max_rowid_fallback_and_integrity() {
    let mut h = DifferentialHarness::new("i64_max_rowid", PageSize::new(4096).unwrap());

    h.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);");
    h.exec("INSERT INTO items (id, label) VALUES (9223372036854775807, 'max_row');");
    h.exec("INSERT INTO items (id, label) VALUES (NULL, 'fallback_single');");

    let mut stmt = h
        .db_mut()
        .prepare("INSERT INTO items (id, label) VALUES (?1, ?2);")
        .expect("prepare NULL fallback insert");
    stmt.bind(1, Value::Null).expect("bind NULL id");
    stmt.bind(2, "fallback_prepared").expect("bind label");
    h.db_mut()
        .execute_prepared(&mut stmt)
        .expect("prepared NULL insert after i64::MAX should succeed");
    run_sqlite_raw(
        &h.sqlite_path,
        &["-bail"],
        "INSERT INTO items (id, label) VALUES (NULL, 'fallback_prepared');",
    )
    .expect("sqlite fallback prepared equivalent should succeed");

    // Multi-row batch crossing i64::MAX within the same statement.
    h.exec("CREATE TABLE batch_items (id INTEGER PRIMARY KEY, tag TEXT NOT NULL);");
    h.exec("INSERT INTO batch_items (id, tag) VALUES (9223372036854775807, 'b_max'), (NULL, 'b_fallback');");

    let qr = h
        .db_mut()
        .query("SELECT id, label FROM items ORDER BY id;")
        .expect("select items from rust");
    assert_eq!(qr.rows.len(), 3);
    let mut labels: Vec<String> = Vec::new();
    for row in &qr.rows {
        let Value::Integer(rowid) = row[0] else {
            panic!("expected integer id, got {:?}", row[0]);
        };
        assert!(rowid > 0, "fallback rowid must be positive, got {rowid}");
        let Value::Text(ref label) = row[1] else {
            panic!("expected text label, got {:?}", row[1]);
        };
        labels.push(label.clone());
    }
    labels.sort();
    assert_eq!(
        labels,
        vec![
            "fallback_prepared".to_owned(),
            "fallback_single".to_owned(),
            "max_row".to_owned(),
        ]
    );
    assert_eq!(qr.rows[2][0], Value::Integer(i64::MAX));
    assert_eq!(qr.rows[2][1], Value::Text("max_row".to_owned()));

    // Deterministic values except random rowids match identically on both engines.
    h.assert_query("SELECT COUNT(*), MAX(id) FROM items;");
    h.assert_query("SELECT label FROM items WHERE id = 9223372036854775807;");
    h.assert_query("SELECT tag FROM batch_items ORDER BY tag;");

    // Check PRAGMA integrity_check in sqlite-rs and external SQLite 3.55.0 on both files.
    let rs_integrity = h
        .db_mut()
        .query("PRAGMA integrity_check;")
        .expect("rust integrity_check");
    assert_eq!(rs_integrity.rows, vec![vec![Value::Text("ok".to_owned())]]);
    let ref_integrity = run_sqlite_raw(&h.sqlite_path, &[], "PRAGMA integrity_check;")
        .expect("sqlite ref integrity_check");
    assert_eq!(ref_integrity.trim(), "ok");

    h.reopen_and_check(&[
        "SELECT COUNT(*), MAX(id) FROM items;",
        "SELECT label FROM items WHERE id = 9223372036854775807;",
        "SELECT tag FROM batch_items ORDER BY tag;",
    ]);
}
