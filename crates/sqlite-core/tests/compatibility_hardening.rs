//! Milestone I compatibility hardening: join/aggregate edge cases, planner/cache isolation,
//! concurrency interactions, and seeded differential SQL fuzzing against SQLite 3.55.0.

mod common;

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, PageSize, Value};

fn sqlite_cli_path() -> PathBuf {
    common::resolve_sqlite3_bin()
}

fn unique_pair(label: &str) -> (PathBuf, PathBuf) {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let pid = std::process::id();
    let dir = std::env::temp_dir();
    (
        dir.join(format!("sqlite_rs_hardening_rust_{label}_{pid}_{nanos}.db")),
        dir.join(format!("sqlite_rs_hardening_ref_{label}_{pid}_{nanos}.db")),
    )
}

fn cleanup_db(path: &Path) {
    let _ = std::fs::remove_file(path);
    if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
        let _ = std::fs::remove_file(path.with_file_name(format!("{name}-journal")));
    }
}

fn run_sqlite(db_path: &Path, args: &[&str], sql: &str) -> Result<String, String> {
    let sqlite = sqlite_cli_path();
    assert!(sqlite.exists(), "missing sqlite3 at {}", sqlite.display());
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

    let out = cmd.output().expect("sqlite3 should execute");
    if out.status.success() {
        Ok(String::from_utf8(out.stdout)
            .expect("valid utf-8")
            .replace("\r\n", "\n"))
    } else {
        Err(String::from_utf8_lossy(&out.stderr).into_owned())
    }
}

fn parse_sqlite_quote_rows(raw: &str) -> Vec<Vec<Value>> {
    let chars: Vec<char> = raw.chars().collect();
    let mut rows = Vec::new();
    let mut idx = 0;

    while idx < chars.len() {
        while idx < chars.len() && (chars[idx] == '\n' || chars[idx] == '\r') {
            idx += 1;
        }
        if idx >= chars.len() {
            break;
        }
        let mut row = Vec::new();
        loop {
            let (val, next) = parse_quote_cell(&chars, idx);
            row.push(val);
            idx = next;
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

fn parse_quote_cell(chars: &[char], mut idx: usize) -> (Value, usize) {
    if chars.get(idx) == Some(&'\'') {
        idx += 1;
        let mut s = String::new();
        while idx < chars.len() {
            if chars[idx] == '\'' {
                if chars.get(idx + 1) == Some(&'\'') {
                    s.push('\'');
                    idx += 2;
                    continue;
                }
                idx += 1;
                break;
            }
            s.push(chars[idx]);
            idx += 1;
        }
        return (Value::Text(s), idx);
    }
    let start = idx;
    while idx < chars.len() && chars[idx] != ',' && chars[idx] != '\n' && chars[idx] != '\r' {
        idx += 1;
    }
    let token: String = chars[start..idx].iter().collect();
    let t = token.trim();
    let val = if t == "NULL" {
        Value::Null
    } else if let Ok(i) = t.parse::<i64>() {
        Value::Integer(i)
    } else if let Ok(f) = t.parse::<f64>() {
        Value::Real(f)
    } else {
        Value::Text(t.to_owned())
    };
    (val, idx)
}

fn rows_equal(a: &[Vec<Value>], b: &[Vec<Value>]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(ra, rb)| {
            ra.len() == rb.len()
                && ra.iter().zip(rb).all(|(va, vb)| match (va, vb) {
                    (Value::Null, Value::Null) => true,
                    (Value::Integer(x), Value::Integer(y)) => x == y,
                    (Value::Real(x), Value::Real(y)) => {
                        x.to_bits() == y.to_bits()
                            || (x.is_nan() && y.is_nan())
                            || (x - y).abs() < 1e-9
                            || ((x - y).abs() / x.abs().max(y.abs()).max(1.0)) < 1e-9
                    }
                    (Value::Text(x), Value::Text(y)) => x == y,
                    (Value::Blob(x), Value::Blob(y)) => x == y,
                    _ => false,
                })
        })
}

struct Harness {
    rust_path: PathBuf,
    sqlite_path: PathBuf,
    db: Option<Database<DatabaseFile, FileJournalStore>>,
}

impl Harness {
    fn new(label: &str, page_size: PageSize) -> Self {
        let (rust_path, sqlite_path) = unique_pair(label);
        cleanup_db(&rust_path);
        cleanup_db(&sqlite_path);

        let pragma = format!("PRAGMA page_size = {}; VACUUM;", page_size.get());
        run_sqlite(&sqlite_path, &[], &pragma).expect("init sqlite");
        let db = Database::create(&rust_path, page_size).expect("create rust db");
        Self {
            rust_path,
            sqlite_path,
            db: Some(db),
        }
    }

    fn db_mut(&mut self) -> &mut Database<DatabaseFile, FileJournalStore> {
        self.db.as_mut().expect("db open")
    }

    fn exec(&mut self, sql: &str) {
        let r = self.db_mut().execute(sql);
        let s = run_sqlite(&self.sqlite_path, &["-bail"], sql);
        assert_eq!(
            r.is_ok(),
            s.is_ok(),
            "exec outcome mismatch for:\n{sql}\nrust={r:?}\nsqlite={s:?}"
        );
    }

    fn assert_query(&mut self, sql: &str) {
        let rq = self.db_mut().query(sql);
        let sq = run_sqlite(&self.sqlite_path, &["-quote"], sql);
        match (rq, sq) {
            (Ok(r), Ok(raw)) => {
                let srows = parse_sqlite_quote_rows(&raw);
                assert!(
                    rows_equal(&r.rows, &srows),
                    "row mismatch for `{sql}`:\n  rust:   {:?}\n  sqlite: {srows:?}",
                    r.rows
                );
            }
            (Err(_), Err(_)) => {}
            (r, s) => panic!("outcome mismatch for `{sql}`:\n  rust={r:?}\n  sqlite={s:?}"),
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.db = None;
        cleanup_db(&self.rust_path);
        cleanup_db(&self.sqlite_path);
    }
}

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn gen_usize(&mut self, upper: usize) -> usize {
        usize::try_from(self.next_u64() % (upper as u64)).expect("bounded")
    }
}

/// Hardening Category 1: Join NULL keys, duplicate multiplicity, 3-table `(INNER + LEFT)` covering safety,
/// `IS` join predicates, and self-joins.
#[test]
fn hardening_join_edge_cases_nulls_duplicates_self_joins() {
    let mut h = Harness::new("join_edge", PageSize::new(512).unwrap());
    h.exec(
        "CREATE TABLE left_t (id INTEGER PRIMARY KEY, k INTEGER, tag TEXT);
         CREATE TABLE right_t (id INTEGER PRIMARY KEY, k INTEGER, val INTEGER, note TEXT);
         CREATE TABLE extra_t (id INTEGER PRIMARY KEY, r_k INTEGER, label TEXT);
         CREATE INDEX idx_right_k ON right_t(k);
         CREATE INDEX idx_extra_rk ON extra_t(r_k);

         INSERT INTO left_t VALUES
             (1, NULL, 'l_null1'),
             (2, 10,   'l_dup1'),
             (3, 10,   'l_dup2'),
             (4, 20,   'l_match'),
             (5, 30,   'l_miss');

         INSERT INTO right_t VALUES
             (1, NULL, 100, 'r_null1'),
             (2, NULL, 200, 'r_null2'),
             (3, 10,   300, 'r_dup1'),
             (4, 10,   400, 'r_dup2'),
             (5, 20,   500, 'r_twenty');

         INSERT INTO extra_t VALUES
             (1, 10, 'e_ten'),
             (2, NULL, 'e_null');
         ANALYZE;",
    );

    // NULL keys must NOT match `=`, duplicates must emit M x N pairs.
    h.assert_query(
        "SELECT l.id, r.id, r.val FROM left_t l INNER JOIN right_t r ON l.k = r.k ORDER BY l.id, r.id;",
    );
    h.assert_query(
        "SELECT l.id, l.tag, r.id, r.val FROM left_t l LEFT JOIN right_t r ON l.k = r.k ORDER BY l.id, r.id;",
    );

    // Null-safe `IS` join predicate matches NULL with NULL.
    h.assert_query(
        "SELECT l.id, r.id FROM left_t l INNER JOIN right_t r ON l.k IS r.k ORDER BY l.id, r.id;",
    );

    // 3-table `(INNER + LEFT)` where `right_t.note` is ONLY used in `extra_t` / `WHERE` filter
    // to ensure covering-index join pruning never drops `right_t.note`.
    h.assert_query(
        "SELECT l.id, r.id, x.label
         FROM left_t l
         INNER JOIN right_t r ON r.k = l.k
         LEFT JOIN extra_t x ON x.r_k = r.k
         WHERE r.note != 'r_dup1'
         ORDER BY l.id, r.id, x.id;",
    );

    // Self-join with aliases.
    h.assert_query(
        "SELECT a.id, b.id FROM left_t a LEFT JOIN left_t b ON a.k = b.k AND a.id < b.id ORDER BY a.id, b.id;",
    );

    // Unqualified ambiguous column / wrong qualifier must fail on both engines.
    h.assert_query("SELECT k FROM left_t l JOIN right_t r ON l.k = r.k;");
    h.assert_query("SELECT missing.k FROM left_t l;");
}

/// Hardening Categories 2 & 3: Aggregate overflow, mixed numeric types, GROUP BY expressions &
/// alias precedence, HAVING without GROUP BY, and DISTINCT edge cases.
#[test]
fn hardening_aggregates_overflow_grouping_and_having_parity() {
    let mut h = Harness::new("agg_edge", PageSize::new(512).unwrap());
    h.exec(
        "CREATE TABLE nums (id INTEGER PRIMARY KEY, grp INTEGER, x INTEGER, y REAL, label TEXT);
         INSERT INTO nums VALUES
             (1, 1, 10,   1.5, 'a'),
             (2, 1, 20,   2.5, 'a'),
             (3, 1, NULL, NULL, NULL),
             (4, 2, 5,    NULL, 'b'),
             (5, 2, 5,    3.0, '10.5');

         CREATE TABLE big_int (id INTEGER PRIMARY KEY, v INTEGER);
         INSERT INTO big_int VALUES (1, 9223372036854775807), (2, 1);

         CREATE TABLE big_mix (id INTEGER PRIMARY KEY, v);
         INSERT INTO big_mix VALUES (1, 9223372036854775807), (2, 1.0);",
    );

    // SUM integer overflow fails cleanly (`integer overflow`), while AVG promotes to float,
    // and mixed float+int SUM promotes to float.
    h.assert_query("SELECT SUM(v) FROM big_int;");
    h.assert_query("SELECT AVG(v) FROM big_int;");
    h.assert_query("SELECT SUM(v) FROM big_mix;");

    // Mixed numeric + text SUM/AVG/MIN/MAX + NULL handling + COUNT(DISTINCT).
    h.assert_query(
        "SELECT grp, COUNT(*), COUNT(x), COUNT(DISTINCT x), SUM(x), AVG(x), SUM(label), MIN(label), MAX(label)
         FROM nums
         GROUP BY grp
         ORDER BY grp;",
    );

    // GROUP BY arbitrary expression + alias fallback vs table-column precedence.
    h.assert_query("SELECT grp + 10 AS g2, COUNT(*), SUM(x) FROM nums GROUP BY g2 ORDER BY g2;");
    h.assert_query("SELECT y AS grp, COUNT(*) FROM nums GROUP BY grp ORDER BY grp;");
    h.assert_query("SELECT grp, x, COUNT(*) FROM nums GROUP BY grp, x ORDER BY grp, x;");

    // HAVING without GROUP BY (valid with aggregate, invalid on non-aggregate query).
    h.assert_query("SELECT COUNT(*) FROM nums HAVING COUNT(*) = 5;");
    h.assert_query("SELECT COUNT(*) FROM nums WHERE id < 0 HAVING COUNT(*) = 0;");
    h.assert_query("SELECT COUNT(*) FROM nums WHERE id < 0 HAVING COUNT(*) > 0;");
    h.assert_query("SELECT x FROM nums HAVING x > 5;");

    // DISTINCT over NULLs and mixed int/real equality (`1` vs `1.0`).
    h.assert_query("SELECT DISTINCT grp, x FROM nums ORDER BY grp, x;");
}

/// Hardening Categories 4 & 5 + Section 2 caveat: verifies `ExecutionStats` cache isolation across
/// consecutive queries, indexed vs unindexed join efficiency, and multi-session lock/snapshot behavior.
#[test]
fn hardening_metrics_isolation_join_calibration_and_concurrency() {
    let (rust_path, _) = unique_pair("metrics_iso");
    cleanup_db(&rust_path);

    let mut db = Database::create(&rust_path, PageSize::new(512).unwrap()).expect("create db");
    db.execute(
        "CREATE TABLE parent (id INTEGER PRIMARY KEY, code TEXT NOT NULL);
         CREATE TABLE child (id INTEGER PRIMARY KEY, p_id INTEGER NOT NULL, payload TEXT NOT NULL);
         CREATE TABLE unindexed (id INTEGER PRIMARY KEY, p_id INTEGER NOT NULL, note TEXT NOT NULL);
         CREATE INDEX idx_child_pid ON child(p_id);",
    )
    .expect("schema");

    let mut batch = String::from("BEGIN;\n");
    for p in 1..=30_i32 {
        writeln!(batch, "INSERT INTO parent VALUES ({p}, 'P{p}');").expect("write");
    }
    for c in 1..=120_i32 {
        let p_id = (c % 30) + 1;
        writeln!(
            batch,
            "INSERT INTO child VALUES ({c}, {p_id}, 'payload_{c}');"
        )
        .expect("write");
        writeln!(
            batch,
            "INSERT INTO unindexed VALUES ({c}, {p_id}, 'note_{c}');"
        )
        .expect("write");
    }
    batch.push_str("COMMIT;\nANALYZE;");
    db.execute(&batch).expect("populate + analyze");

    // Prior unrelated query populates/uses pager; subsequent query stats must reflect ONLY itself.
    let (_warmup, warmup_stats) = db
        .query_with_stats("SELECT id FROM child ORDER BY id;")
        .expect("warmup");
    assert!(warmup_stats.table_pages_visited >= 1);

    let (cov_res, cov_stats) = db
        .query_with_stats("SELECT p_id FROM child WHERE p_id = 3;")
        .expect("covering seek");
    assert_eq!(cov_res.rows.len(), 4);
    assert_eq!(cov_stats.table_pages_visited, 0);
    assert!(cov_stats.cache_hits + cov_stats.cache_misses > 0);

    // Cache isolation check: a non-matching lower-bound seek (`p_id = 0`) right after `cov_stats`
    // must report ONLY its own pages/rows (`rows_returned = 0`, `table_pages_visited = 0`,
    // `cache_hits + cache_misses == index_pages_visited`), and with M2.4 cache validation
    // the warm index pages remain cached across standalone queries (`cache_hits > 0`, `cache_misses == 0`).
    let (empty_res, empty_stats) = db
        .query_with_stats("SELECT p_id FROM child WHERE p_id = 0;")
        .expect("empty seek");
    assert_eq!(empty_res.rows.len(), 0);
    assert_eq!(empty_stats.rows_returned, 0);
    assert_eq!(empty_stats.table_pages_visited, 0);
    assert_eq!(
        empty_stats.cache_hits + empty_stats.cache_misses,
        empty_stats.index_pages_visited
    );
    assert!(empty_stats.cache_hits > 0);
    assert_eq!(empty_stats.cache_misses, 0);
    assert!(
        empty_stats.rows_examined < cov_stats.rows_examined,
        "empty seek ({}) should examine fewer index entries than 4-row seek ({})",
        empty_stats.rows_examined,
        cov_stats.rows_examined
    );

    // Calibration check: selective indexed join (`WHERE p.id = 2`, 4 of 120 rows) vs unindexed NLJ.
    let (idx_join_res, idx_join_stats) = db
        .query_with_stats(
            "SELECT p.code, c.payload FROM parent p INNER JOIN child c ON c.p_id = p.id WHERE p.id = 2;",
        )
        .expect("indexed join");
    let (nlj_res, nlj_stats) = db
        .query_with_stats(
            "SELECT p.code, u.note FROM parent p INNER JOIN unindexed u ON u.p_id = p.id WHERE p.id = 2;",
        )
        .expect("unindexed nlj");
    assert_eq!(idx_join_res.rows.len(), 4);
    assert_eq!(nlj_res.rows.len(), 4);
    assert!(idx_join_stats.index_pages_visited >= 1);
    assert!(
        idx_join_stats.rows_examined < nlj_stats.rows_examined,
        "indexed join ({}) should examine fewer cells than unindexed table-scan join ({})",
        idx_join_stats.rows_examined,
        nlj_stats.rows_examined
    );

    // Concurrent reader sees committed state while another handle exists; failed write rolls back
    // without leaving dirty stats.
    let reader_conn = Database::open(&rust_path).expect("second reader");
    assert_eq!(reader_conn.stats().table("child").unwrap().row_count, 120);
    drop(reader_conn);

    let rollback_res = db.with_transaction(|sess| {
        sess.execute("INSERT INTO parent VALUES (99, 'TEMP');")?;
        let inside = sess.execute("SELECT COUNT(*) FROM parent;")?;
        assert!(matches!(
            inside[0],
            sqlite_core::ExecutionResult::Query(ref q) if q.rows == vec![vec![Value::Integer(31)]]
        ));
        sess.execute("ROLLBACK;")?;
        Ok(())
    });
    assert!(rollback_res.is_ok());
    let after_rb = db.query("SELECT COUNT(*) FROM parent;").expect("after rb");
    assert_eq!(after_rb.rows, vec![vec![Value::Integer(30)]]);

    drop(db);
    cleanup_db(&rust_path);
}

/// Hardening Category 6: Seeded differential SQL fuzzer generating random joins, aggregates,
/// GROUP BY, HAVING, DISTINCT, ORDER BY, LIMIT/OFFSET, and DML steps against SQLite 3.55.0.
#[test]
fn hardening_seeded_differential_relational_fuzz_60_queries() {
    let mut h = Harness::new("rel_fuzz", PageSize::new(512).unwrap());
    h.exec(
        "CREATE TABLE t_a (id INTEGER PRIMARY KEY, k INTEGER, grp TEXT, amt REAL);
         CREATE TABLE t_b (id INTEGER PRIMARY KEY, a_k INTEGER, cat TEXT, score REAL);
         CREATE TABLE t_c (id INTEGER PRIMARY KEY, b_id INTEGER, flag INTEGER);
         CREATE INDEX idx_b_ak ON t_b(a_k);
         CREATE INDEX idx_c_bid ON t_c(b_id);",
    );

    let mut rng = Rng(0xDEAD_BEEF_CAFE_BABE);
    let mut seed_dml = String::from("BEGIN;\n");
    for i in 1..=18_i32 {
        let k_expr = if rng.gen_usize(5) == 0 {
            "NULL".to_owned()
        } else {
            format!("{}", rng.gen_usize(6) + 1)
        };
        let grp = ["alpha", "beta", "gamma"][rng.gen_usize(3)];
        let amt = f64::from(i) * 1.25;
        writeln!(
            seed_dml,
            "INSERT INTO t_a VALUES ({i}, {k_expr}, '{grp}', {amt:.2});"
        )
        .expect("write");
    }
    for i in 1..=20_i32 {
        let ak_expr = if rng.gen_usize(5) == 0 {
            "NULL".to_owned()
        } else {
            format!("{}", rng.gen_usize(6) + 1)
        };
        let cat = ["x", "y", "z"][rng.gen_usize(3)];
        let score = if rng.gen_usize(4) == 0 {
            "NULL".to_owned()
        } else {
            let tenths = i32::try_from(rng.gen_usize(50)).expect("bounded");
            format!("{:.1}", f64::from(tenths) * 0.5)
        };
        writeln!(
            seed_dml,
            "INSERT INTO t_b VALUES ({i}, {ak_expr}, '{cat}', {score});"
        )
        .expect("write");
    }
    for i in 1..=15_i32 {
        let bid = i32::try_from(rng.gen_usize(20) + 1).expect("bounded");
        let flag = rng.gen_usize(2);
        writeln!(seed_dml, "INSERT INTO t_c VALUES ({i}, {bid}, {flag});").expect("write");
    }
    seed_dml.push_str("COMMIT;\nANALYZE;");
    h.exec(&seed_dml);

    for step in 0..60_usize {
        if step == 20 || step == 40 {
            h.exec("UPDATE t_b SET score = score + 5.0 WHERE id <= 6; DELETE FROM t_c WHERE flag = 0 AND id > 10; ANALYZE;");
        }
        let sql = build_random_relational_query(&mut rng);
        h.assert_query(&sql);
    }

    // Verify SQLite integrity_check passes cleanly on Rust's DB after all operations.
    h.db = None;
    let integrity = run_sqlite(&h.rust_path, &[], "PRAGMA integrity_check;").expect("integrity");
    assert_eq!(integrity.trim(), "ok");
}

fn build_random_relational_query(rng: &mut Rng) -> String {
    let join_b = if rng.gen_usize(2) == 0 {
        "INNER JOIN"
    } else {
        "LEFT JOIN"
    };
    let use_c = rng.gen_usize(2) == 0;
    let join_c = if use_c {
        let jt = if rng.gen_usize(2) == 0 {
            "INNER JOIN"
        } else {
            "LEFT JOIN"
        };
        format!(" {jt} t_c c ON c.b_id = b.id")
    } else {
        String::new()
    };

    let where_clause = match rng.gen_usize(4) {
        0 => "",
        1 => " WHERE a.amt >= 5.0",
        2 => " WHERE b.score IS NOT NULL OR a.k IS NULL",
        _ => " WHERE a.grp != 'gamma'",
    };

    if rng.gen_usize(2) == 0 {
        let (grp_sel, grp_by, ord_by) = match rng.gen_usize(3) {
            0 => ("a.grp", "GROUP BY a.grp", "ORDER BY a.grp ASC"),
            1 => (
                "a.grp, b.cat",
                "GROUP BY a.grp, b.cat",
                "ORDER BY a.grp ASC, b.cat ASC",
            ),
            _ => ("a.k", "GROUP BY a.k", "ORDER BY a.k ASC"),
        };
        let having = match rng.gen_usize(3) {
            0 => "",
            1 => " HAVING COUNT(*) > 1",
            _ => " HAVING COUNT(b.id) >= 1",
        };
        format!(
            "SELECT {grp_sel}, COUNT(*) AS c_all, COUNT(b.score) AS c_sc, COUNT(DISTINCT b.cat) AS c_dist, SUM(b.score) AS s_sc, AVG(b.score) AS a_sc, MIN(b.score) AS mn, MAX(b.score) AS mx FROM t_a a {join_b} t_b b ON b.a_k = a.k{join_c}{where_clause} {grp_by}{having} {ord_by};"
        )
    } else {
        let distinct = if rng.gen_usize(2) == 0 {
            "DISTINCT "
        } else {
            ""
        };
        let proj = if distinct.is_empty() {
            "a.id, a.grp, b.id, b.score"
        } else {
            "a.grp, b.cat"
        };
        let order = if distinct.is_empty() {
            "ORDER BY a.id ASC, b.id ASC"
        } else {
            "ORDER BY a.grp ASC, b.cat ASC"
        };
        let limit = match rng.gen_usize(3) {
            0 => String::new(),
            1 => " LIMIT 12".to_owned(),
            _ => " LIMIT 10 OFFSET 2".to_owned(),
        };
        format!(
            "SELECT {distinct}{proj} FROM t_a a {join_b} t_b b ON b.a_k = a.k{join_c}{where_clause} {order}{limit};"
        )
    }
}
