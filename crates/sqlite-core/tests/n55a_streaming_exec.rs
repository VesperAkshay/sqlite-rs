//! N5.5-A streaming `RowStream` execution, `HashJoinStream`, chunked leaf-scan resume, and
//! `LIMIT` / `EXISTS` / scalar-subquery early-termination differential tests against SQLite 3.55.0.

#![forbid(unsafe_code)]

mod common;

use std::fmt::Write as _;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, ExecutionResult, PageSize, Value};

fn temp_pair(label: &str) -> (PathBuf, PathBuf) {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let pid = std::process::id();
    let base = std::env::temp_dir();
    (
        base.join(format!("sqlite_rs_n55a_rust_{label}_{pid}_{nanos}.db")),
        base.join(format!("sqlite_rs_n55a_ref_{label}_{pid}_{nanos}.db")),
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
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let mut path_val = ucrt64_bin.as_os_str().to_os_string();
        if let Some(existing) = std::env::var_os("PATH") {
            path_val.push(";");
            path_val.push(existing);
        }
        cmd.env("PATH", path_val);
    }
    let mut child = cmd.spawn().expect("sqlite3 binary should execute");
    {
        let stdin = child.stdin.as_mut().expect("stdin piped");
        stdin.write_all(sql.as_bytes()).expect("write sql to stdin");
    }
    let output = child.wait_with_output().expect("sqlite3 should finish");
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
    }
    Ok(String::from_utf8_lossy(&output.stdout).replace("\r\n", "\n"))
}

fn format_val(v: &Value) -> String {
    match v {
        Value::Null => "<NULL>".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => {
            if f.fract() == 0.0 && f.abs() < 1e15 {
                format!("{f:.1}")
            } else {
                format!("{f}")
            }
        }
        Value::Text(s) => s.clone(),
        Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
    }
}

fn format_rows(rows: &[Vec<Value>]) -> String {
    let mut out = String::new();
    for r in rows {
        let line: Vec<String> = r.iter().map(format_val).collect();
        out.push_str(&line.join("|"));
        out.push('\n');
    }
    out
}

fn seed_2000x2000(db: &mut Database<DatabaseFile, FileJournalStore>, indexed: bool) {
    db.execute("CREATE TABLE a(id INTEGER PRIMARY KEY, k INTEGER, pad TEXT);")
        .unwrap();
    db.execute("CREATE TABLE b(id INTEGER PRIMARY KEY, k INTEGER, pad TEXT);")
        .unwrap();
    if indexed {
        db.execute("CREATE INDEX idx_b_k ON b(k);").unwrap();
    }
    db.with_transaction(|tx| {
        for i in 1..=2000_i64 {
            tx.execute(&format!("INSERT INTO a VALUES({i}, {i}, 'a{i}');"))?;
            tx.execute(&format!("INSERT INTO b VALUES({i}, {i}, 'b{i}');"))?;
        }
        Ok(())
    })
    .unwrap();
}

#[test]
fn limit_over_2000x2000_joins_terminates_early() {
    let (rust_hash_db, _) = temp_pair("hash_limit");
    cleanup(&rust_hash_db);
    {
        let mut db = Database::open_or_create(&rust_hash_db, PageSize::new(4096).unwrap()).unwrap();
        seed_2000x2000(&mut db, false);

        let eqp = db
            .query("EXPLAIN QUERY PLAN SELECT a.id, b.id FROM a JOIN b ON a.k = b.k LIMIT 10;")
            .unwrap();
        let eqp_text = format_rows(&eqp.rows);
        assert!(
            eqp_text.contains("HASH JOIN"),
            "expected HASH JOIN in EQP, got:\n{eqp_text}"
        );

        let (res, stats) = db
            .query_with_stats("SELECT a.id, b.id FROM a JOIN b ON a.k = b.k LIMIT 10;")
            .unwrap();
        assert_eq!(res.rows.len(), 10);
        for row in &res.rows {
            assert_eq!(row[0], row[1]);
        }
        // Build side examines 2,000 rows; probe side must stop after 10 rows (< 2,500 total).
        assert!(
            stats.rows_examined < 2_500,
            "expected HashJoin+LIMIT to stop probing early, rows_examined={}",
            stats.rows_examined
        );
    }
    cleanup(&rust_hash_db);

    let (rust_idx_db, _) = temp_pair("idx_nlj_limit");
    cleanup(&rust_idx_db);
    {
        let mut db = Database::open_or_create(&rust_idx_db, PageSize::new(4096).unwrap()).unwrap();
        seed_2000x2000(&mut db, true);

        let (res, stats) = db
            .query_with_stats("SELECT a.id, b.id FROM a JOIN b ON a.k = b.k LIMIT 10 OFFSET 5;")
            .unwrap();
        assert_eq!(res.rows.len(), 10);
        for (idx, row) in res.rows.iter().enumerate() {
            let expected = i64::try_from(idx + 6).unwrap();
            assert_eq!(row[0], Value::Integer(expected));
            assert_eq!(row[1], Value::Integer(expected));
        }
        assert!(
            stats.rows_examined < 2_500,
            "expected IndexNestedLoopJoin+LIMIT to stop early, rows_examined={}",
            stats.rows_examined
        );
    }
    cleanup(&rust_idx_db);
}

#[test]
fn exists_and_scalar_subquery_short_circuit_at_one_row() {
    let (rust_db, ref_db) = temp_pair("exists_scalar");
    cleanup(&rust_db);
    cleanup(&ref_db);
    {
        let mut db = Database::open_or_create(&rust_db, PageSize::new(4096).unwrap()).unwrap();
        let mut init_sql =
            String::from("CREATE TABLE big_table(id INTEGER PRIMARY KEY, val INTEGER);\nBEGIN;\n");
        for i in 1..=2000_i64 {
            let _ = writeln!(init_sql, "INSERT INTO big_table VALUES({i}, {});", i * 10);
        }
        init_sql.push_str("COMMIT;\n");
        db.execute(&init_sql).unwrap();
        run_sqlite3_script(&ref_db, &init_sql).unwrap();

        let q_exists = "SELECT EXISTS(SELECT 1 FROM big_table WHERE val > 0);";
        let (res_e, stats_e) = db.query_with_stats(q_exists).unwrap();
        let sqlite_e = run_sqlite3_script(&ref_db, q_exists).unwrap();
        assert_eq!(format_rows(&res_e.rows), sqlite_e);
        assert_eq!(
            stats_e.rows_examined, 1,
            "EXISTS should inspect only 1 qualifying row"
        );

        let q_scalar = "SELECT (SELECT val FROM big_table WHERE val > 0);";
        let (res_s, stats_s) = db.query_with_stats(q_scalar).unwrap();
        let sqlite_s = run_sqlite3_script(&ref_db, q_scalar).unwrap();
        assert_eq!(format_rows(&res_s.rows), sqlite_s);
        assert_eq!(
            stats_s.rows_examined, 1,
            "scalar subquery should inspect only 1 qualifying row"
        );
    }
    cleanup(&rust_db);
    cleanup(&ref_db);
}

#[test]
fn chunk_boundary_duplicate_index_keys_and_reverse_rowid_scan() {
    let (rust_db, ref_db) = temp_pair("chunk_resume");
    cleanup(&rust_db);
    cleanup(&ref_db);
    {
        let mut db = Database::open_or_create(&rust_db, PageSize::new(4096).unwrap()).unwrap();
        let mut init_sql = String::from(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, cat TEXT, v INTEGER);\n\
             CREATE INDEX idx_items_cat ON items(cat);\n\
             CREATE TABLE tiny(k INTEGER PRIMARY KEY);\n\
             INSERT INTO tiny VALUES(1);\n\
             BEGIN;\n",
        );
        for i in 1..=320_i64 {
            let cat = if i <= 40 {
                "AAA"
            } else if i <= 260 {
                "DUP"
            } else {
                "ZZZ"
            };
            let _ = writeln!(
                init_sql,
                "INSERT INTO items VALUES({i}, '{cat}', {});",
                i * 3
            );
        }
        init_sql.push_str("COMMIT;\n");
        db.execute(&init_sql).unwrap();
        run_sqlite3_script(&ref_db, &init_sql).unwrap();

        let queries = [
            // IndexRangeScan (ASC) across >3 chunks of 64 rows with heavy duplicate keys ('DUP')
            "SELECT items.id, items.cat FROM items JOIN tiny ON tiny.k = 1 WHERE items.cat >= 'AAA' AND items.cat <= 'ZZZ' LIMIT 280;",
            // IndexRangeScan (DESC) across >3 chunks of 64 rows with heavy duplicate keys
            "SELECT items.id, items.cat FROM items JOIN tiny ON tiny.k = 1 WHERE items.cat >= 'AAA' AND items.cat <= 'ZZZ' ORDER BY items.cat DESC LIMIT 280;",
            // RowidScan (ASC) across >3 chunks
            "SELECT items.id, items.v FROM items JOIN tiny ON tiny.k = 1 WHERE items.id > 10 AND items.id <= 310 LIMIT 250;",
            // RowidScan (DESC) across >3 chunks
            "SELECT items.id, items.v FROM items JOIN tiny ON tiny.k = 1 WHERE items.id > 10 AND items.id <= 310 ORDER BY items.id DESC LIMIT 250;",
        ];

        for q in queries {
            let res = db.query(q).unwrap();
            let ref_out = run_sqlite3_script(&ref_db, q).unwrap();
            assert_eq!(
                format_rows(&res.rows),
                ref_out,
                "chunked resume mismatch on query: {q}"
            );
        }
    }
    cleanup(&rust_db);
    cleanup(&ref_db);
}

#[test]
fn hash_join_differential_matrix_and_build_swap() {
    let (rust_db, ref_db) = temp_pair("hash_matrix");
    cleanup(&rust_db);
    cleanup(&ref_db);
    {
        let mut db = Database::open_or_create(&rust_db, PageSize::new(4096).unwrap()).unwrap();
        let mut init_sql = String::from(
            "CREATE TABLE small_l(id INTEGER PRIMARY KEY, k_int INTEGER, k_txt TEXT COLLATE NOCASE, k_rtrim TEXT COLLATE RTRIM, tag TEXT);\n\
             CREATE TABLE big_r(id INTEGER PRIMARY KEY, k_num REAL, k_txt TEXT, k_rtrim TEXT, flag INTEGER);\n\
             BEGIN;\n",
        );
        // 12 rows in small_l (with duplicates, NULLs, case/rtrim variants, i64::MAX)
        let small_rows = [
            "(1, 1, 'Alpha', 'pad   ', 's1')",
            "(2, 1, 'ALPHA', 'pad', 's2')",
            "(3, NULL, 'beta', 'x ', 's3')",
            "(4, 9223372036854775807, 'Gamma', 'y', 's_max')",
            "(5, 42, 'delta', 'z  ', 's5')",
            "(6, 42, NULL, 'w', 's6')",
            "(7, 0, 'zero', 'q', 's_zero')",
            "(8, 7, 'seven', 'r', 's8')",
            "(9, 8, 'eight', 't', 's9')",
            "(10, 9, 'nine', 'u', 's10')",
            "(11, 10, 'ten', 'v', 's11')",
            "(12, 11, 'eleven', 'm', 's12')",
        ];
        for r in small_rows {
            let _ = writeln!(init_sql, "INSERT INTO small_l VALUES{r};");
        }

        // 120 rows in big_r so ANALYZE makes small_l strictly smaller -> build_on_left = true
        let big_special = [
            "(1, 1.0, 'alpha', 'pad', 1)",
            "(2, 1.0, 'AlPhA', 'pad ', 0)",
            "(3, NULL, 'BETA', 'x', 1)",
            // 2^63 (9223372036854775808.0) must NOT equal i64::MAX (9223372036854775807)
            "(4, 9223372036854775808.0, 'gamma', 'y', 1)",
            "(5, 42.0, 'DELTA', 'z', 1)",
            "(6, -0.0, 'ZERO', 'q  ', 1)",
        ];
        for r in big_special {
            let _ = writeln!(init_sql, "INSERT INTO big_r VALUES{r};");
        }
        for i in 7..=120_i64 {
            let _ = writeln!(
                init_sql,
                "INSERT INTO big_r VALUES({i}, {}.0, 'other{i}', 'o{i}', {});",
                i + 100,
                i % 2
            );
        }
        init_sql.push_str("COMMIT;\nANALYZE;\n");

        let res = db.execute(&init_sql).unwrap();
        assert!(!matches!(res.first(), Some(ExecutionResult::Query(_))));
        run_sqlite3_script(&ref_db, &init_sql).unwrap();

        let queries = [
            // INNER JOIN with build_on_left swap, 1 == 1.0, -0.0 == 0, i64::MAX != 2^63
            "SELECT small_l.id, big_r.id, small_l.tag FROM small_l JOIN big_r ON small_l.k_int = big_r.k_num ORDER BY small_l.id, big_r.id;",
            // COLLATE NOCASE hash join
            "SELECT small_l.id, big_r.id FROM small_l JOIN big_r ON small_l.k_txt = big_r.k_txt ORDER BY small_l.id, big_r.id;",
            // COLLATE RTRIM hash join
            "SELECT small_l.id, big_r.id FROM small_l JOIN big_r ON small_l.k_rtrim = big_r.k_rtrim ORDER BY small_l.id, big_r.id;",
            // LEFT JOIN with residual ON predicate
            "SELECT small_l.id, big_r.id FROM small_l LEFT JOIN big_r ON small_l.k_int = big_r.k_num AND big_r.flag = 1 ORDER BY small_l.id, big_r.id;",
            // HashJoin with LIMIT + OFFSET (build_on_left unconstrained)
            "SELECT count(*) FROM (SELECT small_l.id AS sid, big_r.id AS bid FROM small_l JOIN big_r ON small_l.k_int = big_r.k_num LIMIT 4 OFFSET 1);",
        ];

        for q in queries {
            let res = db.query(q).unwrap();
            let ref_out = run_sqlite3_script(&ref_db, q).unwrap();
            assert_eq!(
                format_rows(&res.rows),
                ref_out,
                "hash join differential mismatch on query: {q}"
            );
        }
    }
    cleanup(&rust_db);
    cleanup(&ref_db);
}
