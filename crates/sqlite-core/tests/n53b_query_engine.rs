//! N5.3-B semantic parity and EXPLAIN QUERY PLAN tests:
//! - `HashJoin`: SQLite comparison affinity, `< 2^63` IEEE-754 canonicalization,
//!   `COLLATE NOCASE`/`RTRIM` keys, `NULL = NULL` exclusion, `LEFT HASH JOIN`
//!   residual `ON` predicates, 3-way mixed joins, and `EXPLAIN QUERY PLAN`
//! - Outer-table `ORDER BY` elimination over joins & streaming join aggregates
//! - Filtered `table_scan_count` edge cases (empty, all-NULL, mixed INT/REAL,
//!   `ALTER TABLE ADD COLUMN ... DEFAULT`, overflow rows)

#![forbid(unsafe_code)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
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
        base.join(format!("sqlite_rs_n53b_rust_{label}_{pid}_{nanos}.db")),
        base.join(format!("sqlite_rs_n53b_ref_{label}_{pid}_{nanos}.db")),
    )
}

fn cleanup(path: &Path) {
    for suffix in ["", "-journal", "-wal", "-shm", "-wal-lck"] {
        let mut os = path.as_os_str().to_os_string();
        os.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(os));
    }
}

fn run_sqlite3_list(db_path: &Path, sql: &str) -> String {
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
    let out = cmd.output().expect("sqlite3 should execute");
    assert!(
        out.status.success(),
        "sqlite3 failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).replace("\r\n", "\n")
}

fn format_value(v: &Value) -> String {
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

fn run_rust_query(db: &mut Database<DatabaseFile, FileJournalStore>, sql: &str) -> String {
    let res = db
        .execute(sql)
        .expect("rust sql should succeed")
        .into_iter()
        .last()
        .expect("at least one result");
    let ExecutionResult::Query(qr) = res else {
        panic!("expected query result for: {sql}");
    };
    let mut lines = Vec::with_capacity(qr.rows.len());
    for row in qr.rows {
        let cols: Vec<String> = row.iter().map(format_value).collect();
        lines.push(cols.join("|"));
    }
    lines.join("\n")
}

fn eqp_lines(db: &mut Database<DatabaseFile, FileJournalStore>, sql: &str) -> Vec<String> {
    let eqp_sql = format!("EXPLAIN QUERY PLAN {sql}");
    let Some(ExecutionResult::Query(qr)) = db.execute(&eqp_sql).expect("eqp").into_iter().last()
    else {
        panic!("expected EQP query result");
    };
    qr.rows
        .into_iter()
        .map(|r| format_value(r.last().expect("detail col")))
        .collect()
}

fn assert_parity(db: &mut Database<DatabaseFile, FileJournalStore>, ref_db: &Path, sql: &str) {
    let rust_out = run_rust_query(db, sql);
    let ref_out = run_sqlite3_list(ref_db, sql)
        .trim_end_matches('\n')
        .to_owned();
    assert_eq!(rust_out, ref_out, "mismatch for SQL: {sql}");
}

#[test]
fn n53b_hash_join_numeric_precision_and_affinity_parity() {
    let (rust_db, ref_db) = temp_pair("hash_num");
    cleanup(&rust_db);
    cleanup(&ref_db);

    let setup = r"
        CREATE TABLE l_tbl(id INTEGER PRIMARY KEY, k_int INTEGER, k_txt TEXT, k_real REAL);
        CREATE TABLE r_tbl(id INTEGER PRIMARY KEY, k_real REAL, k_int INTEGER, tag TEXT);
        INSERT INTO l_tbl VALUES (1, 1, '1', 1.0);
        INSERT INTO l_tbl VALUES (2, 9007199254740992, '9007199254740992', 9007199254740992.0);
        INSERT INTO l_tbl VALUES (3, 9007199254740993, '9007199254740993', 9007199254740992.0);
        INSERT INTO l_tbl VALUES (4, 9223372036854775807, 'max', 9223372036854775808.0);
        INSERT INTO l_tbl VALUES (5, NULL, NULL, NULL);
        INSERT INTO l_tbl VALUES (6, 2, '002', -0.0);

        INSERT INTO r_tbl VALUES (10, 1.0, 1, 'one');
        INSERT INTO r_tbl VALUES (20, 9007199254740992.0, 9007199254740992, 'pow53');
        INSERT INTO r_tbl VALUES (30, 9223372036854775808.0, 0, 'pow63');
        INSERT INTO r_tbl VALUES (40, NULL, NULL, 'null_row');
        INSERT INTO r_tbl VALUES (50, 0.0, 2, 'two');
    ";

    let mut db = Database::<DatabaseFile, FileJournalStore>::create(
        &rust_db,
        PageSize::new(4096).expect("4096"),
    )
    .expect("open rust db");
    db.execute(setup).expect("rust setup");
    run_sqlite3_list(&ref_db, setup);

    // Verify HashJoin is chosen for unindexed equi-joins.
    let inner_sql = "SELECT l.id, r.id, r.tag FROM l_tbl l INNER JOIN r_tbl r ON l.k_int = r.k_real ORDER BY l.id, r.id;";
    let inner_eqp = eqp_lines(&mut db, inner_sql);
    assert!(
        inner_eqp.iter().any(|l| l.contains("INNER HASH JOIN")),
        "expected INNER HASH JOIN in EQP: {inner_eqp:?}"
    );
    assert_parity(&mut db, &ref_db, inner_sql);

    // 2^53 vs 2^53 + 1 and i64::MAX vs 2^63 (9223372036854775808.0)
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT l.id, r.id FROM l_tbl l LEFT JOIN r_tbl r ON l.k_int = r.k_real ORDER BY l.id, r.id;",
    );
    let left_eqp = eqp_lines(
        &mut db,
        "SELECT l.id, r.id FROM l_tbl l LEFT JOIN r_tbl r ON l.k_int = r.k_real;",
    );
    assert!(
        left_eqp.iter().any(|l| l.contains("LEFT HASH JOIN")),
        "expected LEFT HASH JOIN in EQP: {left_eqp:?}"
    );

    // INTEGER/NUMERIC vs TEXT comparison affinity ('1' == 1, '002' == 2)
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT l.id, r.id FROM l_tbl l INNER JOIN r_tbl r ON l.k_txt = r.k_int ORDER BY l.id, r.id;",
    );
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT l.id, r.id FROM l_tbl l LEFT JOIN r_tbl r ON l.k_txt = r.k_int ORDER BY l.id, r.id;",
    );

    // -0.0 == 0.0
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT l.id, r.id FROM l_tbl l INNER JOIN r_tbl r ON l.k_real = r.k_real ORDER BY l.id, r.id;",
    );

    drop(db);
    cleanup(&rust_db);
    cleanup(&ref_db);
}

#[test]
fn n53b_hash_join_collations_residual_on_and_multiway() {
    let (rust_db, ref_db) = temp_pair("hash_col");
    cleanup(&rust_db);
    cleanup(&ref_db);

    let setup = r"
        CREATE TABLE a(id INTEGER PRIMARY KEY, k_nc TEXT COLLATE NOCASE, k_rt TEXT COLLATE RTRIM, x INTEGER);
        CREATE TABLE b(id INTEGER PRIMARY KEY, k_txt TEXT, y INTEGER);
        CREATE TABLE c(id INTEGER PRIMARY KEY, b_id INTEGER, note TEXT);
        CREATE INDEX idx_c_bid ON c(b_id);

        INSERT INTO a VALUES (1, 'Alpha', 'pad  ', 10);
        INSERT INTO a VALUES (2, 'BETA', 'pad', 50);
        INSERT INTO a VALUES (3, 'Gamma', 'other', 5);
        INSERT INTO a VALUES (4, NULL, NULL, 1);

        INSERT INTO b VALUES (10, 'alpha', 20);
        INSERT INTO b VALUES (11, 'beta', 30);
        INSERT INTO b VALUES (12, 'pad', 15);
        INSERT INTO b VALUES (13, NULL, 99);

        INSERT INTO c VALUES (100, 10, 'c10');
        INSERT INTO c VALUES (101, 12, 'c12');
    ";

    let mut db = Database::<DatabaseFile, FileJournalStore>::create(
        &rust_db,
        PageSize::new(4096).expect("4096"),
    )
    .expect("open rust db");
    db.execute(setup).expect("rust setup");
    run_sqlite3_list(&ref_db, setup);

    // COLLATE NOCASE join key
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT a.id, b.id FROM a INNER JOIN b ON a.k_nc = b.k_txt ORDER BY a.id, b.id;",
    );

    // COLLATE RTRIM join key
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT a.id, b.id FROM a INNER JOIN b ON a.k_rt = b.k_txt ORDER BY a.id, b.id;",
    );

    // LEFT HASH JOIN where bucket matches ('BETA' == 'beta') but residual ON (a.x < b.y -> 50 < 30 false)
    // MUST still emit (2, NULL).
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT a.id, b.id, b.y FROM a LEFT JOIN b ON a.k_nc = b.k_txt AND a.x < b.y ORDER BY a.id, b.id;",
    );

    // 3-table multi-way join mixing HashJoin (a <-> b) and IndexNestedLoopJoin (b <-> c)
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT a.id, b.id, c.note FROM a INNER JOIN b ON a.k_nc = b.k_txt LEFT JOIN c ON c.b_id = b.id ORDER BY a.id, b.id, c.id;",
    );

    drop(db);
    cleanup(&rust_db);
    cleanup(&ref_db);
}

#[test]
fn n53b_join_order_by_elimination_and_streaming_agg() {
    let (rust_db, ref_db) = temp_pair("join_ord");
    cleanup(&rust_db);
    cleanup(&ref_db);

    let setup = r"
        CREATE TABLE cats(id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE, rank INTEGER);
        CREATE INDEX idx_cats_rank ON cats(rank);
        CREATE TABLE items(id INTEGER PRIMARY KEY, cat_id INTEGER, val REAL);
        CREATE INDEX idx_items_cat ON items(cat_id, val);

        INSERT INTO cats VALUES (1, 'c1', 30);
        INSERT INTO cats VALUES (2, 'C2', 10);
        INSERT INTO cats VALUES (3, 'c3', 20);

        INSERT INTO items VALUES (10, 1, 5.0), (11, 1, 15.0), (12, 2, 25.0), (13, 2, 35.0);
    ";

    let mut db = Database::<DatabaseFile, FileJournalStore>::create(
        &rust_db,
        PageSize::new(4096).expect("4096"),
    )
    .expect("open rust db");
    db.execute(setup).expect("rust setup");
    run_sqlite3_list(&ref_db, setup);

    // Outer-table ORDER BY eliminated via idx_cats_rank (ASC & DESC)
    let asc_sql = "SELECT c.id, c.rank, i.id FROM cats c LEFT JOIN items i ON i.cat_id = c.id ORDER BY c.rank ASC;";
    let asc_eqp = eqp_lines(&mut db, asc_sql);
    assert!(
        !asc_eqp
            .iter()
            .any(|l| l.contains("USE TEMP B-TREE FOR ORDER BY")),
        "expected ORDER BY elimination on outer table: {asc_eqp:?}"
    );
    assert_parity(&mut db, &ref_db, asc_sql);

    let desc_sql = "SELECT c.id, c.rank, i.id FROM cats c LEFT JOIN items i ON i.cat_id = c.id ORDER BY c.rank DESC;";
    let desc_eqp = eqp_lines(&mut db, desc_sql);
    assert!(
        !desc_eqp
            .iter()
            .any(|l| l.contains("USE TEMP B-TREE FOR ORDER BY")),
        "expected DESC ORDER BY elimination on outer table: {desc_eqp:?}"
    );
    assert_parity(&mut db, &ref_db, desc_sql);

    // Streaming aggregate over IndexNestedLoopJoin (scalar COUNT & grouped SUM)
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT COUNT(*) FROM items i INNER JOIN cats c ON c.id = i.cat_id WHERE c.rank >= 20;",
    );
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT c.id, COUNT(*), SUM(i.val) FROM cats c LEFT JOIN items i ON i.cat_id = c.id GROUP BY c.id ORDER BY c.id;",
    );

    drop(db);
    cleanup(&rust_db);
    cleanup(&ref_db);
}

#[test]
fn n53b_table_scan_count_edge_cases() {
    let (rust_db, ref_db) = temp_pair("scan_agg");
    cleanup(&rust_db);
    cleanup(&ref_db);

    let mut db = Database::<DatabaseFile, FileJournalStore>::create(
        &rust_db,
        PageSize::new(4096).expect("4096"),
    )
    .expect("open rust db");
    let ddl = "CREATE TABLE t(id INTEGER PRIMARY KEY, val REAL, pad TEXT);";
    db.execute(ddl).expect("rust ddl");
    run_sqlite3_list(&ref_db, ddl);

    // 1. Empty table
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT COUNT(*), SUM(val) FROM t WHERE val >= 250.0;",
    );

    // 2. All-NULL val
    let ins_nulls = "INSERT INTO t VALUES (1, NULL, 'a'), (2, NULL, 'b');";
    db.execute(ins_nulls).expect("rust nulls");
    run_sqlite3_list(&ref_db, ins_nulls);
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT COUNT(*), SUM(val) FROM t WHERE val >= 250.0;",
    );

    // 3. Mixed INTEGER / REAL + overflow row (> 4096 bytes)
    let long_pad = "x".repeat(5000);
    let ins_mixed = format!(
        "INSERT INTO t VALUES (3, 250, 'int'), (4, 250.5, 'real'), (5, 100, 'low'), (6, 300, '{long_pad}');"
    );
    db.execute(&ins_mixed).expect("rust mixed");
    run_sqlite3_list(&ref_db, &ins_mixed);
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT COUNT(*), SUM(val) FROM t WHERE val >= 250.0;",
    );

    // 4. ALTER TABLE ADD COLUMN ... DEFAULT (short records before ALTER)
    let alter = "ALTER TABLE t ADD COLUMN score REAL DEFAULT 300.0;";
    db.execute(alter).expect("rust alter");
    run_sqlite3_list(&ref_db, alter);
    let ins_post_alter =
        "INSERT INTO t VALUES (7, 10.0, 'post', 100.0), (8, 20.0, 'post2', 400.0);";
    db.execute(ins_post_alter).expect("rust post alter");
    run_sqlite3_list(&ref_db, ins_post_alter);
    assert_parity(
        &mut db,
        &ref_db,
        "SELECT COUNT(*), SUM(score) FROM t WHERE score >= 250.0;",
    );

    drop(db);
    cleanup(&rust_db);
    cleanup(&ref_db);
}
