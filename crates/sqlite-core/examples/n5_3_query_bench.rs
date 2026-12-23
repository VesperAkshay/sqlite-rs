//! Milestone N5.3 Query Engine Microbenchmarks (`warmup = 3`, `measured = 11`).
//!
//! Workloads:
//! 1. Compound-index prefix + range lookup (`WHERE a = ? AND b BETWEEN ? AND ?`)
//! 2. Covering-index scan vs. table lookup
//! 3. `ORDER BY` index-order elimination (forward `ASC` & reverse `DESC`)
//! 4. `ORDER BY ... LIMIT 10` Top-N over 2,000 rows
//! 5. Unindexed 2,000x2,000 equi-join (`HashJoin`)
//! 6. `LEFT JOIN` (indexed & hash, including unmatched rows)
//!
//! Run uninstrumented:
//! ```sh
//! cargo run --locked --offline --release -p sqlite-rs-core --example n5_3_query_bench
//! ```

#![forbid(unsafe_code)]
#![allow(clippy::cast_precision_loss)]

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, ExecutionResult, PageSize, Value};

type BenchDb = Database<DatabaseFile, FileJournalStore>;

const WARMUP_RUNS: usize = 3;
const MEASURED_RUNS: usize = 11;
const ROWS: i64 = 2_000;

struct Stats {
    median: f64,
    min: f64,
    max: f64,
    iqr: f64,
}

fn summarize(mut samples: Vec<f64>) -> Stats {
    samples.sort_by(f64::total_cmp);
    let q1 = samples[2];
    let median = samples[5];
    let q3 = samples[8];
    Stats {
        median,
        min: samples[0],
        max: samples[10],
        iqr: q3 - q1,
    }
}

fn temp_db_path(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "sqlite_rs_n53_bench_{label}_{}.db",
        std::process::id()
    ))
}

fn cleanup(path: &Path) {
    for suffix in ["", "-journal", "-wal", "-shm", "-wal-lck"] {
        let mut os = path.as_os_str().to_os_string();
        os.push(suffix);
        let _ = fs::remove_file(PathBuf::from(os));
    }
}

fn val_i64(v: &Value) -> i64 {
    match v {
        Value::Integer(i) => *i,
        #[allow(clippy::cast_possible_truncation)]
        Value::Real(f) => *f as i64,
        _ => 0,
    }
}

fn val_f64(v: &Value) -> f64 {
    match v {
        Value::Integer(i) => *i as f64,
        Value::Real(f) => *f,
        _ => 0.0,
    }
}

fn setup_bench_db(path: &Path) -> BenchDb {
    cleanup(path);
    let mut db = Database::<DatabaseFile, FileJournalStore>::create(
        path,
        PageSize::new(4096).expect("4096"),
    )
    .expect("create bench db");

    let ddl = "BEGIN;\n\
         CREATE TABLE t_comp(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, val REAL, pad TEXT);\n\
         CREATE INDEX idx_comp_ab ON t_comp(a, b);\n\
         CREATE TABLE join_l(id INTEGER PRIMARY KEY, k INTEGER, val REAL);\n\
         CREATE TABLE join_r(id INTEGER PRIMARY KEY, k INTEGER, val REAL);\n\
         CREATE TABLE join_r_idx(id INTEGER PRIMARY KEY, k INTEGER, val REAL);\n\
         CREATE INDEX idx_jr_k ON join_r_idx(k);\n\
         COMMIT;\n";
    db.execute(ddl).expect("create bench schema");

    let mut sql_comp = String::from("BEGIN;\n");
    let mut sql_left = String::from("BEGIN;\n");
    let mut sql_right = String::from("BEGIN;\n");
    let mut sql_right_idx = String::from("BEGIN;\n");
    for i in 1..=ROWS {
        let a = (i * 17) % 20;
        let b = (i * 31) % 200;
        let val = ((i * 73) % 1000) as f64 + 0.5;
        let _ = writeln!(
            sql_comp,
            "INSERT INTO t_comp VALUES ({i}, {a}, {b}, {val:.1}, 'row_{i}');"
        );
        let lk = (i * 13) % 2500;
        let rk = (i * 19) % 2000;
        let _ = writeln!(sql_left, "INSERT INTO join_l VALUES ({i}, {lk}, {val:.1});");
        let _ = writeln!(
            sql_right,
            "INSERT INTO join_r VALUES ({i}, {rk}, {val:.1});"
        );
        let _ = writeln!(
            sql_right_idx,
            "INSERT INTO join_r_idx VALUES ({i}, {rk}, {val:.1});"
        );
    }
    sql_comp.push_str("COMMIT;\n");
    sql_left.push_str("COMMIT;\n");
    sql_right.push_str("COMMIT;\n");
    sql_right_idx.push_str("COMMIT;\n");
    db.execute(&sql_comp).expect("populate t_comp");
    db.execute(&sql_left).expect("populate join_l");
    db.execute(&sql_right).expect("populate join_r");
    db.execute(&sql_right_idx).expect("populate join_r_idx");
    db.execute("ANALYZE;").expect("analyze bench db");
    db
}

fn bench_query<F>(db: &mut BenchDb, name: &str, sql: &str, mut checksum_fn: F)
where
    F: FnMut(&[Vec<Value>]) -> String,
{
    let mut stmt = db.prepare(sql).expect("prepare bench query");
    let mut samples = Vec::with_capacity(MEASURED_RUNS);
    let mut last_chk = String::new();

    for iter in 0..(WARMUP_RUNS + MEASURED_RUNS) {
        let t0 = Instant::now();
        let qr = db.query_prepared(&mut stmt).expect("execute bench query");
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        last_chk = checksum_fn(&qr.rows);
        if iter >= WARMUP_RUNS {
            samples.push(elapsed_ms);
        }
    }

    let s = summarize(samples);
    println!(
        "{name:<34} {:>8.3} {:>8.3} {:>8.3} {:>8.3}  {last_chk}",
        s.median, s.min, s.max, s.iqr
    );
}

#[allow(clippy::too_many_lines)]
fn main() {
    let db_path = temp_db_path("suite");
    let mut db = setup_bench_db(&db_path);

    println!(
        "N5.3 Query Engine Microbenchmarks (page_size=4096, rows=2000, warmup=3, measured=11)"
    );
    println!(
        "{:<34} {:>8} {:>8} {:>8} {:>8}  Verification",
        "Workload", "Med ms", "Min ms", "Max ms", "IQR ms"
    );
    println!("{}", "-".repeat(96));

    bench_query(
        &mut db,
        "1_compound_prefix_range_tbl",
        "SELECT id, a, b, pad FROM t_comp WHERE a = 7 AND b BETWEEN 40 AND 120;",
        |rows| {
            let sum: i64 = rows.iter().map(|r| val_i64(&r[0]) + val_i64(&r[2])).sum();
            format!("rows={} sum={sum}", rows.len())
        },
    );

    bench_query(
        &mut db,
        "2_covering_index_scan",
        "SELECT id, a, b FROM t_comp WHERE a = 7 AND b BETWEEN 40 AND 120;",
        |rows| {
            let sum: i64 = rows.iter().map(|r| val_i64(&r[0]) + val_i64(&r[2])).sum();
            format!("rows={} sum={sum}", rows.len())
        },
    );

    bench_query(
        &mut db,
        "3a_order_by_index_asc",
        "SELECT id, a, b FROM t_comp WHERE a = 7 ORDER BY b ASC;",
        |rows| {
            let sum: i64 = rows.iter().map(|r| val_i64(&r[2])).sum();
            format!("rows={} sum_b={sum}", rows.len())
        },
    );

    bench_query(
        &mut db,
        "3b_order_by_index_desc",
        "SELECT id, a, b FROM t_comp WHERE a = 7 ORDER BY b DESC;",
        |rows| {
            let sum: i64 = rows.iter().map(|r| val_i64(&r[2])).sum();
            format!("rows={} sum_b={sum}", rows.len())
        },
    );

    bench_query(
        &mut db,
        "4_topn_order_by_limit_10",
        "SELECT id, val FROM t_comp ORDER BY val DESC LIMIT 10;",
        |rows| {
            let sum: f64 = rows.iter().map(|r| val_f64(&r[1])).sum();
            format!("rows={} sum_val={sum:.1}", rows.len())
        },
    );

    bench_query(
        &mut db,
        "5_hash_join_2000x2000_inner",
        "SELECT COUNT(*), SUM(l.val + r.val) FROM join_l l INNER JOIN join_r r ON l.k = r.k;",
        |rows| {
            format!(
                "cnt={} sum={:.1}",
                val_i64(&rows[0][0]),
                val_f64(&rows[0][1])
            )
        },
    );

    bench_query(
        &mut db,
        "6a_left_join_indexed_2000",
        "SELECT COUNT(*), SUM(r.val) FROM join_l l LEFT JOIN join_r_idx r ON l.k = r.k;",
        |rows| {
            format!(
                "cnt={} sum={:.1}",
                val_i64(&rows[0][0]),
                val_f64(&rows[0][1])
            )
        },
    );

    bench_query(
        &mut db,
        "6b_left_join_hash_2000",
        "SELECT COUNT(*), SUM(r.val) FROM join_l l LEFT JOIN join_r r ON l.k = r.k;",
        |rows| {
            format!(
                "cnt={} sum={:.1}",
                val_i64(&rows[0][0]),
                val_f64(&rows[0][1])
            )
        },
    );

    let res = db
        .execute("PRAGMA integrity_check;")
        .expect("integrity_check");
    let ok = matches!(
        res.last(),
        Some(ExecutionResult::Query(q))
            if q.rows.first().and_then(|r| r.first()) == Some(&Value::Text("ok".to_owned()))
    );
    assert!(ok, "PRAGMA integrity_check failed: {res:?}");
    println!("integrity=ok");

    drop(db);
    cleanup(&db_path);
}
