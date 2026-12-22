//! Reproducible benchmark suite comparing `sqlite-rs` against SQLite 3.55.0
//! with median/p95 latency, throughput, cache/page I/O, journal sync telemetry,
//! and regression comparison against stored `v0.1.0` baselines.
#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use sqlite_core::{Database, ExecutionStats, PageSize, TransactionIoStats};

const BASELINE_V0_1_0_MS: [f64; 6] = [608.137, 0.942, 18.002, 0.213, 0.150, 0.925];

struct SampleSummary {
    sample_count: usize,
    median_ms: f64,
    p95_ms: f64,
    ops_per_sec: f64,
    stats: ExecutionStats,
}

fn resolve_sqlite3() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("SQLITE3_BIN")
        && !explicit.trim().is_empty()
    {
        return Some(PathBuf::from(explicit));
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for candidate in [
        "upstream/sqlite-build/sqlite3.exe",
        "upstream/sqlite-build/sqlite3",
    ] {
        let path = root.join(candidate);
        if path.is_file() {
            return Some(path);
        }
    }
    None
}

fn run_sqlite_timers(sqlite: &Path, db_path: &Path, script: &str) -> Result<Vec<f64>, String> {
    let mut cmd = Command::new(sqlite);
    cmd.arg(db_path);
    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current = std::env::var_os("PATH").unwrap_or_default();
        let mut combined = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        combined.push(";");
        combined.push(current);
        cmd.env("PATH", combined);
    }

    let mut child = cmd
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| e.to_string())?;
    if let Some(mut stdin) = child.stdin.take() {
        use std::io::Write as _;
        stdin
            .write_all(script.as_bytes())
            .map_err(|e| e.to_string())?;
        stdin.write_all(b"\n").map_err(|e| e.to_string())?;
    }
    let out = child.wait_with_output().map_err(|e| e.to_string())?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    if !out.status.success() {
        return Err(format!("sqlite3 failed: {stderr}"));
    }

    let mut timings_ms = Vec::new();
    for line in stdout.lines().chain(stderr.lines()) {
        if let Some(rest) = line.strip_prefix("Run Time: real ")
            && let Some(secs_str) = rest.split_whitespace().next()
            && let Ok(secs) = secs_str.parse::<f64>()
        {
            timings_ms.push(secs * 1000.0);
        }
    }
    Ok(timings_ms)
}

fn percentile_sorted(sorted: &[f64], num: usize, den: usize) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) * num) / den;
    sorted[idx]
}

fn summarize(samples: &mut [f64], units_per_sample: f64, stats: ExecutionStats) -> SampleSummary {
    let sample_count = samples.len();
    samples.sort_by(f64::total_cmp);
    let median_ms = percentile_sorted(samples, 50, 100);
    let p95_ms = percentile_sorted(samples, 95, 100);
    let ops_per_sec = if median_ms > 0.0 {
        (units_per_sample * 1000.0) / median_ms
    } else {
        0.0
    };
    SampleSummary {
        sample_count,
        median_ms,
        p95_ms,
        ops_per_sec,
        stats,
    }
}

fn build_seed_scripts() -> (String, String, String) {
    let schema = "\
        CREATE TABLE categories (id INTEGER PRIMARY KEY, code TEXT, weight INTEGER);\
        CREATE TABLE items (id INTEGER PRIMARY KEY, cat_id INTEGER, k INTEGER, val REAL, label TEXT);\
        CREATE INDEX idx_cat_code ON categories(code);\
        CREATE INDEX idx_items_k ON items(k);\
        CREATE INDEX idx_items_cat ON items(cat_id);"
        .to_owned();

    let mut cat_dml = String::from("BEGIN;\n");
    for i in 1..=25_i64 {
        writeln!(
            cat_dml,
            "INSERT INTO categories VALUES ({i}, 'C{i:02}', {});",
            i * 10
        )
        .expect("write");
    }
    cat_dml.push_str("COMMIT;");

    let mut insert_dml = String::from("BEGIN;\n");
    for i in 1..=2000_i64 {
        let cat = (i % 25) + 1;
        let k = (i * 37) % 1000;
        let val = f64::from(i32::try_from(i % 500).expect("fit")) * 1.5;
        writeln!(
            insert_dml,
            "INSERT INTO items VALUES ({i}, {cat}, {k}, {val:.1}, 'item_{i}');"
        )
        .expect("write");
    }
    insert_dml.push_str("COMMIT;");

    (schema, cat_dml, insert_dml)
}

const INSERT_WARMUP_TRIALS: usize = 2;
const INSERT_MEASURED_TRIALS: usize = 10;

fn measure_batch_inserts(
    dir: &Path,
    schema: &str,
    cat_dml: &str,
    insert_dml: &str,
) -> (SampleSummary, TransactionIoStats) {
    for warmup in 0..INSERT_WARMUP_TRIALS {
        let p = dir.join(format!("insert_warmup_{warmup}.db"));
        let _ = fs::remove_file(&p);
        let mut db = Database::create(&p, PageSize::new(4096).expect("4096")).expect("create");
        db.execute(schema).expect("schema");
        db.execute(cat_dml).expect("cats");
        db.execute(insert_dml).expect("warmup insert 2000");
        drop(db);
        let _ = fs::remove_file(&p);
    }

    let mut samples = Vec::with_capacity(INSERT_MEASURED_TRIALS);
    let mut last_io = TransactionIoStats::default();
    for trial in 0..INSERT_MEASURED_TRIALS {
        let p = dir.join(format!("insert_trial_{trial}.db"));
        let _ = fs::remove_file(&p);
        let mut db = Database::create(&p, PageSize::new(4096).expect("4096")).expect("create");
        db.execute(schema).expect("schema");
        db.execute(cat_dml).expect("cats");
        let before = db.io_stats();
        let t0 = Instant::now();
        db.execute(insert_dml).expect("batch insert 2000");
        samples.push(t0.elapsed().as_secs_f64() * 1000.0);
        let after = db.io_stats();
        last_io = TransactionIoStats {
            commits: after.commits - before.commits,
            journal_writes: after.journal_writes - before.journal_writes,
            journal_bytes: after.journal_bytes - before.journal_bytes,
            journal_syncs: after.journal_syncs - before.journal_syncs,
            db_pages_written: after.db_pages_written - before.db_pages_written,
            db_syncs: after.db_syncs - before.db_syncs,
            dir_syncs: after.dir_syncs - before.dir_syncs,
        };
        drop(db);
        let _ = fs::remove_file(&p);
    }
    (
        summarize(&mut samples, 2000.0, ExecutionStats::default()),
        last_io,
    )
}

fn measure_query<S, J>(db: &mut Database<S, J>, iters: usize, sql: &str) -> SampleSummary
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    for _ in 0..3 {
        let _ = db.query(sql).expect("warmup");
    }
    let mut samples = Vec::with_capacity(iters);
    let mut last_stats = ExecutionStats::default();
    for _ in 0..iters {
        let start = Instant::now();
        let (_res, stats) = db.query_with_stats(sql).expect("bench query");
        samples.push(start.elapsed().as_secs_f64() * 1000.0);
        last_stats = stats;
    }
    summarize(&mut samples, 1.0, last_stats)
}

fn measure_point_lookups<S, J>(
    db: &mut Database<S, J>,
    trials: usize,
    queries_per_trial: i64,
) -> SampleSummary
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    for _ in 0..2 {
        for i in 0..queries_per_trial {
            let k = (i * 17) % 1000;
            let _ = db
                .query(&format!("SELECT id, k FROM items WHERE k = {k};"))
                .expect("warmup point query");
        }
    }
    let mut samples = Vec::with_capacity(trials);
    let mut last_stats = ExecutionStats::default();
    for _ in 0..trials {
        let start = Instant::now();
        for i in 0..queries_per_trial {
            let k = (i * 17) % 1000;
            let (_res, stats) = db
                .query_with_stats(&format!("SELECT id, k FROM items WHERE k = {k};"))
                .expect("point query");
            last_stats = stats;
        }
        samples.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    #[allow(clippy::cast_precision_loss)]
    summarize(&mut samples, queries_per_trial as f64, last_stats)
}

fn measure_prepared_batch_inserts(
    dir: &Path,
    schema: &str,
    cat_dml: &str,
) -> (SampleSummary, TransactionIoStats) {
    let labels: Vec<String> = (1..=2000_i64).map(|i| format!("item_{i}")).collect();
    for warmup in 0..INSERT_WARMUP_TRIALS {
        let p = dir.join(format!("prep_insert_warmup_{warmup}.db"));
        let _ = fs::remove_file(&p);
        let mut db = Database::create(&p, PageSize::new(4096).expect("4096")).expect("create");
        db.execute(schema).expect("schema");
        db.execute(cat_dml).expect("cats");
        db.with_transaction(|session| {
            let mut stmt = session.prepare("INSERT INTO items VALUES (?, ?, ?, ?, ?);")?;
            for i in 1..=2000_i64 {
                let cat = (i % 25) + 1;
                let k = (i * 37) % 1000;
                let val = f64::from(i32::try_from(i % 500).expect("fit")) * 1.5;
                stmt.bind(1, i)?
                    .bind(2, cat)?
                    .bind(3, k)?
                    .bind(4, val)?
                    .bind(5, labels[usize::try_from(i - 1).expect("idx")].as_str())?;
                session.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("warmup prepared insert 2000");
        drop(db);
        let _ = fs::remove_file(&p);
    }

    let mut samples = Vec::with_capacity(INSERT_MEASURED_TRIALS);
    let mut last_io = TransactionIoStats::default();
    for trial in 0..INSERT_MEASURED_TRIALS {
        let p = dir.join(format!("prep_insert_trial_{trial}.db"));
        let _ = fs::remove_file(&p);
        let mut db = Database::create(&p, PageSize::new(4096).expect("4096")).expect("create");
        db.execute(schema).expect("schema");
        db.execute(cat_dml).expect("cats");
        let before = db.io_stats();
        let t0 = Instant::now();
        db.with_transaction(|session| {
            let mut stmt = session.prepare("INSERT INTO items VALUES (?, ?, ?, ?, ?);")?;
            for i in 1..=2000_i64 {
                let cat = (i % 25) + 1;
                let k = (i * 37) % 1000;
                let val = f64::from(i32::try_from(i % 500).expect("fit")) * 1.5;
                stmt.bind(1, i)?
                    .bind(2, cat)?
                    .bind(3, k)?
                    .bind(4, val)?
                    .bind(5, labels[usize::try_from(i - 1).expect("idx")].as_str())?;
                session.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("prepared batch insert 2000");
        samples.push(t0.elapsed().as_secs_f64() * 1000.0);
        let after = db.io_stats();
        last_io = TransactionIoStats {
            commits: after.commits - before.commits,
            journal_writes: after.journal_writes - before.journal_writes,
            journal_bytes: after.journal_bytes - before.journal_bytes,
            journal_syncs: after.journal_syncs - before.journal_syncs,
            db_pages_written: after.db_pages_written - before.db_pages_written,
            db_syncs: after.db_syncs - before.db_syncs,
            dir_syncs: after.dir_syncs - before.dir_syncs,
        };
        drop(db);
        let _ = fs::remove_file(&p);
    }
    (
        summarize(&mut samples, 2000.0, ExecutionStats::default()),
        last_io,
    )
}

fn measure_prepared_point_lookups<S, J>(
    db: &mut Database<S, J>,
    trials: usize,
    queries_per_trial: i64,
) -> SampleSummary
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    let mut stmt = db
        .prepare("SELECT id, k FROM items WHERE k = ?;")
        .expect("prepare point query");
    for _ in 0..2 {
        for i in 0..queries_per_trial {
            let k = (i * 17) % 1000;
            stmt.bind(1, k).expect("bind");
            let _ = db
                .query_prepared(&mut stmt)
                .expect("warmup prepared point query");
        }
    }
    let mut samples = Vec::with_capacity(trials);
    let mut last_stats = ExecutionStats::default();
    for _ in 0..trials {
        let start = Instant::now();
        for i in 0..queries_per_trial {
            let k = (i * 17) % 1000;
            stmt.bind(1, k).expect("bind");
            let (_res, stats) = db
                .query_prepared_with_stats(&mut stmt)
                .expect("prepared point query");
            last_stats = stats;
        }
        samples.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    #[allow(clippy::cast_precision_loss)]
    summarize(&mut samples, queries_per_trial as f64, last_stats)
}

fn sqlite_stats_ms(bin: &Path, db_path: &Path, repeat: usize, sql: &str) -> (f64, f64) {
    let mut script = String::from("PRAGMA journal_mode = DELETE;\nPRAGMA synchronous = FULL;\n");
    for _ in 0..3 {
        writeln!(script, "{sql}").expect("write");
    }
    script.push_str(".timer on\n");
    for _ in 0..repeat {
        writeln!(script, "{sql}").expect("write");
    }
    let mut times = run_sqlite_timers(bin, db_path, &script).unwrap_or_default();
    if times.is_empty() {
        return (0.0, 0.0);
    }
    times.sort_by(f64::total_cmp);
    (
        percentile_sorted(&times, 50, 100),
        percentile_sorted(&times, 95, 100),
    )
}

fn run_sqlite_suite(
    dir: &Path,
    bin: &Path,
    schema: &str,
    cat_dml: &str,
    insert_dml: &str,
) -> [(f64, f64); 6] {
    for warmup in 0..INSERT_WARMUP_TRIALS {
        let p = dir.join(format!("sqlite_ins_warmup_{warmup}.db"));
        let _ = fs::remove_file(&p);
        let setup = format!(
            "PRAGMA journal_mode = DELETE;\nPRAGMA synchronous = FULL;\n{schema}\n{cat_dml}\n{insert_dml}"
        );
        let _ = run_sqlite_timers(bin, &p, &setup);
        let _ = fs::remove_file(&p);
    }

    let mut insert_samples = Vec::with_capacity(INSERT_MEASURED_TRIALS);
    for trial in 0..INSERT_MEASURED_TRIALS {
        let p = dir.join(format!("sqlite_ins_{trial}.db"));
        let _ = fs::remove_file(&p);
        let setup = format!(
            "PRAGMA journal_mode = DELETE;\nPRAGMA synchronous = FULL;\n{schema}\n{cat_dml}"
        );
        let _ = run_sqlite_timers(bin, &p, &setup);
        let timed = format!(
            "PRAGMA journal_mode = DELETE;\nPRAGMA synchronous = FULL;\n.timer on\n{insert_dml}\n.timer off"
        );
        if let Ok(times) = run_sqlite_timers(bin, &p, &timed)
            && !times.is_empty()
        {
            insert_samples.push(times.iter().sum::<f64>());
        }
        let _ = fs::remove_file(&p);
    }
    insert_samples.sort_by(f64::total_cmp);
    let ref_ins = (
        percentile_sorted(&insert_samples, 50, 100),
        percentile_sorted(&insert_samples, 95, 100),
    );

    let ref_db_path = dir.join("sqlite_queries.db");
    let _ = fs::remove_file(&ref_db_path);
    let _ = run_sqlite_timers(
        bin,
        &ref_db_path,
        &format!(
            "PRAGMA journal_mode = DELETE;\nPRAGMA synchronous = FULL;\n{schema}\n{cat_dml}\n{insert_dml}\nANALYZE;"
        ),
    );

    let ref_scan = sqlite_stats_ms(
        bin,
        &ref_db_path,
        20,
        "SELECT COUNT(*), SUM(val) FROM items WHERE val >= 250.0;",
    );

    let mut pt_samples = Vec::with_capacity(10);
    let mut pts =
        String::from("PRAGMA journal_mode = DELETE;\nPRAGMA synchronous = FULL;\n.timer on\n");
    for i in 0..200 {
        let k = (i * 17) % 1000;
        writeln!(pts, "SELECT id, k FROM items WHERE k = {k};").expect("write");
    }
    for _ in 0..2 {
        let _ = run_sqlite_timers(bin, &ref_db_path, &pts);
    }
    for _ in 0..10 {
        if let Ok(times) = run_sqlite_timers(bin, &ref_db_path, &pts) {
            pt_samples.push(times.iter().sum());
        }
    }
    pt_samples.sort_by(f64::total_cmp);
    let ref_pt = (
        percentile_sorted(&pt_samples, 50, 100),
        percentile_sorted(&pt_samples, 95, 100),
    );

    let ref_rng = sqlite_stats_ms(
        bin,
        &ref_db_path,
        20,
        "SELECT id, k FROM items WHERE k BETWEEN 400 AND 700;",
    );
    let ref_join = sqlite_stats_ms(
        bin,
        &ref_db_path,
        20,
        "SELECT COUNT(*) FROM items i INNER JOIN categories c ON c.id = i.cat_id WHERE c.code = 'C05';",
    );
    let ref_agg = sqlite_stats_ms(
        bin,
        &ref_db_path,
        20,
        "SELECT cat_id, COUNT(*), SUM(val), AVG(val) FROM items GROUP BY cat_id ORDER BY cat_id;",
    );

    [ref_ins, ref_scan, ref_pt, ref_rng, ref_join, ref_agg]
}

fn print_row(name: &str, s: &SampleSummary, ref_stats: (f64, f64), baseline_ms: f64) {
    let total_cache = s.stats.cache_hits + s.stats.cache_misses;
    #[allow(clippy::cast_precision_loss)]
    let hit_pct = if total_cache > 0 {
        (s.stats.cache_hits as f64 * 100.0) / total_cache as f64
    } else {
        0.0
    };
    let speedup = if s.median_ms > 0.0 {
        baseline_ms / s.median_ms
    } else {
        1.0
    };
    let ratio_str = if ref_stats.0 > 0.0 {
        format!("{:.2}x", s.median_ms / ref_stats.0)
    } else {
        "n/a".to_owned()
    };
    println!(
        "| {name} | {} | {:.3} | {:.3} | {:.1} | {:.3} / {:.3} | {ratio_str} | {:.2}x vs v0.1.0 | {}/{} | {} | {hit_pct:.1}% |",
        s.sample_count,
        s.median_ms,
        s.p95_ms,
        s.ops_per_sec,
        ref_stats.0,
        ref_stats.1,
        speedup,
        s.stats.table_pages_visited,
        s.stats.index_pages_visited,
        s.stats.rows_examined,
    );
}

fn print_m25_telemetry(scan: &SampleSummary, agg: &SampleSummary) {
    println!(
        "\nM2.5 decode/allocation telemetry: table_scan_count(decoded={}, owned_allocs={}, rows_materialized={}), aggregate_group_by(decoded={}, owned_allocs={}, rows_materialized={}), indexed_point_x200(—), indexed_range_between(—), inner_join_indexed(—)",
        scan.stats.values_decoded,
        scan.stats.owned_values_allocated,
        scan.stats.rows_materialized,
        agg.stats.values_decoded,
        agg.stats.owned_values_allocated,
        agg.stats.rows_materialized,
    );
}

fn print_prepared_row(name: &str, s: &SampleSummary, adhoc_ms: f64) {
    let total_cache = s.stats.cache_hits + s.stats.cache_misses;
    #[allow(clippy::cast_precision_loss)]
    let hit_pct = if total_cache > 0 {
        (s.stats.cache_hits as f64 * 100.0) / total_cache as f64
    } else {
        0.0
    };
    let speedup_vs_adhoc = if s.median_ms > 0.0 {
        adhoc_ms / s.median_ms
    } else {
        1.0
    };
    println!(
        "| {name} | {} | {:.3} | {:.3} | {:.1} | {:.3} | {speedup_vs_adhoc:.2}x vs ad-hoc | — (CLI ad-hoc script) | {}/{} | {} | {hit_pct:.1}% |",
        s.sample_count,
        s.median_ms,
        s.p95_ms,
        s.ops_per_sec,
        adhoc_ms,
        s.stats.table_pages_visited,
        s.stats.index_pages_visited,
        s.stats.rows_examined,
    );
}

#[allow(clippy::too_many_lines)]
fn main() {
    let dir = std::env::temp_dir().join(format!("sqlite_rs_bench_{}", std::process::id()));
    fs::create_dir_all(&dir).expect("create bench dir");
    let (schema, cat_dml, insert_dml) = build_seed_scripts();

    let (insert_summary, io_stats) = measure_batch_inserts(&dir, &schema, &cat_dml, &insert_dml);
    let (prep_insert_summary, prep_io_stats) =
        measure_prepared_batch_inserts(&dir, &schema, &cat_dml);

    let rust_db_path = dir.join("rust_queries.db");
    let mut db = Database::create(&rust_db_path, PageSize::new(4096).expect("4096 page"))
        .expect("create rust db");
    db.execute(&schema).expect("rust schema");
    db.execute(&cat_dml).expect("seed categories");
    db.execute(&insert_dml).expect("seed items");
    db.execute("ANALYZE;").expect("analyze");

    let scan_summary = measure_query(
        &mut db,
        20,
        "SELECT COUNT(*), SUM(val) FROM items WHERE val >= 250.0;",
    );
    let point_summary = measure_point_lookups(&mut db, 10, 200);
    let prep_point_summary = measure_prepared_point_lookups(&mut db, 10, 200);
    let range_summary = measure_query(
        &mut db,
        20,
        "SELECT id, k FROM items WHERE k BETWEEN 400 AND 700;",
    );
    let join_summary = measure_query(
        &mut db,
        20,
        "SELECT COUNT(*) FROM items i INNER JOIN categories c ON c.id = i.cat_id WHERE c.code = 'C05';",
    );
    let agg_summary = measure_query(
        &mut db,
        20,
        "SELECT cat_id, COUNT(*), SUM(val), AVG(val) FROM items GROUP BY cat_id ORDER BY cat_id;",
    );

    let ref_times = if let Some(ref bin) = resolve_sqlite3() {
        run_sqlite_suite(&dir, bin, &schema, &cat_dml, &insert_dml)
    } else {
        [(0.0, 0.0); 6]
    };

    let cpu_threads = std::thread::available_parallelism().map_or(0, std::num::NonZeroUsize::get);
    let cpu_id = std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_else(|_| "unknown".to_owned());
    println!(
        "Host: os={} arch={} cpus={cpu_threads} ({cpu_id})",
        std::env::consts::OS,
        std::env::consts::ARCH
    );
    println!(
        "| Workload | n | Median (ms) | P95 (ms) | Throughput (ops/s) | SQLite 3.55.0 Med/P95 (ms) | Ratio (rs/SQLite) | Delta | Pages (Tbl/Idx) | Rows Examined | Cache Hit |"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    print_row(
        "batch_insert_2000",
        &insert_summary,
        ref_times[0],
        BASELINE_V0_1_0_MS[0],
    );
    print_row(
        "table_scan_count",
        &scan_summary,
        ref_times[1],
        BASELINE_V0_1_0_MS[1],
    );
    print_row(
        "indexed_point_x200",
        &point_summary,
        ref_times[2],
        BASELINE_V0_1_0_MS[2],
    );
    print_row(
        "indexed_range_between",
        &range_summary,
        ref_times[3],
        BASELINE_V0_1_0_MS[3],
    );
    print_row(
        "inner_join_indexed",
        &join_summary,
        ref_times[4],
        BASELINE_V0_1_0_MS[4],
    );
    print_row(
        "aggregate_group_by",
        &agg_summary,
        ref_times[5],
        BASELINE_V0_1_0_MS[5],
    );
    println!(
        "\nBatch write I/O telemetry (batch_insert_2000): commits={}, journal_writes={}, journal_bytes={}, journal_syncs={}, db_pages_written={}, db_syncs={}",
        io_stats.commits,
        io_stats.journal_writes,
        io_stats.journal_bytes,
        io_stats.journal_syncs,
        io_stats.db_pages_written,
        io_stats.db_syncs,
    );

    print_m25_telemetry(&scan_summary, &agg_summary);

    println!("\n### Prepared Statement Benchmarks (Milestone N1)");
    println!(
        "| Workload | n | Median (ms) | P95 (ms) | Throughput (ops/s) | Ad-hoc sqlite-rs Med (ms) | Delta | SQLite 3.55.0 Ref | Pages (Tbl/Idx) | Rows Examined | Cache Hit |"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|");
    print_prepared_row(
        "prepared_batch_insert_2000",
        &prep_insert_summary,
        insert_summary.median_ms,
    );
    print_prepared_row(
        "prepared_indexed_point_x200",
        &prep_point_summary,
        point_summary.median_ms,
    );
    println!(
        "Prepared batch write I/O telemetry (prepared_batch_insert_2000): commits={}, journal_writes={}, journal_bytes={}, journal_syncs={}, db_pages_written={}, db_syncs={}",
        prep_io_stats.commits,
        prep_io_stats.journal_writes,
        prep_io_stats.journal_bytes,
        prep_io_stats.journal_syncs,
        prep_io_stats.db_pages_written,
        prep_io_stats.db_syncs,
    );

    drop(db);
    let _ = fs::remove_dir_all(&dir);
}
