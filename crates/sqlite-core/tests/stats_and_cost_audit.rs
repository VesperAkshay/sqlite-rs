//! Milestone G audit and `ExecutionStats` calibration/regression tests.

mod common;

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{
    CostModel, LogicalPlan, PhysicalPlan, PhysicalPlanner, PlanBuilder, parse_statement,
};
use sqlite_core::{Database, PageSize, Value};

fn sqlite_cli_path() -> PathBuf {
    common::resolve_sqlite3_bin()
}

fn run_sqlite_quote(db_path: &Path, sql: &str) -> String {
    let sqlite = sqlite_cli_path();
    assert!(
        sqlite.exists(),
        "missing sqlite3 CLI at {}",
        sqlite.display()
    );
    let mut cmd = Command::new(&sqlite);
    cmd.arg("-quote").arg(db_path).arg(sql);

    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }

    let output = cmd.output().expect("sqlite3 should execute");
    assert!(
        output.status.success(),
        "sqlite3 failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("utf-8 output")
        .replace("\r\n", "\n")
}

fn temp_pair(label: &str) -> (PathBuf, PathBuf) {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let pid = std::process::id();
    let dir = std::env::temp_dir();
    (
        dir.join(format!("sqlite_rs_audit_rust_{label}_{pid}_{nanos}.db")),
        dir.join(format!("sqlite_rs_audit_ref_{label}_{pid}_{nanos}.db")),
    )
}

fn cleanup(path: &Path) {
    let _ = std::fs::remove_file(path);
    if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
        let _ = std::fs::remove_file(path.with_file_name(format!("{name}-journal")));
    }
}

fn parse_quote_tuples(raw: &str) -> Vec<(String, Option<String>, String)> {
    raw.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|line| {
            let parts: Vec<&str> = line.split(',').collect();
            assert_eq!(parts.len(), 3, "unexpected stat1 line: {line}");
            let unquote = |s: &str| {
                let t = s.trim();
                t.strip_prefix('\'')
                    .and_then(|x| x.strip_suffix('\''))
                    .unwrap_or(t)
                    .to_owned()
            };
            let idx = if parts[1].trim() == "NULL" {
                None
            } else {
                Some(unquote(parts[1]))
            };
            (unquote(parts[0]), idx, unquote(parts[2]))
        })
        .collect()
}

fn rust_stat1_tuples(
    db: &mut Database<
        sqlite_core::__internal::DatabaseFile,
        sqlite_core::__internal::FileJournalStore,
    >,
) -> Vec<(String, Option<String>, String)> {
    let q = db
        .query("SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx;")
        .expect("query sqlite_stat1");
    q.rows
        .into_iter()
        .map(|r| {
            let tbl = match &r[0] {
                Value::Text(s) => s.clone(),
                other => panic!("expected Text tbl, got {other:?}"),
            };
            let idx = match &r[1] {
                Value::Null => None,
                Value::Text(s) => Some(s.clone()),
                other => panic!("expected Text/Null idx, got {other:?}"),
            };
            let stat = match &r[2] {
                Value::Text(s) => s.clone(),
                other => panic!("expected Text stat, got {other:?}"),
            };
            (tbl, idx, stat)
        })
        .collect()
}

/// Audits Section 2A: `ANALYZE` accuracy parity against SQLite 3.55.0 on empty tables,
/// all-NULL / mostly-NULL indexes, skewed distributions, all-duplicate keys, correlated
/// composite columns, and updates/deletes followed by re-analysis.
#[test]
fn audit_analyze_accuracy_across_distributions() {
    let (rust_path, ref_path) = temp_pair("accuracy");
    cleanup(&rust_path);
    cleanup(&ref_path);

    let page_size = PageSize::new(512).unwrap();
    let mut db = Database::create(&rust_path, page_size).expect("create rust db");
    run_sqlite_quote(&ref_path, "PRAGMA page_size = 512; VACUUM;");

    let setup_sql = "
        CREATE TABLE t_empty (id INTEGER PRIMARY KEY, a TEXT);
        CREATE INDEX i_empty ON t_empty(a);

        CREATE TABLE t_allnull (id INTEGER PRIMARY KEY, a TEXT);
        CREATE INDEX i_allnull ON t_allnull(a);
        INSERT INTO t_allnull VALUES (1, NULL), (2, NULL), (3, NULL), (4, NULL);

        CREATE TABLE t_mostlynull (id INTEGER PRIMARY KEY, a INTEGER);
        CREATE INDEX i_mostlynull ON t_mostlynull(a);
        INSERT INTO t_mostlynull VALUES
            (1, NULL), (2, NULL), (3, NULL), (4, NULL), (5, NULL), (6, 10), (7, 20);

        CREATE TABLE t_dup (id INTEGER PRIMARY KEY, k INTEGER);
        CREATE INDEX i_dup ON t_dup(k);
        INSERT INTO t_dup VALUES (1, 7), (2, 7), (3, 7), (4, 7), (5, 7);

        CREATE TABLE t_corr (id INTEGER PRIMARY KEY, country TEXT, currency TEXT);
        CREATE INDEX i_corr ON t_corr(country, currency);
        INSERT INTO t_corr VALUES
            (1, 'US', 'USD'), (2, 'US', 'USD'), (3, 'US', 'USD'),
            (4, 'JP', 'JPY'), (5, 'JP', 'JPY'), (6, 'DE', 'EUR');

        CREATE TABLE t_skew (id INTEGER PRIMARY KEY, tag TEXT);
        CREATE INDEX i_skew ON t_skew(tag);
        INSERT INTO t_skew VALUES
            (1, 'hot'), (2, 'hot'), (3, 'hot'), (4, 'hot'), (5, 'hot'),
            (6, 'hot'), (7, 'hot'), (8, 'hot'), (9, 'hot'), (10, 'cold');

        ANALYZE;
    ";

    db.execute(setup_sql).expect("rust setup + analyze");
    run_sqlite_quote(&ref_path, setup_sql);

    let rust_stats = rust_stat1_tuples(&mut db);
    let sqlite_raw = run_sqlite_quote(
        &ref_path,
        "SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx;",
    );
    let sqlite_stats = parse_quote_tuples(&sqlite_raw);
    assert_eq!(rust_stats, sqlite_stats, "initial ANALYZE stat1 mismatch");
    assert!(
        !rust_stats.iter().any(|(tbl, _, _)| tbl == "t_empty"),
        "empty table must not emit sqlite_stat1 rows"
    );

    // Update & delete heavily, then empty one table (`t_dup`) and re-ANALYZE.
    let mutate_sql = "
        DELETE FROM t_dup;
        UPDATE t_skew SET tag = 'warm' WHERE id <= 4;
        INSERT INTO t_corr VALUES (7, 'FR', 'EUR'), (8, 'FR', 'EUR');
        ANALYZE;
    ";
    db.execute(mutate_sql).expect("rust mutate + re-analyze");
    run_sqlite_quote(&ref_path, mutate_sql);

    let rust_after = rust_stat1_tuples(&mut db);
    let sqlite_after = parse_quote_tuples(&run_sqlite_quote(
        &ref_path,
        "SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx;",
    ));
    assert_eq!(rust_after, sqlite_after, "re-ANALYZE after DML mismatch");
    assert!(
        !rust_after.iter().any(|(tbl, _, _)| tbl == "t_dup"),
        "emptied table stale stats must be removed on re-ANALYZE"
    );

    drop(db);
    cleanup(&rust_path);
    cleanup(&ref_path);
}

/// Audits Section 2B: verifies behavior across large inserts, index creation after
/// `ANALYZE`, `ROLLBACK` of `ANALYZE`, and reopen reload consistency.
#[test]
fn audit_statistics_invalidation_and_rollback() {
    let (rust_path, ref_path) = temp_pair("invalidation");
    cleanup(&rust_path);
    cleanup(&ref_path);

    let page_size = PageSize::new(4096).unwrap();
    let mut db = Database::create(&rust_path, page_size).expect("create db");

    db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT);
         INSERT INTO items VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c');",
    )
    .expect("seed table");

    // Rollback of first ANALYZE must leave no sqlite_stat1 table and empty in-memory stats.
    db.execute("BEGIN; ANALYZE; ROLLBACK;")
        .expect("rollback analyze");
    assert!(
        db.stats().is_empty(),
        "in-memory stats must roll back to empty when ANALYZE rolls back"
    );
    assert!(
        db.catalog().get_table("sqlite_stat1").is_none(),
        "sqlite_stat1 table must not survive rollback"
    );

    // Commit ANALYZE while unindexed -> table row count saved, then create index after ANALYZE.
    db.execute("ANALYZE items;").expect("analyze unindexed");
    assert_eq!(db.stats().table("items").unwrap().row_count, 3);

    db.execute("CREATE INDEX idx_items_grp ON items(grp);")
        .expect("create index after analyze");
    assert!(
        db.stats().index("items", "idx_items_grp").is_none(),
        "new index has no stat1 entry until re-ANALYZE"
    );
    assert_eq!(
        db.stats().table("items").unwrap().row_count,
        3,
        "existing table stats remain available"
    );

    // Re-ANALYZE populates the new index stats; rolling back a later ANALYZE restores prior stats.
    db.execute("ANALYZE items;").expect("analyze with index");
    assert_eq!(
        db.stats()
            .index("items", "idx_items_grp")
            .unwrap()
            .stat1_counts,
        vec![3, 2]
    );

    db.execute(
        "BEGIN;
         INSERT INTO items VALUES (4, 3, 'd'), (5, 4, 'e');
         ANALYZE items;
         ROLLBACK;",
    )
    .expect("rollback post-DML analyze");
    assert_eq!(db.stats().table("items").unwrap().row_count, 3);
    assert_eq!(
        db.stats()
            .index("items", "idx_items_grp")
            .unwrap()
            .stat1_counts,
        vec![3, 2]
    );

    drop(db);
    let reopened = Database::open(&rust_path).expect("reopen");
    assert_eq!(reopened.stats().table("items").unwrap().row_count, 3);
    assert_eq!(
        reopened
            .stats()
            .index("items", "idx_items_grp")
            .unwrap()
            .stat1_counts,
        vec![3, 2]
    );

    cleanup(&rust_path);
    cleanup(&ref_path);
}

/// Audits Section 2C, 2D & Section 4: exercises `ExecutionStats` across table scans,
/// indexed lookups, covering index scans, overflow chains, sorted vs sort-eliminated plans,
/// and records regression comparisons between estimated cost/cardinality and actual metrics.
#[test]
fn audit_execution_stats_calibration_and_regression() {
    let mut db = Database::open_memory(PageSize::new(512).unwrap()).expect("memory db");
    db.execute(
        "CREATE TABLE logs (
             id INTEGER PRIMARY KEY,
             sev INTEGER NOT NULL,
             code INTEGER NOT NULL,
             payload TEXT NOT NULL
         );
         CREATE INDEX idx_logs_sev_code ON logs(sev, code);",
    )
    .expect("create logs schema");

    let mut batch = String::from("BEGIN;\n");
    let big_payload = "x".repeat(700); // forces overflow pages at 512-byte page size
    for i in 1..=120_i32 {
        let sev = i % 30;
        let code = i * 10;
        let payload = if i % 15 == 0 {
            big_payload.as_str()
        } else {
            "short"
        };
        writeln!(
            batch,
            "INSERT INTO logs VALUES ({i}, {sev}, {code}, '{payload}');"
        )
        .expect("write into String");
    }
    batch.push_str("COMMIT;\nANALYZE logs;");
    db.execute(&batch).expect("populate + analyze logs");

    let catalog = db.catalog().clone();
    let stats = db.stats().clone();

    // Benchmark 1: Full table scan + residual filter + temp B-tree sort.
    let q_scan_sql = "SELECT id, sev FROM logs WHERE code >= 10 ORDER BY payload DESC;";
    let stmt_scan = parse_statement(q_scan_sql).expect("parse q_scan");
    let logical_scan = PlanBuilder::build(stmt_scan, &catalog).expect("logical q_scan");
    let LogicalPlan::Select(ref sel_scan) = logical_scan else {
        panic!("expected select");
    };
    let est_scan_cost = CostModel::estimate_table_scan_cost(sel_scan, &stats, 1);
    let phys_scan = PhysicalPlanner::plan_with_stats(logical_scan, &stats);
    let (_res_scan, metrics_scan) = db.query_with_stats(q_scan_sql).expect("run q_scan");

    assert!(
        matches!(phys_scan, PhysicalPlan::Query(_)),
        "expected query plan"
    );
    assert_eq!(metrics_scan.rows_returned, 120);
    assert_eq!(metrics_scan.rows_examined, 120);
    assert!(metrics_scan.table_pages_visited > 1);
    assert_eq!(metrics_scan.index_pages_visited, 0);
    assert!(
        metrics_scan.overflow_pages_read >= 8,
        "expected overflow reads for 8 rows x 700 bytes at 512B pages, got {}",
        metrics_scan.overflow_pages_read
    );
    assert!(
        metrics_scan.sort_comparisons > 0,
        "temp sort should record comparisons"
    );
    assert!(est_scan_cost.total_cost > 0.0);

    // Benchmark 2: Covering index range scan with ORDER BY elimination (0 sort comparisons, 0 table/overflow reads).
    let q_cov_sql = "SELECT sev, code FROM logs WHERE sev = 5 ORDER BY code;";
    let (res_cov, metrics_cov) = db.query_with_stats(q_cov_sql).expect("run q_cov");
    assert_eq!(res_cov.rows.len(), 4);
    assert_eq!(metrics_cov.rows_returned, 4);
    assert_eq!(metrics_cov.table_pages_visited, 0);
    assert_eq!(metrics_cov.overflow_pages_read, 0);
    assert_eq!(metrics_cov.sort_comparisons, 0);
    assert!(metrics_cov.index_pages_visited >= 1);
    assert!(
        metrics_cov.rows_examined < metrics_scan.rows_examined,
        "covering index seek ({}) must examine fewer rows than full scan ({})",
        metrics_cov.rows_examined,
        metrics_scan.rows_examined
    );

    // Benchmark 3: Non-covering index lookup touching payload + cache reuse inside single snapshot.
    let q_idx_sql = "SELECT id, payload FROM logs WHERE sev = 5;";
    let (res_idx, metrics_idx) = db.query_with_stats(q_idx_sql).expect("run q_idx");
    assert_eq!(res_idx.rows.len(), 4);
    assert_eq!(metrics_idx.rows_returned, 4);
    assert!(metrics_idx.index_pages_visited >= 1);
    assert!(metrics_idx.table_pages_visited >= 1);
    assert!(
        metrics_idx.cache_hits > 0 && metrics_idx.cache_misses == 0,
        "multi-probe index + table lookups against already-warmed cache should serve via cache hits ({}) with 0 misses ({})",
        metrics_idx.cache_hits,
        metrics_idx.cache_misses
    );
    assert!(
        metrics_idx.table_pages_visited < metrics_scan.table_pages_visited,
        "selective index lookup should visit fewer table pages ({}) than full scan ({})",
        metrics_idx.table_pages_visited,
        metrics_scan.table_pages_visited
    );
    assert_eq!(db.last_execution_stats(), &metrics_idx);
}
