//! Oracle-free self-checking properties (`verify_spill_equivalence`,
//! `verify_optimizer_equivalence`) and `--doublecheck` determinism verification
//! for `sqlite-sim` (Milestone N8.4-A).

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, OpenOptions, TempStore, Value};

use crate::op::{SimJournalMode, format_sql_literal};
use crate::snapshot::{rows_equal, sorted_rows};

const TIGHT_OPERATOR_MEMORY_BYTES: usize = 16 * 1024;
static NEXT_SPILL_TEMP_DIR_ID: AtomicU64 = AtomicU64::new(0);

/// Summary report emitted by embedded property checks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PropertyReport {
    /// Number of spill-equivalence queries checked.
    pub spill_queries_checked: usize,
    /// Total spill files observed across tight-memory runs.
    pub spill_files_observed: u64,
    /// Number of optimizer-equivalence probes checked.
    pub optimizer_probes_checked: usize,
}

/// Pair of SQL queries expected to return identical row sets (`(optimized_sql, baseline_sql)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EquivalenceProbe {
    /// Human-readable label for failure diagnostics.
    pub label: String,
    /// Optimized query SQL.
    pub optimized_sql: String,
    /// Baseline / unindexed query SQL.
    pub baseline_sql: String,
    /// Whether row order is semantically significant (`ORDER BY` present).
    pub ordered: bool,
}

/// Single step trace outcome used by `--doublecheck` determinism verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DoublecheckStepTrace {
    /// Zero-based step index.
    pub step: usize,
    /// Canonical outcome string (`Ok`, `Rows(hash/count)`, or `Err(...)`).
    pub outcome: String,
}

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn create_unique() -> Result<Self, String> {
        let id = NEXT_SPILL_TEMP_DIR_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "sqlite_sim_spill_prop_{}_{}",
            std::process::id(),
            id
        ));
        fs::create_dir_all(&dir)
            .map_err(|e| format!("failed to create spill temp_dir {}: {e}", dir.display()))?;
        Ok(Self(dir))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn open_for_spill_check(
    db_path: &Path,
    journal_mode: SimJournalMode,
    max_operator_memory: usize,
    temp_store: TempStore,
    temp_dir: Option<&Path>,
) -> Result<Database<DatabaseFile, FileJournalStore>, String> {
    let mut opts = OpenOptions::default()
        .create(false)
        .max_operator_memory(max_operator_memory)
        .temp_store(temp_store);
    if let Some(dir) = temp_dir {
        opts = opts.temp_dir(dir);
    }
    let mut db = opts
        .open(db_path)
        .map_err(|e| format!("failed to open {} for spill check: {e}", db_path.display()))?;
    if journal_mode == SimJournalMode::Wal {
        db.execute("PRAGMA journal_mode = WAL;")
            .map_err(|e| format!("PRAGMA journal_mode = WAL failed: {e}"))?;
    }
    Ok(db)
}

fn compare_rows(
    expected: &[Vec<Value>],
    actual: &[Vec<Value>],
    ordered: bool,
) -> Result<(), String> {
    let matched = if ordered {
        rows_equal(expected, actual)
    } else {
        rows_equal(&sorted_rows(expected), &sorted_rows(actual))
    };
    if matched {
        return Ok(());
    }

    let (lhs, rhs) = if ordered {
        (expected.to_vec(), actual.to_vec())
    } else {
        (sorted_rows(expected), sorted_rows(actual))
    };
    let max_len = lhs.len().max(rhs.len());
    for i in 0..max_len {
        let a = lhs.get(i);
        let b = rhs.get(i);
        let row_eq = match (a, b) {
            (Some(ra), Some(rb)) => rows_equal(std::slice::from_ref(ra), std::slice::from_ref(rb)),
            _ => false,
        };
        if !row_eq {
            return Err(format!(
                "row count {} vs {}, first divergence at row {i}: {a:?} vs {b:?}",
                expected.len(),
                actual.len()
            ));
        }
    }
    Err(format!(
        "row count {} vs {}, rows differed",
        expected.len(),
        actual.len()
    ))
}

/// Verifies that running `queries` under tight `max_operator_memory = 16 KiB` with
/// `TempStore::File` produces byte-for-byte identical rows to unconstrained RAM execution,
/// with zero leaked temporary spill files.
///
/// # Errors
/// Returns a descriptive error message if any query fails, rows diverge, or temp files leak.
pub fn verify_spill_equivalence(
    db_path: &Path,
    journal_mode: SimJournalMode,
    queries: &[(&str, bool)],
) -> Result<PropertyReport, String> {
    let mut spill_files_observed = 0_u64;

    for &(sql, ordered) in queries {
        let mem_rows = {
            let mut db = open_for_spill_check(db_path, journal_mode, 0, TempStore::Memory, None)?;
            let qr = db
                .query(sql)
                .map_err(|e| format!("in-memory spill baseline query `{sql}` failed: {e}"))?;
            qr.rows
        };

        let temp_guard = TempDirGuard::create_unique()?;
        let (spill_rows, files_created) = {
            let mut db = open_for_spill_check(
                db_path,
                journal_mode,
                TIGHT_OPERATOR_MEMORY_BYTES,
                TempStore::File,
                Some(temp_guard.path()),
            )?;
            let qr = db
                .query(sql)
                .map_err(|e| format!("spilling query `{sql}` failed: {e}"))?;
            let files = db.last_execution_stats().spill_files_created;
            (qr.rows, files)
        };
        spill_files_observed = spill_files_observed.saturating_add(files_created);

        let mut leaked = Vec::new();
        let entries = fs::read_dir(temp_guard.path()).map_err(|e| {
            format!(
                "failed to inspect spill temp_dir {}: {e}",
                temp_guard.path().display()
            )
        })?;
        for entry in entries {
            let entry = entry.map_err(|e| {
                format!(
                    "failed to read spill temp_dir entry in {}: {e}",
                    temp_guard.path().display()
                )
            })?;
            leaked.push(entry.file_name().to_string_lossy().into_owned());
        }
        if !leaked.is_empty() {
            return Err(format!(
                "spill temp file leak for query `{sql}`: {} file(s) remained in {}: {:?}",
                leaked.len(),
                temp_guard.path().display(),
                leaked
            ));
        }

        if let Err(diff) = compare_rows(&mem_rows, &spill_rows, ordered) {
            return Err(format!(
                "spill equivalence mismatch for query `{sql}` (ordered={ordered}): {diff}"
            ));
        }
    }

    Ok(PropertyReport {
        spill_queries_checked: queries.len(),
        spill_files_observed,
        optimizer_probes_checked: 0,
    })
}

/// Verifies that each `(optimized_sql, baseline_sql)` probe returns identical rows on `db`.
///
/// # Errors
/// Returns a descriptive error message on query failure or row divergence.
pub fn verify_optimizer_equivalence(
    db: &mut Database<DatabaseFile, FileJournalStore>,
    probes: &[EquivalenceProbe],
) -> Result<usize, String> {
    for probe in probes {
        let opt = db.query(&probe.optimized_sql).map_err(|e| {
            format!(
                "optimizer probe '{}' optimized_sql `{}` failed: {e}",
                probe.label, probe.optimized_sql
            )
        })?;
        let base = db.query(&probe.baseline_sql).map_err(|e| {
            format!(
                "optimizer probe '{}' baseline_sql `{}` failed: {e}",
                probe.label, probe.baseline_sql
            )
        })?;
        if let Err(diff) = compare_rows(&base.rows, &opt.rows, probe.ordered) {
            return Err(format!(
                "optimizer equivalence mismatch for probe '{}' (ordered={}): optimized=`{}` vs baseline=`{}`: {diff}",
                probe.label, probe.ordered, probe.optimized_sql, probe.baseline_sql
            ));
        }
    }
    Ok(probes.len())
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn coalesce_expr(col_ident: &str) -> String {
    format!("COALESCE({col_ident}, {col_ident})")
}

fn push_pk_probes(
    probes: &mut Vec<EquivalenceProbe>,
    table_name: &str,
    tbl: &str,
    proj: &str,
    pk_cols: &[String],
    indexed_col: Option<&str>,
    sample_key: Option<&Value>,
) {
    if pk_cols.is_empty() {
        return;
    }
    let pk0 = quote_ident(&pk_cols[0]);
    let pk0_base = coalesce_expr(&pk0);
    probes.push(EquivalenceProbe {
        label: format!("{table_name}_pk_is_not_null"),
        optimized_sql: format!("SELECT {proj} FROM {tbl} WHERE {pk0} IS NOT NULL;"),
        baseline_sql: format!("SELECT {proj} FROM {tbl} WHERE {pk0_base} IS NOT NULL;"),
        ordered: false,
    });

    if indexed_col.is_none()
        && pk_cols.len() == 1
        && let Some(key) = sample_key
    {
        if matches!(key, Value::Null) {
            probes.push(EquivalenceProbe {
                label: format!("{table_name}_pk_eq_null"),
                optimized_sql: format!("SELECT {proj} FROM {tbl} WHERE {pk0} IS NULL;"),
                baseline_sql: format!("SELECT {proj} FROM {tbl} WHERE {pk0_base} IS NULL;"),
                ordered: false,
            });
        } else {
            let lit = format_sql_literal(key);
            probes.push(EquivalenceProbe {
                label: format!("{table_name}_pk_eq"),
                optimized_sql: format!("SELECT {proj} FROM {tbl} WHERE {pk0} = {lit};"),
                baseline_sql: format!("SELECT {proj} FROM {tbl} WHERE {pk0_base} = {lit};"),
                ordered: false,
            });
            probes.push(EquivalenceProbe {
                label: format!("{table_name}_pk_range"),
                optimized_sql: format!("SELECT {proj} FROM {tbl} WHERE {pk0} >= {lit};"),
                baseline_sql: format!("SELECT {proj} FROM {tbl} WHERE {pk0_base} >= {lit};"),
                ordered: false,
            });
        }
    }
}

fn push_index_probes(
    probes: &mut Vec<EquivalenceProbe>,
    table_name: &str,
    tbl: &str,
    proj: &str,
    idx_col: &str,
    sample_key: Option<&Value>,
) {
    let qcol = quote_ident(idx_col);
    let base_col = coalesce_expr(&qcol);
    if let Some(key) = sample_key {
        if matches!(key, Value::Null) {
            probes.push(EquivalenceProbe {
                label: format!("{table_name}_{idx_col}_idx_is_null"),
                optimized_sql: format!("SELECT {proj} FROM {tbl} WHERE {qcol} IS NULL;"),
                baseline_sql: format!("SELECT {proj} FROM {tbl} WHERE {base_col} IS NULL;"),
                ordered: false,
            });
        } else {
            let lit = format_sql_literal(key);
            probes.push(EquivalenceProbe {
                label: format!("{table_name}_{idx_col}_idx_eq"),
                optimized_sql: format!("SELECT {proj} FROM {tbl} WHERE {qcol} = {lit};"),
                baseline_sql: format!("SELECT {proj} FROM {tbl} WHERE {base_col} = {lit};"),
                ordered: false,
            });
            probes.push(EquivalenceProbe {
                label: format!("{table_name}_{idx_col}_idx_range"),
                optimized_sql: format!("SELECT {proj} FROM {tbl} WHERE {qcol} >= {lit};"),
                baseline_sql: format!("SELECT {proj} FROM {tbl} WHERE {base_col} >= {lit};"),
                ordered: false,
            });
        }
    } else {
        probes.push(EquivalenceProbe {
            label: format!("{table_name}_{idx_col}_idx_not_null"),
            optimized_sql: format!("SELECT {proj} FROM {tbl} WHERE {qcol} IS NOT NULL;"),
            baseline_sql: format!("SELECT {proj} FROM {tbl} WHERE {base_col} IS NOT NULL;"),
            ordered: false,
        });
    }

    // Single-column projection ORDER BY is strictly deterministic even if `idx_col` has ties.
    probes.push(EquivalenceProbe {
        label: format!("{table_name}_{idx_col}_order_by"),
        optimized_sql: format!("SELECT {qcol} FROM {tbl} ORDER BY {qcol} ASC;"),
        baseline_sql: format!("SELECT {qcol} FROM {tbl} ORDER BY {base_col} ASC;"),
        ordered: true,
    });
}

fn push_order_by_probes(
    probes: &mut Vec<EquivalenceProbe>,
    table_name: &str,
    tbl: &str,
    proj: &str,
    columns: &[String],
    pk_cols: &[String],
    without_rowid: bool,
) {
    if !pk_cols.is_empty() {
        let mut opt_terms = Vec::with_capacity(pk_cols.len());
        let mut base_terms = Vec::with_capacity(pk_cols.len());
        for pk in pk_cols {
            let qpk = quote_ident(pk);
            base_terms.push(format!("{} ASC", coalesce_expr(&qpk)));
            opt_terms.push(format!("{qpk} ASC"));
        }
        probes.push(EquivalenceProbe {
            label: format!("{table_name}_pk_order_by"),
            optimized_sql: format!(
                "SELECT {proj} FROM {tbl} ORDER BY {};",
                opt_terms.join(", ")
            ),
            baseline_sql: format!(
                "SELECT {proj} FROM {tbl} ORDER BY {};",
                base_terms.join(", ")
            ),
            ordered: without_rowid || pk_cols.len() == 1,
        });
    } else if let Some(col0) = columns.first() {
        let qcol = quote_ident(col0);
        let base_col = coalesce_expr(&qcol);
        probes.push(EquivalenceProbe {
            label: format!("{table_name}_col0_order_by"),
            optimized_sql: format!("SELECT {qcol} FROM {tbl} ORDER BY {qcol} ASC;"),
            baseline_sql: format!("SELECT {qcol} FROM {tbl} ORDER BY {base_col} ASC;"),
            ordered: true,
        });
    }
}

/// Synthesizes valid optimized-vs-baseline equivalence probes from live table metadata.
#[must_use]
pub fn build_equivalence_probes_for_table(
    table_name: &str,
    columns: &[String],
    pk_cols: &[String],
    indexed_col: Option<&str>,
    sample_key: Option<&Value>,
    without_rowid: bool,
) -> Vec<EquivalenceProbe> {
    let mut probes = Vec::new();
    let tbl = quote_ident(table_name);
    let proj = if columns.is_empty() {
        "*".to_owned()
    } else {
        columns
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ")
    };

    push_pk_probes(
        &mut probes,
        table_name,
        &tbl,
        &proj,
        pk_cols,
        indexed_col,
        sample_key,
    );
    if let Some(idx_col) = indexed_col {
        push_index_probes(&mut probes, table_name, &tbl, &proj, idx_col, sample_key);
    }
    push_order_by_probes(
        &mut probes,
        table_name,
        &tbl,
        &proj,
        columns,
        pk_cols,
        without_rowid,
    );

    probes
}

/// Compares two independent runs of the same seed for step-by-step determinism and identical
/// final database state.
///
/// # Errors
/// Returns a descriptive first-divergence diff if the two runs differ.
pub fn verify_doublecheck_determinism(
    seed: u64,
    run_a: &[DoublecheckStepTrace],
    run_b: &[DoublecheckStepTrace],
    final_dump_a: &[String],
    final_dump_b: &[String],
) -> Result<(), String> {
    let min_steps = run_a.len().min(run_b.len());
    for i in 0..min_steps {
        let a = &run_a[i];
        let b = &run_b[i];
        if a.step != b.step || a.outcome != b.outcome {
            return Err(format!(
                "doublecheck determinism divergence for seed {seed} at index {i} (step {} vs {}): run_a=`{}` vs run_b=`{}`",
                a.step, b.step, a.outcome, b.outcome
            ));
        }
    }
    if run_a.len() != run_b.len() {
        let mut msg = format!(
            "doublecheck trace length mismatch for seed {seed}: run_a={} steps vs run_b={} steps",
            run_a.len(),
            run_b.len()
        );
        if let Some(extra) = run_a.get(min_steps).or_else(|| run_b.get(min_steps)) {
            let _ = write!(
                msg,
                " (first extra step {}: `{}`)",
                extra.step, extra.outcome
            );
        }
        return Err(msg);
    }

    let min_rows = final_dump_a.len().min(final_dump_b.len());
    for i in 0..min_rows {
        if final_dump_a[i] != final_dump_b[i] {
            return Err(format!(
                "doublecheck final dump divergence for seed {seed} at row {i}: run_a=`{}` vs run_b=`{}`",
                final_dump_a[i], final_dump_b[i]
            ));
        }
    }
    if final_dump_a.len() != final_dump_b.len() {
        return Err(format!(
            "doublecheck final dump length mismatch for seed {seed}: run_a={} rows vs run_b={} rows",
            final_dump_a.len(),
            final_dump_b.len()
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unique_test_db_path(tag: &str) -> (TempDirGuard, PathBuf) {
        let dir = TempDirGuard::create_unique().expect("create test temp dir");
        let path = dir.path().join(format!("{tag}.db"));
        (dir, path)
    }

    #[test]
    fn spill_equivalence_passes_and_cleans_up_temp_files() {
        let (_dir, db_path) = unique_test_db_path("spill_ok");
        {
            let mut db = OpenOptions::default()
                .create(true)
                .open(&db_path)
                .expect("create test db");
            db.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, grp INTEGER, payload TEXT);")
                .expect("create table");
            let mut batch = String::from("BEGIN;");
            for i in 0..600_i64 {
                let grp = i % 17;
                let payload = format!("row_{i:04}_{}", "x".repeat(96));
                let _ = write!(
                    batch,
                    " INSERT INTO items VALUES ({i}, {grp}, '{payload}');"
                );
            }
            batch.push_str(" COMMIT;");
            db.execute(&batch).expect("insert batch");
        }

        let queries = [
            (
                "SELECT id, payload FROM items ORDER BY payload DESC, id ASC;",
                true,
            ),
            (
                "SELECT grp, COUNT(*), SUM(id) FROM items GROUP BY grp;",
                false,
            ),
            ("SELECT DISTINCT grp FROM items;", false),
        ];
        let report = verify_spill_equivalence(&db_path, SimJournalMode::Delete, &queries)
            .expect("spill equivalence should pass");
        assert_eq!(report.spill_queries_checked, 3);
        assert!(
            report.spill_files_observed > 0,
            "expected at least one spill file under 16 KiB budget"
        );
    }

    #[test]
    fn spill_equivalence_reports_query_errors() {
        let (_dir, db_path) = unique_test_db_path("spill_err");
        {
            let mut db = OpenOptions::default()
                .create(true)
                .open(&db_path)
                .expect("create test db");
            db.execute("CREATE TABLE t(a INTEGER PRIMARY KEY);")
                .expect("create table");
        }

        let err = verify_spill_equivalence(
            &db_path,
            SimJournalMode::Delete,
            &[("SELECT * FROM missing_table;", false)],
        )
        .expect_err("missing table should fail");
        assert!(err.contains("missing_table"), "unexpected error: {err}");
    }

    #[test]
    fn optimizer_equivalence_rowid_and_without_rowid_tables() {
        let (_dir, db_path) = unique_test_db_path("opt_eq");
        let mut db = OpenOptions::default()
            .create(true)
            .open(&db_path)
            .expect("create test db");

        db.execute("CREATE TABLE t_rowid(id INTEGER PRIMARY KEY, name TEXT, score INTEGER);")
            .expect("create rowid table");
        db.execute("CREATE INDEX idx_t_rowid_name ON t_rowid(name);")
            .expect("create index");
        db.execute("INSERT INTO t_rowid VALUES (1, 'alpha', 10), (2, 'beta', 20), (3, 'alpha', 30), (4, NULL, 40);")
            .expect("insert rowid rows");

        db.execute(
            "CREATE TABLE t_wr(k1 TEXT, k2 INTEGER, val TEXT, PRIMARY KEY(k1, k2)) WITHOUT ROWID;",
        )
        .expect("create without rowid table");
        db.execute("CREATE INDEX idx_t_wr_val ON t_wr(val);")
            .expect("create wr index");
        db.execute("INSERT INTO t_wr VALUES ('a', 1, 'v1'), ('a', 2, 'v2'), ('b', 1, 'v1');")
            .expect("insert wr rows");

        let rowid_probes = build_equivalence_probes_for_table(
            "t_rowid",
            &["id".to_owned(), "name".to_owned(), "score".to_owned()],
            &["id".to_owned()],
            Some("name"),
            Some(&Value::Text("alpha".to_owned())),
            false,
        );
        let checked_rowid =
            verify_optimizer_equivalence(&mut db, &rowid_probes).expect("rowid probes should pass");
        assert_eq!(checked_rowid, rowid_probes.len());
        assert!(checked_rowid >= 5);

        let wr_probes = build_equivalence_probes_for_table(
            "t_wr",
            &["k1".to_owned(), "k2".to_owned(), "val".to_owned()],
            &["k1".to_owned(), "k2".to_owned()],
            Some("val"),
            Some(&Value::Text("v1".to_owned())),
            true,
        );
        let checked_wr = verify_optimizer_equivalence(&mut db, &wr_probes)
            .expect("without rowid probes should pass");
        assert_eq!(checked_wr, wr_probes.len());
        assert!(checked_wr >= 4);
    }

    #[test]
    fn optimizer_equivalence_catches_injected_divergence() {
        let (_dir, db_path) = unique_test_db_path("opt_div");
        let mut db = OpenOptions::default()
            .create(true)
            .open(&db_path)
            .expect("create test db");
        db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER);")
            .expect("create table");
        db.execute("INSERT INTO t VALUES (1, 10), (2, 20);")
            .expect("insert");

        let bad_probe = EquivalenceProbe {
            label: "injected_mismatch".to_owned(),
            optimized_sql: "SELECT id FROM t WHERE id = 1;".to_owned(),
            baseline_sql: "SELECT id FROM t WHERE id = 2;".to_owned(),
            ordered: false,
        };
        let err = verify_optimizer_equivalence(&mut db, &[bad_probe])
            .expect_err("diverging probe must fail");
        assert!(err.contains("injected_mismatch"), "err: {err}");
        assert!(err.contains("first divergence at row 0"), "err: {err}");
    }

    #[test]
    fn doublecheck_determinism_passes_and_catches_divergences() {
        let trace_a = vec![
            DoublecheckStepTrace {
                step: 0,
                outcome: "Ok".to_owned(),
            },
            DoublecheckStepTrace {
                step: 1,
                outcome: "Rows(2)".to_owned(),
            },
        ];
        let dump_a = vec!["1|alpha".to_owned(), "2|beta".to_owned()];

        verify_doublecheck_determinism(42, &trace_a, &trace_a, &dump_a, &dump_a)
            .expect("identical runs must pass");

        let mut trace_b = trace_a.clone();
        trace_b[1].outcome = "Rows(3)".to_owned();
        let step_err = verify_doublecheck_determinism(42, &trace_a, &trace_b, &dump_a, &dump_a)
            .expect_err("step outcome divergence must fail");
        assert!(step_err.contains("seed 42"), "err: {step_err}");
        assert!(step_err.contains("Rows(2)"), "err: {step_err}");
        assert!(step_err.contains("Rows(3)"), "err: {step_err}");

        let len_err = verify_doublecheck_determinism(42, &trace_a, &trace_a[..1], &dump_a, &dump_a)
            .expect_err("trace length mismatch must fail");
        assert!(len_err.contains("length mismatch"), "err: {len_err}");

        let dump_b = vec!["1|alpha".to_owned(), "2|gamma".to_owned()];
        let dump_err = verify_doublecheck_determinism(42, &trace_a, &trace_a, &dump_a, &dump_b)
            .expect_err("dump divergence must fail");
        assert!(dump_err.contains("row 1"), "err: {dump_err}");
        assert!(dump_err.contains("2|beta"), "err: {dump_err}");
        assert!(dump_err.contains("2|gamma"), "err: {dump_err}");
    }
}
