//! Milestone M2.5 — Lazy Column Projection, Streaming Aggregation & Differential Parity tests.

mod common;

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, EngineError, PageSize, Value};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDbDir {
    dir: PathBuf,
}

impl TempDbDir {
    fn new(label: &str) -> Self {
        let id = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_m25_{label}_{}_{}",
            std::process::id(),
            id
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp test dir");
        Self { dir }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
}

impl Drop for TempDbDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn run_sqlite_rows(db_path: &Path, sql: &str) -> Vec<Vec<String>> {
    let sqlite = common::resolve_sqlite3_bin();
    let mut cmd = Command::new(&sqlite);
    cmd.arg("-separator")
        .arg("|")
        .arg("-nullvalue")
        .arg("<NULL>")
        .arg(db_path)
        .arg(sql);

    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }

    let output = cmd.output().expect("sqlite3.exe should launch");
    assert!(
        output.status.success(),
        "sqlite3.exe failed on SQL:\n{sql}\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let raw = String::from_utf8(output.stdout)
        .expect("utf8")
        .replace("\r\n", "\n");
    raw.lines()
        .filter(|line| !line.is_empty())
        .map(|line| line.split('|').map(ToOwned::to_owned).collect())
        .collect()
}

fn value_to_sqlite_cmp_str(v: &Value) -> String {
    match v {
        Value::Null => "<NULL>".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => format!("{f}"),
        Value::Text(s) => s.clone(),
        Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
    }
}

fn assert_matches_sqlite_ordered(
    db: &mut Database<
        sqlite_core::__internal::DatabaseFile,
        sqlite_core::__internal::FileJournalStore,
    >,
    db_path: &Path,
    sql: &str,
) {
    let rust_rows = db.query(sql).expect("rust query").rows;
    let sqlite_rows = run_sqlite_rows(db_path, sql);
    assert_eq!(
        rust_rows.len(),
        sqlite_rows.len(),
        "row count mismatch for `{sql}`:\nrust={rust_rows:?}\nsqlite={sqlite_rows:?}"
    );
    for (r, s) in rust_rows.iter().zip(&sqlite_rows) {
        assert_eq!(r.len(), s.len(), "col count mismatch for `{sql}`");
        for (rv, sv) in r.iter().zip(s) {
            if let Value::Real(rf) = rv {
                let sf: f64 = sv.parse().expect("sqlite float");
                assert!(
                    (rf - sf).abs() <= 1e-9 * sf.abs().max(1.0),
                    "float mismatch for `{sql}`: rust={rf} sqlite={sf}"
                );
            } else {
                assert_eq!(
                    value_to_sqlite_cmp_str(rv),
                    *sv,
                    "value mismatch for `{sql}`: rust={rv:?} sqlite={sv:?}"
                );
            }
        }
    }
}

#[test]
fn m25_01_count_star_skips_record_decoding_and_overflow_pages() {
    let tmp = TempDbDir::new("count_star_overflow");
    let db_path = tmp.path("wide_overflow.db");
    let store = DatabaseFile::create(&db_path, PageSize::new(512).unwrap()).expect("create");
    let journal = FileJournalStore::for_database(&db_path);
    let mut db = Database::from_parts(store, journal, 512).expect("open");

    let big_a = "A".repeat(1200);
    let big_b = "B".repeat(1400);
    let mut script = String::from(
        "BEGIN;\nCREATE TABLE wide (id INTEGER PRIMARY KEY, flag INTEGER, big_a TEXT, big_b TEXT);\n",
    );
    for i in 1..=40 {
        let _ = writeln!(
            script,
            "INSERT INTO wide VALUES ({i}, {}, '{big_a}_{i}', '{big_b}_{i}');",
            i % 5
        );
    }
    script.push_str("COMMIT;\n");
    db.execute(&script).expect("seed wide rows");

    let (res, stats) = db
        .query_with_stats("SELECT COUNT(*) FROM wide;")
        .expect("COUNT(*)");
    assert_eq!(res.rows, vec![vec![Value::Integer(40)]]);
    assert_eq!(stats.rows_examined, 40);
    assert_eq!(
        stats.values_decoded, 0,
        "COUNT(*) must decode 0 column values"
    );
    assert_eq!(stats.owned_values_allocated, 0);
    assert_eq!(stats.rows_materialized, 0);
    assert_eq!(
        stats.overflow_pages_read, 0,
        "unfiltered COUNT(*) must not read overflow pages"
    );
}

#[test]
fn m25_02_lazy_projection_and_where_decode_only_required_columns() {
    let tmp = TempDbDir::new("lazy_proj");
    let db_path = tmp.path("lazy_proj.db");
    let store = DatabaseFile::create(&db_path, PageSize::new(512).unwrap()).expect("create");
    let journal = FileJournalStore::for_database(&db_path);
    let mut db = Database::from_parts(store, journal, 512).expect("open");

    let big_pad = "Z".repeat(900);
    let mut script = String::from(
        "BEGIN;\nCREATE TABLE wide (id INTEGER PRIMARY KEY, k INTEGER, big_mid TEXT, tag TEXT, big_tail TEXT);\n",
    );
    for i in 1..=30 {
        let _ = writeln!(
            script,
            "INSERT INTO wide VALUES ({i}, {}, '{big_pad}', 'tag_{i}', '{big_pad}');",
            i % 3
        );
    }
    script.push_str("COMMIT;\n");
    db.execute(&script).expect("seed");

    // Projecting rowid alias alone needs 0 record column decodes and 0 overflow page reads!
    let (id_res, id_stats) = db
        .query_with_stats("SELECT id FROM wide WHERE id >= 28 ORDER BY id;")
        .expect("rowid only");
    assert_eq!(
        id_res.rows,
        vec![
            vec![Value::Integer(28)],
            vec![Value::Integer(29)],
            vec![Value::Integer(30)],
        ]
    );
    assert_eq!(id_stats.values_decoded, 0);
    assert_eq!(id_stats.rows_materialized, 0);

    // Projecting one column `k` (index 1): overflow payload must NOT even decode cols 2, 3, 4.
    let (k_res, k_stats) = db
        .query_with_stats("SELECT k FROM wide;")
        .expect("single int column");
    assert_eq!(k_res.rows.len(), 30);
    assert_eq!(k_stats.values_decoded, 30);
    assert_eq!(k_stats.owned_values_allocated, 0);
    assert_eq!(k_stats.rows_materialized, 0);

    // WHERE on non-projected column `k`: only rows matching `k = 0` (10 of 30) decode `tag`!
    // Rejected 20 rows decode ONLY `k` (1 column); matching 10 rows decode `k` + `tag` (2 columns) = 40 total.
    let (f_res, f_stats) = db
        .query_with_stats("SELECT id, tag FROM wide WHERE k = 0;")
        .expect("filter before project");
    assert_eq!(f_res.rows.len(), 10);
    assert_eq!(f_stats.rows_examined, 30);
    assert_eq!(f_stats.values_decoded, 40);
    assert_eq!(f_stats.owned_values_allocated, 10);
    assert_eq!(f_stats.rows_materialized, 0);
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT id, tag FROM wide WHERE k = 0 ORDER BY id;",
    );
}

#[test]
fn m25_03_streaming_aggregates_nulls_overflow_and_coercion() {
    let tmp = TempDbDir::new("agg_edge");
    let db_path = tmp.path("agg_edge.db");
    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");

    db.execute(
        "BEGIN;\n\
        CREATE TABLE nums (id INTEGER PRIMARY KEY, cat TEXT, raw_val);\n\
        INSERT INTO nums VALUES (1, 'A', 10);\n\
        INSERT INTO nums VALUES (2, 'A', NULL);\n\
        INSERT INTO nums VALUES (3, 'A', ' 25 ');\n\
        INSERT INTO nums VALUES (4, 'B', 'not_a_number');\n\
        INSERT INTO nums VALUES (6, 'C', NULL);\n\
        COMMIT;",
    )
    .expect("seed");
    // Insert a genuine SQLite BLOB payload using the external SQLite 3.55.0 CLI.
    run_sqlite_rows(&db_path, "INSERT INTO nums VALUES (5, 'B', X'3939');");

    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT COUNT(*), COUNT(raw_val), SUM(raw_val), AVG(raw_val) FROM nums;",
    );
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT cat, COUNT(*), COUNT(raw_val), SUM(raw_val), AVG(raw_val), MIN(raw_val), MAX(raw_val) FROM nums GROUP BY cat ORDER BY cat;",
    );
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT COUNT(raw_val), SUM(raw_val), AVG(raw_val) FROM nums WHERE id = 6;",
    );

    // INTEGER SUM overflow must still raise execution overflow error cleanly.
    db.execute(
        "BEGIN;\nCREATE TABLE big (id INTEGER PRIMARY KEY, v INTEGER);\nINSERT INTO big VALUES (1, 9223372036854775807), (2, 1);\nCOMMIT;",
    )
    .expect("seed overflow");
    let err = db
        .query("SELECT SUM(v) FROM big;")
        .expect_err("SUM integer overflow must fail");
    assert!(matches!(err, EngineError::Execution(_)));
}

#[test]
fn m25_04_group_by_borrowed_probing_numeric_equiv_distinct_and_having() {
    let tmp = TempDbDir::new("gb_borrowed");
    let db_path = tmp.path("gb_borrowed.db");
    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");

    let mut script = String::from(
        "BEGIN;\nCREATE TABLE events (id INTEGER PRIMARY KEY, cat TEXT, metric, pad TEXT);\n",
    );
    for i in 1..=200 {
        let cat = format!("CAT_{:02}", i % 5);
        let metric = if i % 4 == 0 {
            "1.0".to_owned()
        } else if i % 4 == 1 {
            "1".to_owned()
        } else if i % 4 == 2 {
            "2.5".to_owned()
        } else {
            "NULL".to_owned()
        };
        let _ = writeln!(
            script,
            "INSERT INTO events VALUES ({i}, '{cat}', {metric}, 'unused_wide_text_{i:04}');"
        );
    }
    script.push_str("COMMIT;\n");
    db.execute(&script).expect("seed events");

    // 200 rows, 5 distinct TEXT categories -> borrowed probing should allocate owned group keys
    // ONLY on the 5 group misses (+ 5 projected category strings), NOT 200 times!
    let (res, stats) = db
        .query_with_stats(
            "SELECT cat, COUNT(*), COUNT(DISTINCT metric), SUM(metric) FROM events GROUP BY cat HAVING COUNT(*) = 40 ORDER BY cat;",
        )
        .expect("group by");
    assert_eq!(res.rows.len(), 5);
    assert_eq!(stats.rows_materialized, 0);
    assert!(
        stats.owned_values_allocated <= 15,
        "expected borrowed GROUP BY probing to allocate only on group misses, got {} allocations",
        stats.owned_values_allocated
    );
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT cat, COUNT(*), COUNT(DISTINCT metric), SUM(metric) FROM events GROUP BY cat HAVING COUNT(*) = 40 ORDER BY cat;",
    );

    // Numeric group key equivalence: 1 == 1.0 == -0.0 == 0!
    db.execute(
        "BEGIN;\nCREATE TABLE mix (id INTEGER PRIMARY KEY, k);\nINSERT INTO mix VALUES (1, 1), (2, 1.0), (3, -0.0), (4, 0);\nCOMMIT;",
    )
    .expect("seed mix");
    let mix_res = db
        .query("SELECT k, COUNT(*) FROM mix GROUP BY k ORDER BY k;")
        .expect("numeric mix group");
    assert_eq!(mix_res.rows.len(), 2);
    assert_eq!(mix_res.rows[0][1], Value::Integer(2));
    assert_eq!(mix_res.rows[1][1], Value::Integer(2));
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT k, COUNT(*) FROM mix GROUP BY k ORDER BY k;",
    );
}

#[test]
fn m25_05_collations_order_by_non_projected_left_join_and_overflow_differential() {
    let tmp = TempDbDir::new("collation_sort_join");
    let db_path = tmp.path("coll_join.db");
    let mut db = Database::create(&db_path, PageSize::new(512).unwrap()).expect("create");

    let ov_a = "Alpha_".repeat(120);
    let ov_b = "Beta_".repeat(120);
    db.execute(&format!(
        "BEGIN;\n\
        CREATE TABLE parents (id INTEGER PRIMARY KEY, name TEXT);\n\
        CREATE INDEX idx_name_nc ON parents(name COLLATE NOCASE);\n\
        CREATE INDEX idx_name_rt ON parents(name COLLATE RTRIM);\n\
        CREATE TABLE children (id INTEGER PRIMARY KEY, p_id INTEGER, rank_col INTEGER, body TEXT);\n\
        INSERT INTO parents VALUES (1, 'alpha'), (2, 'BETA  '), (3, 'Gamma');\n\
        INSERT INTO children VALUES (10, 1, 30, '{ov_a}'), (20, 2, 10, '{ov_b}'), (30, 1, 20, 'short');\n\
        COMMIT;",
    ))
    .expect("seed");

    // ORDER BY non-projected column `rank_col` over overflow table rows.
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT id, body FROM children WHERE rank_col >= 10 ORDER BY rank_col DESC;",
    );

    // ORDER BY projected alias + LIMIT/OFFSET streaming window.
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT id AS cid, body FROM children ORDER BY cid DESC LIMIT 2 OFFSET 1;",
    );

    // Streaming LIMIT without ORDER BY stops early.
    let (lim_res, lim_stats) = db
        .query_with_stats("SELECT id FROM children LIMIT 2;")
        .expect("early stop limit");
    assert_eq!(lim_res.rows.len(), 2);
    assert_eq!(lim_stats.rows_examined, 2);

    // LEFT JOIN & NOCASE / RTRIM parity against SQLite 3.55.0.
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT p.id, p.name, c.rank_col FROM parents p LEFT JOIN children c ON c.p_id = p.id ORDER BY p.id, c.rank_col;",
    );
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT id, name FROM parents WHERE name = 'ALPHA' ORDER BY id;",
    );
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT id, name FROM parents WHERE name = 'BETA' ORDER BY id;",
    );
    assert_matches_sqlite_ordered(
        &mut db,
        &db_path,
        "SELECT p_id, COUNT(*), MAX(body) FROM children GROUP BY p_id ORDER BY p_id;",
    );
}
