//! End-to-end integration tests for `v0.8.1` Milestone `N8.1` external spill execution:
//! - `ORDER BY` external merge sort spill
//! - `HashJoin` grace-hash spill (`INNER`, `LEFT`, `NULL`, `INT`/`REAL`, residual `ON`, skew)
//! - `GROUP BY` & `SELECT DISTINCT` external hash-partition spill
//! - `Window` external partition sort & multi-spec `row_id` re-alignment spill
//! - `PRAGMA temp_store` (`DEFAULT`, `FILE`, `MEMORY`) & `EngineError::MemoryLimitExceeded`
//! - Zero leaked spill files across normal completion, `LIMIT` / early `Rows` drop, errors, and `ROLLBACK`

#![forbid(unsafe_code)]
#![allow(missing_docs)]
#![allow(
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::cast_lossless
)]

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::{Database, EngineError, OpenOptions, QueryResult, TempStore};

const TIGHT_MEM_BYTES: usize = 16 * 1024;
const LARGE_MEM_BYTES: usize = 64 * 1024 * 1024;

struct TestPaths {
    db_path: PathBuf,
    spill_dir: PathBuf,
}

impl TestPaths {
    fn new(label: &str, journal_mode: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let pid = std::process::id();
        let base = std::env::temp_dir().join(format!(
            "sqlite_rs_n81_{label}_{journal_mode}_{pid}_{nanos}"
        ));
        let spill_dir = base.join("spill");
        std::fs::create_dir_all(&spill_dir).expect("create isolated spill dir");
        Self {
            db_path: base.join("test.db"),
            spill_dir,
        }
    }
}

impl Drop for TestPaths {
    fn drop(&mut self) {
        if let Some(parent) = self.db_path.parent() {
            let _ = std::fs::remove_dir_all(parent);
        }
    }
}

fn count_dir_files(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .expect("read spill dir")
        .filter_map(Result::ok)
        .count()
}

fn query_result<S, J>(db: &mut Database<S, J>, sql: &str) -> QueryResult
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    db.query(sql).expect("query should succeed")
}

fn assert_integrity_ok<S, J>(db: &mut Database<S, J>)
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    let qr = query_result(db, "PRAGMA integrity_check;");
    assert_eq!(qr.rows.len(), 1);
    assert_eq!(
        qr.rows[0][0],
        sqlite_core::Value::Text("ok".to_owned()),
        "PRAGMA integrity_check failed: {:?}",
        qr.rows
    );
}

fn open_pair(
    label: &str,
    journal_mode: &str,
    tight_mem: usize,
) -> (
    TestPaths,
    Database<sqlite_core::__internal::DatabaseFile, sqlite_core::__internal::FileJournalStore>,
    TestPaths,
    Database<sqlite_core::__internal::DatabaseFile, sqlite_core::__internal::FileJournalStore>,
) {
    let tight_paths = TestPaths::new(&format!("{label}_tight"), journal_mode);
    let mut tight_db = OpenOptions::new()
        .max_operator_memory(tight_mem)
        .temp_dir(&tight_paths.spill_dir)
        .open(&tight_paths.db_path)
        .expect("open tight db");
    tight_db
        .execute(&format!("PRAGMA journal_mode = {journal_mode};"))
        .expect("set journal mode on tight db");

    let ref_paths = TestPaths::new(&format!("{label}_ref"), journal_mode);
    let mut ref_db = OpenOptions::new()
        .max_operator_memory(LARGE_MEM_BYTES)
        .temp_dir(&ref_paths.spill_dir)
        .open(&ref_paths.db_path)
        .expect("open ref db");
    ref_db
        .execute(&format!("PRAGMA journal_mode = {journal_mode};"))
        .expect("set journal mode on ref db");

    (tight_paths, tight_db, ref_paths, ref_db)
}

fn populate_order_table<S, J>(db: &mut Database<S, J>, rows: usize)
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    db.execute(
        "CREATE TABLE t_ord (id INTEGER PRIMARY KEY, grp INTEGER, tag TEXT, val REAL, pad TEXT);",
    )
    .unwrap();
    let pad = "p".repeat(64);
    db.transaction(|tx| {
        for i in 0..rows {
            let id = i as i64;
            let grp = if i % 17 == 0 {
                "NULL".to_owned()
            } else {
                ((i * 37) % 100).to_string()
            };
            let tag = if i % 13 == 0 {
                "NULL".to_owned()
            } else if i % 2 == 0 {
                format!("'Tag_{:04}'", (rows - i) % 500)
            } else {
                format!("'tag_{:04}'", (rows - i) % 500)
            };
            let val = if i % 11 == 0 {
                "NULL".to_owned()
            } else {
                format!("{:.2}", ((i * 19) % 700) as f64 / 3.0)
            };
            tx.execute(&format!(
                "INSERT INTO t_ord VALUES ({id}, {grp}, {tag}, {val}, '{pad}');"
            ))?;
        }
        Ok::<_, EngineError>(())
    })
    .unwrap();
}

#[test]
fn order_by_spill_parity_delete_and_wal() {
    for mode in ["DELETE", "WAL"] {
        let (tight_paths, mut tight_db, _ref_paths, mut ref_db) =
            open_pair("order_by", mode, TIGHT_MEM_BYTES);

        populate_order_table(&mut tight_db, 3_200);
        populate_order_table(&mut ref_db, 3_200);

        let queries = [
            "SELECT id, grp, tag, val, pad FROM t_ord ORDER BY grp ASC NULLS LAST, tag COLLATE NOCASE DESC NULLS FIRST, val DESC, id ASC;",
            "SELECT id, grp, tag, val FROM t_ord ORDER BY tag COLLATE NOCASE ASC NULLS FIRST, grp DESC NULLS LAST, id ASC LIMIT 250 OFFSET 100;",
        ];

        for sql in queries {
            let expected = query_result(&mut ref_db, sql);
            assert_eq!(ref_db.last_execution_stats().spill_files_created, 0);

            let actual = query_result(&mut tight_db, sql);
            assert!(
                tight_db.last_execution_stats().spill_files_created > 0,
                "expected spill for `{sql}` in {mode} mode"
            );
            assert_eq!(actual.columns, expected.columns);
            assert_eq!(
                actual.rows, expected.rows,
                "row mismatch for `{sql}` in {mode}"
            );
            assert_eq!(
                count_dir_files(&tight_paths.spill_dir),
                0,
                "leaked spill files after `{sql}`"
            );
        }

        assert_integrity_ok(&mut tight_db);
    }
}

fn populate_join_tables<S, J>(db: &mut Database<S, J>)
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    db.execute("CREATE TABLE j_left (id INTEGER PRIMARY KEY, k, payload TEXT, extra INTEGER);")
        .unwrap();
    db.execute("CREATE TABLE j_right (id INTEGER PRIMARY KEY, k, payload TEXT, extra INTEGER);")
        .unwrap();
    let pad = "j".repeat(60);
    db.transaction(|tx| {
        for i in 0..2_000 {
            // Mix NULLs, INT, REAL (1 == 1.0), and skewed key 42.
            let k = if i % 15 == 0 {
                "NULL".to_owned()
            } else if i % 5 == 0 {
                "42".to_owned()
            } else if i % 2 == 0 {
                format!("{}", i % 300)
            } else {
                format!("{:.1}", (i % 300) as f64)
            };
            tx.execute(&format!(
                "INSERT INTO j_left VALUES ({i}, {k}, 'L_{i}_{pad}', {});",
                i % 20
            ))?;
        }
        for i in 0..1_200 {
            let k = if i % 12 == 0 {
                "NULL".to_owned()
            } else if i % 7 == 0 {
                "42.0".to_owned()
            } else if i % 2 == 0 {
                format!("{:.1}", (i % 350) as f64)
            } else {
                format!("{}", i % 350)
            };
            tx.execute(&format!(
                "INSERT INTO j_right VALUES ({i}, {k}, 'R_{i}_{pad}', {});",
                i % 15
            ))?;
        }
        Ok::<_, EngineError>(())
    })
    .unwrap();
}

#[test]
fn hash_join_spill_parity_delete_and_wal() {
    for mode in ["DELETE", "WAL"] {
        let (tight_paths, mut tight_db, _ref_paths, mut ref_db) =
            open_pair("hash_join", mode, TIGHT_MEM_BYTES);

        populate_join_tables(&mut tight_db);
        populate_join_tables(&mut ref_db);

        let queries = [
            "SELECT l.id, r.id, l.k, l.extra + r.extra AS sum_ex
             FROM j_left l
             INNER JOIN j_right r ON l.k = r.k AND l.extra + r.extra > 18
             ORDER BY l.id, r.id;",
            "SELECT l.id, r.id, l.k, r.payload
             FROM j_left l
             LEFT JOIN j_right r ON l.k = r.k AND r.extra < 5
             ORDER BY l.id, r.id;",
        ];

        for sql in queries {
            let expected = query_result(&mut ref_db, sql);
            assert_eq!(ref_db.last_execution_stats().spill_files_created, 0);

            let actual = query_result(&mut tight_db, sql);
            assert!(
                tight_db.last_execution_stats().spill_files_created > 0,
                "expected spill for `{sql}` in {mode} mode"
            );
            assert_eq!(actual.columns, expected.columns);
            assert_eq!(actual.rows, expected.rows, "join mismatch in {mode}");
            assert_eq!(count_dir_files(&tight_paths.spill_dir), 0);
        }

        assert_integrity_ok(&mut tight_db);
    }
}

fn populate_group_table<S, J>(db: &mut Database<S, J>)
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    db.execute("CREATE TABLE t_grp (id INTEGER PRIMARY KEY, g, sub_k INTEGER, v REAL, tag TEXT);")
        .unwrap();
    let pad = "g".repeat(48);
    db.transaction(|tx| {
        for i in 0..5_000 {
            // 2,200+ distinct groups including NULL and INT/REAL equivalents.
            let g = if i % 100 == 0 {
                "NULL".to_owned()
            } else if i % 2 == 0 {
                format!("{}", i % 2_200)
            } else {
                format!("{:.1}", (i % 2_200) as f64)
            };
            let sub_k = i % 7;
            let v = (i % 50) as f64 * 1.5;
            tx.execute(&format!(
                "INSERT INTO t_grp VALUES ({i}, {g}, {sub_k}, {v:.2}, 't{}_{pad}');",
                i % 11
            ))?;
        }
        Ok::<_, EngineError>(())
    })
    .unwrap();
}

#[test]
fn group_by_and_distinct_spill_parity_delete_and_wal() {
    for mode in ["DELETE", "WAL"] {
        let (tight_paths, mut tight_db, _ref_paths, mut ref_db) =
            open_pair("group_distinct", mode, TIGHT_MEM_BYTES);

        populate_group_table(&mut tight_db);
        populate_group_table(&mut ref_db);

        let group_sql = "SELECT g,
                COUNT(*) AS cnt,
                SUM(v) AS total_v,
                AVG(v) AS avg_v,
                MIN(v) AS min_v,
                MAX(v) AS max_v,
                GROUP_CONCAT(sub_k, ',') AS subs,
                COUNT(*) FILTER (WHERE sub_k > 2) AS filtered_cnt,
                COUNT(DISTINCT sub_k) AS dist_subs
            FROM t_grp
            GROUP BY g
            HAVING COUNT(*) >= 2
            ORDER BY g ASC NULLS FIRST;";

        let expected = query_result(&mut ref_db, group_sql);
        assert_eq!(ref_db.last_execution_stats().spill_files_created, 0);

        let actual = query_result(&mut tight_db, group_sql);
        assert!(
            tight_db.last_execution_stats().spill_files_created > 0,
            "expected GROUP BY spill in {mode}"
        );
        assert_eq!(actual.columns, expected.columns);
        assert_eq!(actual.rows, expected.rows, "GROUP BY mismatch in {mode}");
        assert_eq!(count_dir_files(&tight_paths.spill_dir), 0);

        let distinct_sql = "SELECT DISTINCT g, sub_k, tag FROM t_grp ORDER BY g ASC NULLS FIRST, sub_k ASC, tag ASC;";
        let expected_d = query_result(&mut ref_db, distinct_sql);
        let actual_d = query_result(&mut tight_db, distinct_sql);
        assert!(
            tight_db.last_execution_stats().spill_files_created > 0,
            "expected DISTINCT spill in {mode}"
        );
        assert_eq!(actual_d.columns, expected_d.columns);
        assert_eq!(
            actual_d.rows, expected_d.rows,
            "DISTINCT mismatch in {mode}"
        );
        assert_eq!(count_dir_files(&tight_paths.spill_dir), 0);

        assert_integrity_ok(&mut tight_db);
    }
}

fn populate_window_table<S, J>(db: &mut Database<S, J>)
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    db.execute("CREATE TABLE t_win (id INTEGER PRIMARY KEY, dept, ord_a INTEGER, ord_b INTEGER, amt REAL, pad TEXT);")
        .unwrap();
    let pad = "w".repeat(48);
    db.transaction(|tx| {
        for i in 0..2_200 {
            let dept = if i % 40 == 0 {
                "NULL".to_owned()
            } else if i % 2 == 0 {
                format!("{}", i % 25)
            } else {
                format!("{:.1}", (i % 25) as f64)
            };
            let ord_a = (i * 7) % 150;
            let ord_b = 2_200 - i;
            let amt = ((i % 30) + 1) as f64 * 2.5;
            tx.execute(&format!(
                "INSERT INTO t_win VALUES ({i}, {dept}, {ord_a}, {ord_b}, {amt:.2}, '{pad}');"
            ))?;
        }
        Ok::<_, EngineError>(())
    })
    .unwrap();
}

#[test]
fn window_spill_parity_delete_and_wal() {
    for mode in ["DELETE", "WAL"] {
        let (tight_paths, mut tight_db, _ref_paths, mut ref_db) =
            open_pair("window", mode, TIGHT_MEM_BYTES);

        populate_window_table(&mut tight_db);
        populate_window_table(&mut ref_db);

        let win_sql = "SELECT id,
                ROW_NUMBER() OVER (PARTITION BY dept ORDER BY ord_a ASC, id ASC) AS rn,
                LAG(amt, 1, -1.0) OVER (PARTITION BY dept ORDER BY ord_a ASC, id ASC) AS prev_amt,
                LEAD(amt, 1, -2.0) OVER (PARTITION BY dept ORDER BY ord_b DESC, id ASC) AS next_amt,
                SUM(amt) OVER (PARTITION BY dept ORDER BY ord_a ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sum_rows,
                SUM(amt) OVER (PARTITION BY dept ORDER BY ord_a ASC RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) AS sum_range,
                SUM(amt) OVER (PARTITION BY dept ORDER BY ord_a ASC GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sum_groups
            FROM t_win
            ORDER BY id ASC;";

        let expected = query_result(&mut ref_db, win_sql);
        assert_eq!(ref_db.last_execution_stats().spill_files_created, 0);

        let actual = query_result(&mut tight_db, win_sql);
        assert!(
            tight_db.last_execution_stats().spill_files_created > 0,
            "expected Window spill in {mode}"
        );
        assert_eq!(actual.columns, expected.columns);
        assert_eq!(actual.rows, expected.rows, "Window mismatch in {mode}");
        assert_eq!(count_dir_files(&tight_paths.spill_dir), 0);

        assert_integrity_ok(&mut tight_db);
    }
}

#[test]
fn pragma_temp_store_parity_and_memory_limit_health() {
    let paths = TestPaths::new("temp_store", "WAL");
    let mut db = OpenOptions::new()
        .max_operator_memory(TIGHT_MEM_BYTES)
        .temp_dir(&paths.spill_dir)
        .open(&paths.db_path)
        .unwrap();
    db.execute("PRAGMA journal_mode = WAL;").unwrap();
    populate_order_table(&mut db, 2_000);

    // Default (0) on disk-backed DB allows spilling.
    let ts_default = query_result(&mut db, "PRAGMA temp_store;");
    assert_eq!(ts_default.rows[0][0], sqlite_core::Value::Integer(0));
    let _ = query_result(&mut db, "SELECT id FROM t_ord ORDER BY tag DESC, id ASC;");
    assert!(db.last_execution_stats().spill_files_created > 0);
    assert_eq!(count_dir_files(&paths.spill_dir), 0);

    // PRAGMA temp_store = MEMORY (2) disallows spilling -> MemoryLimitExceeded, DB stays healthy.
    db.execute("PRAGMA temp_store = MEMORY;").unwrap();
    let ts_mem = query_result(&mut db, "PRAGMA temp_store;");
    assert_eq!(ts_mem.rows[0][0], sqlite_core::Value::Integer(2));

    let err = db
        .execute("SELECT id, pad FROM t_ord ORDER BY tag DESC, id ASC;")
        .unwrap_err();
    assert!(
        matches!(err, EngineError::MemoryLimitExceeded { .. }),
        "expected MemoryLimitExceeded, got {err:?}"
    );
    assert_eq!(count_dir_files(&paths.spill_dir), 0);

    // DB remains healthy after MemoryLimitExceeded.
    let small = query_result(&mut db, "SELECT COUNT(*) FROM t_ord;");
    assert_eq!(small.rows[0][0], sqlite_core::Value::Integer(2_000));
    assert_integrity_ok(&mut db);

    // PRAGMA temp_store = FILE (1) re-enables spilling.
    db.execute("PRAGMA temp_store = FILE;").unwrap();
    let ts_file = query_result(&mut db, "PRAGMA temp_store;");
    assert_eq!(ts_file.rows[0][0], sqlite_core::Value::Integer(1));
    let _ = query_result(
        &mut db,
        "SELECT id, pad FROM t_ord ORDER BY tag DESC, id ASC;",
    );
    assert!(db.last_execution_stats().spill_files_created > 0);
    assert_eq!(count_dir_files(&paths.spill_dir), 0);

    // `:memory:` DB with Default temp_store stays in memory (fails under tight budget),
    // while `PRAGMA temp_store = FILE` enables spilling.
    let mut mem_db = Database::open_in_memory().unwrap();
    mem_db.set_max_operator_memory(TIGHT_MEM_BYTES);
    populate_order_table(&mut mem_db, 1_500);
    let mem_err = mem_db
        .execute("SELECT id, pad FROM t_ord ORDER BY tag DESC, id ASC;")
        .unwrap_err();
    assert!(matches!(mem_err, EngineError::MemoryLimitExceeded { .. }));

    mem_db.execute("PRAGMA temp_store = FILE;").unwrap();
    let res = query_result(
        &mut mem_db,
        "SELECT id, pad FROM t_ord ORDER BY tag DESC, id ASC;",
    );
    assert_eq!(res.rows.len(), 1_500);
    assert!(mem_db.last_execution_stats().spill_files_created > 0);
}

#[test]
fn spill_dir_zero_leaks_on_early_exit_error_and_rollback() {
    let paths = TestPaths::new("leaks", "WAL");
    let mut db = OpenOptions::new()
        .max_operator_memory(TIGHT_MEM_BYTES)
        .temp_store(TempStore::File)
        .temp_dir(&paths.spill_dir)
        .open(&paths.db_path)
        .unwrap();
    db.execute("PRAGMA journal_mode = WAL;").unwrap();
    populate_order_table(&mut db, 2_500);

    // 1. LIMIT early exit (K=300 exceeds 16 KiB so external merge sort triggers).
    let limit_qr = query_result(
        &mut db,
        "SELECT id, pad FROM t_ord ORDER BY tag DESC, id ASC LIMIT 300;",
    );
    assert_eq!(limit_qr.rows.len(), 300);
    assert!(db.last_execution_stats().spill_files_created > 0);
    assert_eq!(count_dir_files(&paths.spill_dir), 0);

    // 2. Early drop of streaming `Rows` cursor.
    {
        let mut rows = db
            .query_rows("SELECT id, pad FROM t_ord ORDER BY tag DESC, id ASC;", ())
            .unwrap();
        let first = rows.next_row().unwrap();
        assert!(first.is_some());
    }
    assert_eq!(count_dir_files(&paths.spill_dir), 0);

    // 3. Query error under `max_temp_spill_bytes` limit.
    let cap_paths = TestPaths::new("cap_err", "DELETE");
    let mut cap_db = OpenOptions::new()
        .max_operator_memory(TIGHT_MEM_BYTES)
        .max_temp_spill_bytes(4 * 1024)
        .temp_dir(&cap_paths.spill_dir)
        .open(&cap_paths.db_path)
        .unwrap();
    populate_order_table(&mut cap_db, 2_000);
    let cap_err = cap_db
        .execute("SELECT id, pad FROM t_ord ORDER BY tag DESC, id ASC;")
        .unwrap_err();
    assert!(matches!(cap_err, EngineError::Execution(_)));
    assert_eq!(count_dir_files(&cap_paths.spill_dir), 0);
    assert_integrity_ok(&mut cap_db);

    // 4. Transaction rollback after spilled query.
    let spill_count = db
        .execute(
            "BEGIN;
             INSERT INTO t_ord VALUES (999999, 1, 'rollback', 1.0, 'pad');
             SELECT id, pad FROM t_ord ORDER BY tag DESC, id ASC;
             ROLLBACK;",
        )
        .unwrap();
    assert_ne!(spill_count.len(), 0);
    assert!(db.last_execution_stats().spill_files_created > 0);
    assert_eq!(count_dir_files(&paths.spill_dir), 0);

    assert_integrity_ok(&mut db);
}
