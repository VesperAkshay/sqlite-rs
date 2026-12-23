//! End-to-end integration, crash-recovery, and cursor stress tests for Milestone `N8.2`:
//! 1. Tight `max_dirty_pages(32)` spill + commit (`DELETE` & `WAL`)
//! 2. >16 MiB single transaction under default `max_dirty_pages` (`DELETE` & `WAL`)
//! 3. Rollback, `SAVEPOINT`, and `statement_undo` atomicity across spill (`DELETE` & `WAL`)
//! 4. Mid-transaction crash-recovery & WAL reader snapshot isolation (`DELETE` & `WAL`)
//! 5. Persistent write cursors stress & parity (`DELETE` & `WAL`)

#![forbid(unsafe_code)]
#![allow(missing_docs)]
#![allow(clippy::cast_possible_wrap, clippy::cast_lossless)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::{Database, EngineError, OpenOptions, QueryResult, Value};

struct TestDir {
    root: PathBuf,
}

impl TestDir {
    fn new(label: &str, mode: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let pid = std::process::id();
        let root = std::env::temp_dir().join(format!("sqlite_rs_n82_{label}_{mode}_{pid}_{nanos}"));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create isolated test dir");
        Self { root }
    }

    fn db_path(&self) -> PathBuf {
        self.root.join("test.db")
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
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
        Value::Text("ok".to_owned()),
        "PRAGMA integrity_check failed: {:?}",
        qr.rows
    );
}

fn try_assert_sqlite3_integrity_ok(db_path: &Path) {
    let bin = common::resolve_sqlite3_bin();
    if !bin.is_file() {
        return;
    }
    let Ok(out) = Command::new(&bin)
        .arg(db_path)
        .arg("-batch")
        .arg("-noheader")
        .arg("PRAGMA integrity_check;")
        .output()
    else {
        // External sqlite3 binary may not be executable in this sandbox (e.g. .exe on Linux).
        return;
    };
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if stderr.contains("UtilConnectUnix") || stderr.contains("WSL") {
            return;
        }
        panic!("external sqlite3 integrity_check failed: {stderr}");
    }
    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    assert_eq!(
        stdout, "ok",
        "external sqlite3 integrity_check mismatch: {stdout}"
    );
}

fn open_with_mode(
    db_path: &Path,
    mode: &str,
    max_dirty_pages: Option<usize>,
) -> Database<sqlite_core::__internal::DatabaseFile, sqlite_core::__internal::FileJournalStore> {
    let mut opts = OpenOptions::new();
    if let Some(limit) = max_dirty_pages {
        opts = opts.max_dirty_pages(limit);
    }
    let mut db = opts.open(db_path).expect("open database");
    db.execute(&format!("PRAGMA journal_mode = {mode};"))
        .expect("set journal_mode");
    db
}

fn make_payload(id: i64, total_len: usize) -> String {
    let prefix = format!("r{id:06}_");
    let pad_len = total_len.saturating_sub(prefix.len());
    format!("{prefix}{}", "x".repeat(pad_len))
}

#[test]
fn tight_max_dirty_pages_spill_and_commit_delete_and_wal() {
    const ROW_COUNT: i64 = 2_048;
    const PAYLOAD_LEN: usize = 2_048;

    for mode in ["DELETE", "WAL"] {
        let dir = TestDir::new("tight_spill", mode);
        let db_path = dir.db_path();
        let mut db = open_with_mode(&db_path, mode, Some(32));

        db.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, grp INTEGER, payload TEXT);")
            .expect("create t1");

        db.transaction(|tx| -> Result<(), EngineError> {
            let mut stmt = tx.prepare("INSERT INTO t1 VALUES (?1, ?2, ?3);")?;
            for i in 1..=ROW_COUNT {
                let grp = (i * 13) % 97;
                let payload = make_payload(i, PAYLOAD_LEN);
                stmt.bind(1, i)?;
                stmt.bind(2, grp)?;
                stmt.bind(3, payload.as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("commit tight-spill transaction");

        let spill_stats = db.last_dirty_page_spill_stats();
        assert!(
            spill_stats.dirty_pages_spilled > 0,
            "expected dirty_pages_spilled > 0 in {mode} mode, got {spill_stats:?}"
        );

        let qr = query_result(
            &mut db,
            "SELECT COUNT(*), MIN(id), MAX(id), SUM(grp), SUM(length(payload)) FROM t1;",
        );
        let expected_grp_sum: i64 = (1..=ROW_COUNT).map(|i| (i * 13) % 97).sum();
        assert_eq!(
            qr.rows[0],
            vec![
                Value::Integer(ROW_COUNT),
                Value::Integer(1),
                Value::Integer(ROW_COUNT),
                Value::Integer(expected_grp_sum),
                Value::Integer(ROW_COUNT * PAYLOAD_LEN as i64),
            ],
            "aggregate mismatch in {mode} mode"
        );

        let spot: String = db
            .query_row("SELECT payload FROM t1 WHERE id = 1234;", (), |r| r.get(0))
            .expect("spot check");
        assert_eq!(spot, make_payload(1234, PAYLOAD_LEN));

        assert_integrity_ok(&mut db);
        if mode == "WAL" {
            db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("wal_checkpoint");
        }
        drop(db);
        try_assert_sqlite3_integrity_ok(&db_path);
    }
}

#[test]
fn over_16mib_single_transaction_default_limit_delete_and_wal() {
    // 5,000 rows * 3,800 bytes ~= 19 MiB (>4,800 dirty 4 KiB pages, >4,096-page ceiling).
    const ROW_COUNT: i64 = 5_000;
    const PAYLOAD_LEN: usize = 3_800;

    for mode in ["DELETE", "WAL"] {
        let dir = TestDir::new("over_16mib", mode);
        let db_path = dir.db_path();
        let mut db = open_with_mode(&db_path, mode, None);

        db.execute("CREATE TABLE big_tx (id INTEGER PRIMARY KEY, chk INTEGER, payload TEXT);")
            .expect("create big_tx");

        db.transaction(|tx| -> Result<(), EngineError> {
            let mut stmt = tx.prepare("INSERT INTO big_tx VALUES (?1, ?2, ?3);")?;
            for i in 1..=ROW_COUNT {
                let chk = (i * 31 + 7) % 10_007;
                let payload = make_payload(i, PAYLOAD_LEN);
                stmt.bind(1, i)?;
                stmt.bind(2, chk)?;
                stmt.bind(3, payload.as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("commit >16 MiB transaction");

        let spill_stats = db.last_dirty_page_spill_stats();
        assert!(
            spill_stats.dirty_pages_spilled > 0,
            "expected dirty_pages_spilled > 0 for >16 MiB tx in {mode} mode, got {spill_stats:?}"
        );

        let expected_chk_sum: i64 = (1..=ROW_COUNT).map(|i| (i * 31 + 7) % 10_007).sum();
        let qr = query_result(
            &mut db,
            "SELECT COUNT(*), SUM(chk), SUM(length(payload)) FROM big_tx;",
        );
        assert_eq!(
            qr.rows[0],
            vec![
                Value::Integer(ROW_COUNT),
                Value::Integer(expected_chk_sum),
                Value::Integer(ROW_COUNT * PAYLOAD_LEN as i64),
            ],
            "checksum mismatch in {mode} mode"
        );

        assert_integrity_ok(&mut db);
        if mode == "WAL" {
            db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("wal_checkpoint");
        }
        drop(db);
        try_assert_sqlite3_integrity_ok(&db_path);
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn rollback_savepoint_and_statement_undo_across_spill_delete_and_wal() {
    const PAYLOAD_LEN: usize = 2_048;

    for mode in ["DELETE", "WAL"] {
        let dir = TestDir::new("undo_spill", mode);
        let db_path = dir.db_path();
        let mut db = open_with_mode(&db_path, mode, Some(32));

        db.execute("CREATE TABLE t_main (id INTEGER PRIMARY KEY, tag TEXT, payload TEXT);")
            .expect("create t_main");

        // Seed 10 committed rows.
        db.transaction(|tx| -> Result<(), EngineError> {
            let mut stmt = tx.prepare("INSERT INTO t_main VALUES (?1, 'seed', ?2);")?;
            for i in 1..=10_i64 {
                stmt.bind(1, i)?;
                stmt.bind(2, make_payload(i, 64).as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("seed t_main");

        // 3a. Spill 200+ dirty pages then ROLLBACK.
        let rb_res: Result<(), EngineError> = db.transaction(|tx| {
            let mut stmt = tx.prepare("INSERT INTO t_main VALUES (?1, 'rb', ?2);")?;
            for i in 1_001..=1_450_i64 {
                stmt.bind(1, i)?;
                stmt.bind(2, make_payload(i, PAYLOAD_LEN).as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Err(EngineError::Execution("intentional rollback".to_owned()))
        });
        assert!(rb_res.is_err());
        let count_after_rb: i64 = db
            .query_row("SELECT COUNT(*) FROM t_main;", (), |r| r.get(0))
            .expect("count after rb");
        assert_eq!(count_after_rb, 10, "rollback leaked rows in {mode}");
        assert_integrity_ok(&mut db);

        // 3b. Spill 100+ pages -> SAVEPOINT s1 -> spill 150+ pages -> ROLLBACK TO s1 -> spill 100+ pages -> COMMIT.
        db.transaction(|tx| -> Result<(), EngineError> {
            let mut stmt = tx.prepare("INSERT INTO t_main VALUES (?1, ?2, ?3);")?;
            for i in 2_001..=2_240_i64 {
                stmt.bind(1, i)?;
                stmt.bind(2, "pre_s1")?;
                stmt.bind(3, make_payload(i, PAYLOAD_LEN).as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }

            tx.execute("SAVEPOINT s1;")?;
            for i in 3_001..=3_320_i64 {
                stmt.bind(1, i)?;
                stmt.bind(2, "in_s1")?;
                stmt.bind(3, make_payload(i, PAYLOAD_LEN).as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }

            tx.execute("ROLLBACK TO s1;")?;
            tx.execute("RELEASE s1;")?;

            for i in 4_001..=4_240_i64 {
                stmt.bind(1, i)?;
                stmt.bind(2, "post_s1")?;
                stmt.bind(3, make_payload(i, PAYLOAD_LEN).as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("savepoint tx commit");

        let counts = query_result(
            &mut db,
            "SELECT tag, COUNT(*) FROM t_main GROUP BY tag ORDER BY tag;",
        );
        assert_eq!(
            counts.rows,
            vec![
                vec![Value::Text("post_s1".to_owned()), Value::Integer(240)],
                vec![Value::Text("pre_s1".to_owned()), Value::Integer(240)],
                vec![Value::Text("seed".to_owned()), Value::Integer(10)],
            ],
            "savepoint rollback mismatch in {mode}"
        );
        assert_integrity_ok(&mut db);

        // 3c. Single INSERT INTO ... SELECT ... spilling 100+ pages mid-statement and hitting UNIQUE / RAISE(ABORT).
        db.execute("CREATE TABLE t_src (id INTEGER PRIMARY KEY, u INTEGER, payload TEXT);")
            .expect("create t_src");
        db.execute(
            "CREATE TABLE t_dst (
                id INTEGER PRIMARY KEY,
                u INTEGER UNIQUE,
                payload TEXT CHECK(length(payload) > 5)
            );",
        )
        .expect("create t_dst");
        db.execute(
            "CREATE TRIGGER trg_dst_abort BEFORE INSERT ON t_dst
             WHEN NEW.id < 0
             BEGIN
                 SELECT RAISE(ABORT, 'negative id aborted');
             END;",
        )
        .expect("create trigger");
        db.execute("INSERT INTO t_dst VALUES (1, 999, 'seed_ok');")
            .expect("seed t_dst");

        db.transaction(|tx| -> Result<(), EngineError> {
            let mut stmt = tx.prepare("INSERT INTO t_src VALUES (?1, ?2, ?3);")?;
            for i in 1..=250_i64 {
                let u = if i == 250 { 999 } else { 10_000 + i };
                stmt.bind(1, i)?;
                stmt.bind(2, u)?;
                stmt.bind(3, make_payload(i, PAYLOAD_LEN).as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("populate t_src");

        db.transaction(|tx| -> Result<(), EngineError> {
            tx.execute("INSERT INTO t_dst VALUES (2, 2, 'kept_in_tx');")?;
            let err_unique =
                tx.execute("INSERT INTO t_dst SELECT id + 100, u, payload FROM t_src;");
            assert!(
                err_unique.is_err(),
                "expected UNIQUE abort mid-statement in {mode}"
            );

            let err_trigger = tx.execute(
                "INSERT INTO t_dst SELECT CASE WHEN id = 250 THEN -1 ELSE id + 1000 END, u + 50000, payload FROM t_src;",
            );
            assert!(
                err_trigger.is_err(),
                "expected RAISE(ABORT) mid-statement in {mode}"
            );
            Ok(())
        })
        .expect("statement_undo tx commit");

        let dst_rows = query_result(&mut db, "SELECT id, u, payload FROM t_dst ORDER BY id;");
        assert_eq!(
            dst_rows.rows,
            vec![
                vec![
                    Value::Integer(1),
                    Value::Integer(999),
                    Value::Text("seed_ok".to_owned()),
                ],
                vec![
                    Value::Integer(2),
                    Value::Integer(2),
                    Value::Text("kept_in_tx".to_owned()),
                ],
            ],
            "statement_undo leaked partial rows in {mode}"
        );

        assert_integrity_ok(&mut db);
        if mode == "WAL" {
            db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("wal_checkpoint");
        }
        drop(db);
        try_assert_sqlite3_integrity_ok(&db_path);
    }
}

#[test]
fn crash_recovery_after_spill_and_wal_reader_snapshot_isolation() {
    const SEED_ROWS: i64 = 50;
    const SPILL_ROWS: i64 = 260;
    const PAYLOAD_LEN: usize = 2_048;

    if let (Ok(child_db), Ok(child_mode)) = (
        std::env::var("SQLITE_N82_CRASH_CHILD_DB"),
        std::env::var("SQLITE_N82_CRASH_CHILD_MODE"),
    ) {
        let db_path = PathBuf::from(child_db);
        let mut db = open_with_mode(&db_path, &child_mode, Some(32));
        db.execute("CREATE TABLE t_crash (id INTEGER PRIMARY KEY, payload TEXT);")
            .expect("create t_crash");

        db.transaction(|tx| -> Result<(), EngineError> {
            let mut stmt = tx.prepare("INSERT INTO t_crash VALUES (?1, ?2);")?;
            for i in 1..=SEED_ROWS {
                stmt.bind(1, i)?;
                stmt.bind(2, make_payload(i, 128).as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("seed t_crash");

        let _ = db.transaction(|tx| -> Result<(), EngineError> {
            let mut stmt = tx.prepare("INSERT INTO t_crash VALUES (?1, ?2);")?;
            for i in 1_001..=(1_000 + SPILL_ROWS) {
                stmt.bind(1, i)?;
                stmt.bind(2, make_payload(i, PAYLOAD_LEN).as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }

            if child_mode == "WAL" {
                // Verify a concurrent reader does NOT see uncommitted spilled WAL frames.
                let mut reader = Database::open(&db_path)?;
                let (cnt, max_id): (i64, i64) =
                    reader.query_row("SELECT COUNT(*), MAX(id) FROM t_crash;", (), |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })?;
                assert_eq!(cnt, SEED_ROWS, "WAL reader saw uncommitted spilled rows");
                assert_eq!(max_id, SEED_ROWS, "WAL reader saw uncommitted max id");
            }

            let sidecar_suffix = if child_mode == "DELETE" {
                "-journal"
            } else {
                "-wal"
            };
            let sidecar_src = PathBuf::from(format!("{}{}", db_path.display(), sidecar_suffix));
            assert!(
                sidecar_src.exists(),
                "expected {sidecar_suffix} sidecar to exist after spilling in {child_mode} mode"
            );

            // Simulate abrupt process crash before commit or rollback, leaving hot sidecar on disk.
            std::process::exit(99);
        });
        unreachable!("crash child must exit before returning from transaction");
    }

    let exe = std::env::current_exe().expect("current_exe");
    for mode in ["DELETE", "WAL"] {
        let dir = TestDir::new("crash_recovery", mode);
        let db_path = dir.db_path();

        let status = Command::new(&exe)
            .arg("--exact")
            .arg("crash_recovery_after_spill_and_wal_reader_snapshot_isolation")
            .arg("--nocapture")
            .env("SQLITE_N82_CRASH_CHILD_DB", &db_path)
            .env("SQLITE_N82_CRASH_CHILD_MODE", mode)
            .status()
            .expect("spawn crash child");
        assert_eq!(
            status.code(),
            Some(99),
            "crash child should exit with simulated crash code 99 in {mode} mode"
        );

        // Open the crashed database and verify recovery restores exact pre-tx state.
        let mut recovered = Database::open(&db_path).expect("open crashed db");
        let (cnt, min_id, max_id): (i64, i64, i64) = recovered
            .query_row("SELECT COUNT(*), MIN(id), MAX(id) FROM t_crash;", (), |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .expect("query recovered state");
        assert_eq!(
            cnt, SEED_ROWS,
            "crash recovery row count mismatch in {mode}"
        );
        assert_eq!(min_id, 1);
        assert_eq!(max_id, SEED_ROWS);

        if mode == "WAL" {
            recovered
                .execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("checkpoint recovered wal");
        }
        assert_integrity_ok(&mut recovered);
        drop(recovered);
        try_assert_sqlite3_integrity_ok(&db_path);
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn persistent_write_cursors_stress_and_parity_delete_and_wal() {
    for mode in ["DELETE", "WAL"] {
        let dir = TestDir::new("write_cursors", mode);
        let db_path = dir.db_path();
        let mut db = open_with_mode(&db_path, mode, Some(64));

        // 5a. Rich schema: STRICT + GENERATED (STORED & VIRTUAL) + expression index + triggers + overflow.
        db.execute(
            "CREATE TABLE t_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ref_id INTEGER NOT NULL,
                op TEXT NOT NULL
            );",
        )
        .expect("create t_audit");
        db.execute(
            "CREATE TABLE t_rich (
                id INTEGER PRIMARY KEY,
                a INTEGER NOT NULL,
                b TEXT NOT NULL,
                c INTEGER GENERATED ALWAYS AS (a * 2 + length(b)) STORED,
                tag TEXT GENERATED ALWAYS AS (lower(b)) VIRTUAL,
                payload TEXT NOT NULL
            ) STRICT;",
        )
        .expect("create t_rich");
        db.execute(
            "CREATE TRIGGER trg_rich_ins AFTER INSERT ON t_rich BEGIN
                INSERT INTO t_audit (ref_id, op) VALUES (NEW.id, 'INS');
             END;",
        )
        .expect("create ins trigger");
        db.execute(
            "CREATE TRIGGER trg_rich_upd AFTER UPDATE ON t_rich BEGIN
                INSERT INTO t_audit (ref_id, op) VALUES (NEW.id, 'UPD');
             END;",
        )
        .expect("create upd trigger");
        db.execute(
            "CREATE TRIGGER trg_rich_del AFTER DELETE ON t_rich BEGIN
                INSERT INTO t_audit (ref_id, op) VALUES (OLD.id, 'DEL');
             END;",
        )
        .expect("create del trigger");

        // Sequential inserts (rightmost append fast path), reverse inserts, and random-order inserts.
        db.transaction(|tx| -> Result<(), EngineError> {
            let mut stmt =
                tx.prepare("INSERT INTO t_rich (id, a, b, payload) VALUES (?1, ?2, ?3, ?4);")?;
            // Sequential: 1..=2000
            for i in 1..=2_000_i64 {
                let payload = if i % 50 == 0 {
                    make_payload(i, 3_000) // >2 KB overflow rows
                } else {
                    make_payload(i, 48)
                };
                stmt.bind(1, i)?;
                stmt.bind(2, i % 100)?;
                stmt.bind(3, format!("Item_{i:04}").as_str())?;
                stmt.bind(4, payload.as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            // Reverse: 3000 down to 2501
            for i in (2_501..=3_000_i64).rev() {
                stmt.bind(1, i)?;
                stmt.bind(2, i % 100)?;
                stmt.bind(3, format!("Rev_{i:04}").as_str())?;
                stmt.bind(4, make_payload(i, 64).as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            // Deterministic pseudo-random permutation in 3001..=3500
            let mut x: u64 = 0x1234_5678_9abc_def0;
            let mut ids: Vec<i64> = (3_001..=3_500_i64).collect();
            for idx in (1..ids.len()).rev() {
                x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let j = usize::try_from(x % u64::try_from(idx + 1).expect("idx fits u64"))
                    .expect("modulo fits usize");
                ids.swap(idx, j);
            }
            for id in ids {
                stmt.bind(1, id)?;
                stmt.bind(2, id % 100)?;
                stmt.bind(3, format!("Rnd_{id:04}").as_str())?;
                stmt.bind(4, make_payload(id, 96).as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("insert sequential/reverse/random");

        // 5b. CREATE INDEX backfill (regular + expression index).
        db.execute("CREATE INDEX idx_rich_a_desc ON t_rich (a DESC, id ASC);")
            .expect("create idx_rich_a_desc");
        db.execute("CREATE INDEX idx_rich_expr ON t_rich (lower(b), a DESC);")
            .expect("create idx_rich_expr");

        // 5c. UPDATE (including overflow resize), DELETE, and UPSERT.
        db.transaction(|tx| -> Result<(), EngineError> {
            tx.execute("UPDATE t_rich SET b = 'Updated_50', a = 777, payload = 'short' WHERE id = 50;")?;
            tx.execute(&format!(
                "UPDATE t_rich SET b = 'Overflow_51', payload = '{}' WHERE id = 51;",
                make_payload(51, 4_500)
            ))?;
            tx.execute("DELETE FROM t_rich WHERE id BETWEEN 2901 AND 3000;")?;
            tx.execute(
                "INSERT INTO t_rich (id, a, b, payload) VALUES
                    (50, 888, 'Upsert_50', 'upserted'),
                    (9999, 99, 'New_9999', 'fresh')
                 ON CONFLICT(id) DO UPDATE SET a = excluded.a, b = excluded.b, payload = excluded.payload;",
            )?;
            Ok(())
        })
        .expect("update/delete/upsert");

        // Verify counts, generated columns, expression index lookup, and audit trigger counts.
        // Total inserted: 2000 + 500 + 500 + 1 (9999) - 100 deleted = 2901.
        let total: i64 = db
            .query_row("SELECT COUNT(*) FROM t_rich;", (), |r| r.get(0))
            .expect("count t_rich");
        assert_eq!(total, 2_901);

        let (a50, c50, tag50): (i64, i64, String) = db
            .query_row(
                "SELECT a, c, tag FROM t_rich WHERE lower(b) = 'upsert_50';",
                (),
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .expect("query expression index + generated cols");
        assert_eq!(a50, 888);
        assert_eq!(c50, 888 * 2 + 9); // "Upsert_50".len() == 9
        assert_eq!(tag50, "upsert_50");

        let len51: i64 = db
            .query_row(
                "SELECT length(payload) FROM t_rich WHERE id = 51;",
                (),
                |r| r.get(0),
            )
            .expect("overflow update length");
        assert_eq!(len51, 4_500);

        let audit_counts = query_result(
            &mut db,
            "SELECT op, COUNT(*) FROM t_audit GROUP BY op ORDER BY op;",
        );
        assert_eq!(
            audit_counts.rows,
            vec![
                vec![Value::Text("DEL".to_owned()), Value::Integer(100)],
                vec![Value::Text("INS".to_owned()), Value::Integer(3_000)],
                vec![Value::Text("UPD".to_owned()), Value::Integer(3)],
            ],
            "trigger audit counts mismatch in {mode}"
        );

        assert_integrity_ok(&mut db);
        if mode == "WAL" {
            db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("wal_checkpoint");
        }
        drop(db);
        try_assert_sqlite3_integrity_ok(&db_path);
    }
}
