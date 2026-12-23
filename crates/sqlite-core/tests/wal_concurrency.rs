//! In-process multi-threaded WAL concurrency and snapshot-isolation tests.
#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlite_core::{Database, EngineError, PageSize, TransactionError, Value};

fn temp_db_path(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_n52_conc_{name}_{}_{nanos}.db",
        std::process::id()
    ))
}

fn cleanup(db_path: &Path) {
    for suffix in [
        "", "-journal", "-wal", "-shm", "-wal-lck", "-pen-lck", "-res-lck",
    ] {
        let mut os = db_path.as_os_str().to_os_string();
        os.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(os));
    }
}

#[test]
fn prepared_plan_tracks_schema_changes_from_another_connection() {
    let path = temp_db_path("plan_refresh");
    let mut writer = Database::create(&path, PageSize::new(4096).unwrap()).unwrap();
    writer.execute("PRAGMA journal_mode=WAL;").unwrap();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER);")
        .unwrap();
    writer.execute("INSERT INTO t VALUES(1,7);").unwrap();
    let mut reader = Database::open(&path).unwrap();
    let mut stmt = reader.prepare("SELECT * FROM t WHERE k=?1;").unwrap();
    stmt.bind(1, 7).unwrap();
    let first = reader.query_prepared(&mut stmt).unwrap();
    writer.execute("CREATE INDEX by_k ON t(k);").unwrap();
    #[cfg(feature = "write-profile")]
    sqlite_core::__internal::write_profile::reset_write_profile();
    assert_eq!(reader.query_prepared(&mut stmt).unwrap(), first);
    #[cfg(feature = "write-profile")]
    {
        let p = sqlite_core::__internal::write_profile::snapshot_write_profile();
        assert_eq!(p.plan_calls, 1);
        assert_eq!(p.read_path.reloads, 1);
        sqlite_core::__internal::write_profile::reset_write_profile();
        assert_eq!(reader.query_prepared(&mut stmt).unwrap(), first);
        let warm = sqlite_core::__internal::write_profile::snapshot_write_profile();
        assert_eq!(warm.plan_calls, 0);
        assert_eq!(warm.read_path.reloads, 0);
        assert_eq!(warm.read_path.full_scans, 0);
        assert_eq!(warm.read_path.incremental_scans, 0);
    }
    writer
        .execute("ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'new';")
        .unwrap();
    let after = reader.query_prepared(&mut stmt).unwrap();
    assert_eq!(
        after.rows,
        vec![vec![
            Value::Integer(1),
            Value::Integer(7),
            Value::Text("new".into())
        ]]
    );
    drop(reader);
    drop(writer);
    cleanup(&path);
}

#[test]
fn concurrent_readers_writers_and_checkpoints_maintain_snapshot_invariants() {
    let db_path = temp_db_path("conc_rw_ckpt");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("PRAGMA journal_mode = WAL;").unwrap();
        db.execute("CREATE TABLE acct (id INTEGER PRIMARY KEY, grp INT, v INT);")
            .unwrap();
        let mut script = String::from("BEGIN;");
        for i in 1..=20 {
            let _ = write!(script, "INSERT INTO acct VALUES ({i}, 0, 100);");
        }
        script.push_str("COMMIT;");
        db.execute(&script).unwrap();
    }

    let done = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    // Schema loading also takes a read lock. Configure the same five-second
    // budget before opening so a concurrent checkpoint cannot race startup.
    let open_worker = |path: &Path| {
        sqlite_core::OpenOptions::new()
            .busy_timeout(Duration::from_secs(5))
            .open(path)
            .unwrap()
    };

    // 2 writer threads committing batches
    for w in 1..=2_i64 {
        let path = db_path.clone();
        handles.push(thread::spawn(move || {
            let mut db = open_worker(&path);
            for batch in 1..=15_i64 {
                let base_id = w * 1000 + batch * 10;
                // Insert 2 rows per batch that always sum to 200.
                db.execute(&format!(
                    "INSERT INTO acct VALUES ({}, {w}, 75), ({}, {w}, 125);",
                    base_id + 1,
                    base_id + 2
                ))
                .unwrap();
            }
        }));
    }

    // 3 reader threads pinning deferred snapshots and checking invariant: SUM(v) == COUNT(*) * 100
    for _ in 0..3 {
        let path = db_path.clone();
        let stop = Arc::clone(&done);
        handles.push(thread::spawn(move || {
            let mut db = open_worker(&path);
            while !stop.load(Ordering::Acquire) {
                let mut tx = db.begin_deferred().unwrap();
                let res = tx.query("SELECT COUNT(*), SUM(v) FROM acct;").unwrap().rows;
                let cnt = match res[0][0] {
                    Value::Integer(n) => n,
                    ref other => panic!("unexpected count: {other:?}"),
                };
                let sum = match res[0][1] {
                    Value::Integer(n) => n,
                    ref other => panic!("unexpected sum: {other:?}"),
                };
                assert!(cnt >= 20 && cnt % 2 == 0, "unexpected cnt={cnt}");
                assert_eq!(sum, cnt * 100, "torn snapshot: cnt={cnt}, sum={sum}");
                tx.commit().unwrap();
            }
        }));
    }

    // 1 checkpointer thread running PASSIVE/FULL checkpoints concurrently
    let ckpt_path = db_path.clone();
    let ckpt_stop = Arc::clone(&done);
    let ckpt_handle = thread::spawn(move || {
        let mut db = open_worker(&ckpt_path);
        while !ckpt_stop.load(Ordering::Acquire) {
            let _ = db.query("PRAGMA wal_checkpoint(PASSIVE);").unwrap();
            thread::sleep(Duration::from_millis(2));
        }
    });

    // Wait for writers (first 2 handles), then signal readers & checkpointer to stop.
    for h in handles.drain(..2) {
        h.join().unwrap();
    }
    done.store(true, Ordering::Release);
    for h in handles {
        h.join().unwrap();
    }
    ckpt_handle.join().unwrap();

    let mut db = Database::open(&db_path).unwrap();
    let ckpt = db.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
    assert_eq!(ckpt.rows[0][0], Value::Integer(0));
    let final_row = db.query("SELECT COUNT(*), SUM(v) FROM acct;").unwrap().rows;
    assert_eq!(
        final_row,
        vec![vec![Value::Integer(80), Value::Integer(8000)]]
    );
    assert_eq!(
        db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
        Value::Text("ok".to_owned())
    );
    drop(db);
    cleanup(&db_path);
}

#[test]
fn stale_upgrade_returns_busy_snapshot_and_active_writer_returns_busy_without_deadlock() {
    let db_path = temp_db_path("upgrade_busy_snapshot");
    cleanup(&db_path);

    let mut db_a = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db_a.execute("PRAGMA journal_mode = WAL;").unwrap();
    db_a.execute("CREATE TABLE t (id INTEGER PRIMARY KEY);")
        .unwrap();
    db_a.execute("INSERT INTO t VALUES (1);").unwrap();

    let mut db_b = Database::open(&db_path).unwrap();
    db_a.execute("PRAGMA busy_timeout = 5000;").unwrap();
    db_b.execute("PRAGMA busy_timeout = 5000;").unwrap();

    // Case 1: Stale snapshot upgrade -> BusySnapshot immediately
    let mut tx_a = db_a.begin_deferred().unwrap();
    assert_eq!(
        tx_a.query("SELECT COUNT(*) FROM t;").unwrap().rows,
        vec![vec![Value::Integer(1)]]
    );
    db_b.execute("INSERT INTO t VALUES (2);").unwrap();
    let err1 = tx_a.execute("INSERT INTO t VALUES (3);").unwrap_err();
    assert!(
        matches!(
            err1,
            EngineError::Transaction(TransactionError::BusySnapshot)
        ),
        "expected BusySnapshot, got {err1:?}"
    );
    let _ = tx_a.rollback();

    // Case 2: Upgrade while another writer holds L1/Reserved -> immediate Busy (never hangs for 5s)
    let mut tx_a2 = db_a.begin_deferred().unwrap();
    assert_eq!(
        tx_a2.query("SELECT COUNT(*) FROM t;").unwrap().rows,
        vec![vec![Value::Integer(2)]]
    );
    let tx_b = db_b.begin_deferred().unwrap();
    let mut tx_b = tx_b;
    tx_b.execute("INSERT INTO t VALUES (100);").unwrap();
    let start = std::time::Instant::now();
    let err2 = tx_a2.execute("INSERT INTO t VALUES (4);").unwrap_err();
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "upgrade_to_write must not sleep holding Shared lock"
    );
    assert!(
        matches!(
            err2,
            EngineError::Transaction(TransactionError::Storage(sqlite_core::StorageError::Busy))
        ),
        "expected Busy when upgrading against active writer, got {err2:?}"
    );
    let _ = tx_a2.rollback();
    tx_b.commit().unwrap();

    drop(db_a);
    drop(db_b);
    cleanup(&db_path);
}

#[test]
fn checkpoints_respect_in_process_pinned_readers() {
    let db_path = temp_db_path("ckpt_inproc_readers");
    cleanup(&db_path);

    let mut db_w = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db_w.execute("PRAGMA journal_mode = WAL;").unwrap();
    db_w.execute("PRAGMA wal_autocheckpoint = 0;").unwrap();
    db_w.execute("CREATE TABLE t (id INTEGER PRIMARY KEY);")
        .unwrap();
    db_w.execute("INSERT INTO t VALUES (1);").unwrap();

    let mut db_r = Database::open(&db_path).unwrap();
    let mut tx_r = db_r.begin_deferred().unwrap();
    assert_eq!(
        tx_r.query("SELECT id FROM t;").unwrap().rows,
        vec![vec![Value::Integer(1)]]
    );

    db_w.execute("INSERT INTO t VALUES (2);").unwrap();
    let r_restart = db_w.query("PRAGMA wal_checkpoint(RESTART);").unwrap().rows;
    assert_eq!(r_restart[0][0], Value::Integer(1));
    let r_trunc = db_w.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows;
    assert_eq!(r_trunc[0][0], Value::Integer(1));

    assert_eq!(
        tx_r.query("SELECT id FROM t;").unwrap().rows,
        vec![vec![Value::Integer(1)]]
    );
    tx_r.commit().unwrap();

    let r_trunc2 = db_w.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows;
    assert_eq!(r_trunc2[0][0], Value::Integer(0));

    drop(db_r);
    drop(db_w);
    cleanup(&db_path);
}

#[test]
fn noop_wal_commit_releases_l1_lock_for_peer_writer_and_truncate() {
    let db_path = temp_db_path("noop_wal_commit_l1_release");
    cleanup(&db_path);

    let mut db_a = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db_a.execute("PRAGMA journal_mode = WAL;").unwrap();
    db_a.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);")
        .unwrap();
    db_a.execute("INSERT INTO t VALUES (1, 10);").unwrap();

    // 0-row UPDATE hits the no-op commit path (`dirty.is_empty() && !grew`) in WAL mode.
    db_a.execute("UPDATE t SET v = 99 WHERE id = 999;").unwrap();

    // Also test an explicit transaction -> 0-row UPDATE -> commit cycle.
    let mut tx_a = db_a.begin_deferred().unwrap();
    tx_a.execute("UPDATE t SET v = 88 WHERE id = 999;").unwrap();
    tx_a.commit().unwrap();

    // A second handle on the same WAL database must be able to write and TRUNCATE immediately.
    let mut db_b = Database::open(&db_path).unwrap();
    db_b.execute("INSERT INTO t VALUES (2, 20);").unwrap();
    let ckpt = db_b.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows;
    assert_eq!(
        ckpt,
        vec![vec![
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0)
        ]]
    );
    assert_eq!(
        db_b.query("SELECT COUNT(*) FROM t;").unwrap().rows,
        vec![vec![Value::Integer(2)]]
    );
    assert_eq!(
        db_b.query("PRAGMA integrity_check;").unwrap().rows,
        vec![vec![Value::Text("ok".to_owned())]]
    );

    drop(db_b);
    drop(db_a);
    cleanup(&db_path);
}

#[test]
fn wal_vacuum_acquires_l1_and_releases_on_completion_and_contention() {
    let db_path = temp_db_path("wal_vacuum_l1");
    cleanup(&db_path);

    let mut db_a = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db_a.execute("PRAGMA journal_mode = WAL;").unwrap();
    db_a.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT);")
        .unwrap();
    for i in 1..=20 {
        db_a.execute(&format!("INSERT INTO t VALUES ({i}, 'payload_{i}');"))
            .unwrap();
    }
    db_a.execute("DELETE FROM t WHERE id > 5;").unwrap();

    // Another handle holds L1 via an active WAL write transaction.
    let mut db_b = Database::open(&db_path).unwrap();
    let mut tx_b = db_b.begin_deferred().unwrap();
    tx_b.execute("INSERT INTO t VALUES (100, 'active');")
        .unwrap();

    // `db_a` VACUUM must fail with Busy instead of bypassing L1.
    let err = db_a.execute("VACUUM;").unwrap_err();
    assert!(
        matches!(
            err,
            sqlite_core::EngineError::Transaction(sqlite_core::TransactionError::Storage(
                sqlite_core::StorageError::Busy
            ))
        ),
        "expected Busy when peer holds L1 during WAL VACUUM, got {err}"
    );

    tx_b.commit().unwrap();

    // Now `db_a` VACUUM succeeds and releases L1 cleanly.
    db_a.execute("VACUUM;").unwrap();

    // `db_b` can immediately write and checkpoint TRUNCATE.
    db_b.execute("INSERT INTO t VALUES (101, 'after_vacuum');")
        .unwrap();
    let ckpt = db_b.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows;
    assert_eq!(ckpt[0][0], Value::Integer(0));
    assert_eq!(
        db_b.query("PRAGMA integrity_check;").unwrap().rows,
        vec![vec![Value::Text("ok".to_owned())]]
    );

    drop(db_b);
    drop(db_a);
    cleanup(&db_path);
}

#[test]
fn begin_modes_control_snapshot_and_writer_locks() {
    use sqlite_core::{StorageError, TransactionMode};
    let busy = |error: EngineError| {
        assert!(
            matches!(
                error,
                EngineError::Transaction(TransactionError::Storage(StorageError::Busy))
            ),
            "{error:?}"
        );
    };
    for journal in ["DELETE", "WAL"] {
        let path = temp_db_path(journal);
        {
            let mut a = Database::create(&path, PageSize::new(4096).unwrap()).unwrap();
            a.execute(&format!(
                "PRAGMA journal_mode={journal}; CREATE TABLE t(v INTEGER);"
            ))
            .unwrap();
            let mut b = Database::open(&path).unwrap();
            b.execute("PRAGMA busy_timeout=0;").unwrap();
            let mut lazy = a.begin_deferred().unwrap();
            assert!(lazy.snapshot_info().is_none());
            b.execute("INSERT INTO t VALUES (1);").unwrap();
            assert_eq!(
                lazy.query("SELECT v FROM t").unwrap().rows,
                vec![vec![Value::Integer(1)]]
            );
            if journal == "WAL" {
                b.execute("INSERT INTO t VALUES (2);").unwrap();
                assert_eq!(lazy.query("SELECT v FROM t").unwrap().rows.len(), 1);
            }
            lazy.rollback().unwrap();
            let mut writer = a.begin_deferred().unwrap();
            writer.execute("INSERT INTO t VALUES (3)").unwrap();
            busy(b.execute("BEGIN IMMEDIATE; COMMIT;").unwrap_err());
            b.execute("PRAGMA busy_timeout=40;").unwrap();
            let start = std::time::Instant::now();
            busy(b.execute("BEGIN IMMEDIATE; COMMIT;").unwrap_err());
            assert!(start.elapsed() >= Duration::from_millis(35));
            b.execute("PRAGMA busy_timeout=0;").unwrap();
            writer.rollback().unwrap();
            for mode in [TransactionMode::Immediate, TransactionMode::Exclusive] {
                let tx = a.begin_transaction(mode).unwrap();
                b.execute("BEGIN DEFERRED; COMMIT;").unwrap();
                busy(b.execute("BEGIN IMMEDIATE; COMMIT;").unwrap_err());
                busy(b.execute("BEGIN EXCLUSIVE; ROLLBACK;").unwrap_err());
                if mode == TransactionMode::Exclusive && journal == "DELETE" {
                    busy(b.query("SELECT * FROM t").unwrap_err());
                } else {
                    assert_eq!(
                        b.query("SELECT * FROM t").unwrap().rows.len(),
                        if journal == "WAL" { 2 } else { 1 }
                    );
                }
                tx.rollback().unwrap();
                b.execute("BEGIN IMMEDIATE; COMMIT;").unwrap();
            }
        }
        cleanup(&path);
    }
}

#[test]
fn expression_defaults_and_quoted_schema_survive_reopen() {
    let path = temp_db_path("default_reopen");
    {
        let mut db = Database::create(&path, PageSize::new(4096).unwrap()).unwrap();
        db.execute(
            "CREATE TABLE [t space] ([key] INTEGER, `v``x` INTEGER DEFAULT (7 /* mask */ & 3));
                    ALTER TABLE [t space] ADD COLUMN [ts] TEXT DEFAULT CURRENT_TIMESTAMP;
                    ALTER TABLE [t space] RENAME COLUMN [key] TO [new key];",
        )
        .unwrap();
    }
    {
        let mut db = Database::open(&path).unwrap();
        db.execute(
            "INSERT INTO [t space] ([new key]) SELECT 1;
                    INSERT INTO [t space] ([new key]) VALUES(2);
                    INSERT INTO [t space] DEFAULT VALUES;",
        )
        .unwrap();
        assert_eq!(
            db.query("SELECT `v``x`, length([ts]) FROM [t space]")
                .unwrap()
                .rows,
            vec![vec![Value::Integer(3), Value::Integer(19)]; 3]
        );
        let err = db
            .execute("ALTER TABLE [t space] ADD COLUMN bad DEFAULT (1+2)")
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Cannot add a column with non-constant default")
        );
        assert_eq!(
            db.query("SELECT 42 /* unfinished").unwrap().rows[0][0],
            Value::Integer(42)
        );
        for sql in ["SELECT 42 /*", "SELECT `unfinished", "SELECT [unfinished"] {
            assert!(db.query(sql).is_err());
        }
    }
    cleanup(&path);
}
