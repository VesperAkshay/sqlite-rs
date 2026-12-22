//! End-to-end Milestone N4.3 tests: WAL mode switching, MVCC snapshot isolation,
//! `BusySnapshot`, recovery on open/read-only, shrink-safe backfill, and SQLite 3.55.0 interop.
#![forbid(unsafe_code)]

mod common;

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::TransactionManager;
use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, EngineError, PageSize, StorageError, TransactionError, Value};
use sqlite_journal::wal_path_for;
use sqlite_storage::init_empty_database_page_one;

fn temp_db_path(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_wal_mode_{label}_{}_{}.db",
        std::process::id(),
        nanos
    ))
}

fn shm_path_for(db_path: &Path) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push("-shm");
    PathBuf::from(os)
}

fn cleanup(db_path: &Path) {
    let _ = std::fs::remove_file(db_path);
    let _ = std::fs::remove_file(sqlite_journal::journal_path_for(db_path));
    let _ = std::fs::remove_file(wal_path_for(db_path));
    let _ = std::fs::remove_file(shm_path_for(db_path));
}

fn run_sqlite3(db_path: &Path, sql: &str) -> String {
    let bin = common::resolve_sqlite3_bin();
    assert!(bin.exists(), "expected sqlite3 binary at {}", bin.display());
    let mut cmd = Command::new(&bin);
    cmd.args(["-header", "-list", "-nullvalue", "<NULL>"])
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
    let output = cmd.output().expect("sqlite3 should execute");
    assert!(
        output.status.success(),
        "sqlite3 failed on {}: stdout='{}' stderr='{}'",
        db_path.display(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .replace("\r\n", "\n")
}

#[test]
fn wal_header_versions_and_read_only_enforcement() {
    let db_path = temp_db_path("header_versions");
    cleanup(&db_path);

    let page_size = PageSize::new(4096).unwrap();
    let mut p1 = vec![0_u8; 4096];
    init_empty_database_page_one(&mut p1, page_size);
    p1[18] = 3;
    p1[19] = 2; // write_version > 2 with read_version == 2 opens read-only
    std::fs::write(&db_path, &p1).unwrap();

    {
        let mut db = Database::open(&db_path).unwrap();
        assert!(!db.is_writable());
        assert_eq!(
            db.query("PRAGMA journal_mode;").unwrap().rows[0][0],
            Value::Text("wal".to_owned())
        );
        assert!(matches!(
            db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY);"),
            Err(EngineError::Transaction(TransactionError::Storage(
                StorageError::ReadOnly
            )))
        ));
    }

    p1[18] = 1;
    p1[19] = 2;
    std::fs::write(&db_path, &p1).unwrap();
    assert!(Database::open(&db_path).is_err());

    p1[18] = 2;
    p1[19] = 3;
    std::fs::write(&db_path, &p1).unwrap();
    assert!(Database::open(&db_path).is_err());

    cleanup(&db_path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn wal_mode_switch_roundtrip_grow_and_shrink_backfill() {
    let db_path = temp_db_path("roundtrip_grow_shrink");
    cleanup(&db_path);

    let page_size = PageSize::new(512).unwrap();
    {
        let mut db = Database::create(&db_path, page_size).unwrap();
        db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT);")
            .unwrap();
        db.execute("INSERT INTO items VALUES (1, 'seed');").unwrap();

        // Rejected inside explicit transaction.
        assert!(matches!(
            db.execute("BEGIN; PRAGMA journal_mode = WAL; COMMIT;"),
            Err(EngineError::Execution(ref msg))
                if msg.contains("cannot change journal mode from within a transaction")
        ));

        // Switch to WAL mode.
        assert_eq!(
            db.query("PRAGMA journal_mode = wal;").unwrap().rows[0][0],
            Value::Text("wal".to_owned())
        );
        assert_eq!(
            db.query("PRAGMA main.journal_mode;").unwrap().rows[0][0],
            Value::Text("wal".to_owned())
        );
        let base_bytes_before = std::fs::metadata(&db_path).unwrap().len();
        assert_eq!(std::fs::read(&db_path).unwrap()[18..20], [2, 2]);

        // Synchronous modes OFF / NORMAL / FULL work in WAL mode.
        db.execute("PRAGMA synchronous = NORMAL;").unwrap();
        assert_eq!(
            db.query("PRAGMA synchronous;").unwrap().rows[0][0],
            Value::Integer(1)
        );
        db.execute("PRAGMA synchronous = OFF;").unwrap();
        assert_eq!(
            db.query("PRAGMA synchronous;").unwrap().rows[0][0],
            Value::Integer(0)
        );
        db.execute("PRAGMA synchronous = FULL;").unwrap();

        // Grow database across many WAL commits: base .db file size MUST stay unchanged (Catch #1).
        db.execute("CREATE TABLE extra (id INTEGER PRIMARY KEY, payload TEXT);")
            .unwrap();
        for i in 1..=80_i64 {
            let txt = format!("payload-{i:03}-{}", "z".repeat(40));
            db.execute(&format!("INSERT INTO extra VALUES ({i}, '{txt}');"))
                .unwrap();
        }
        let wal_pages = match db.query("PRAGMA page_count;").unwrap().rows[0][0] {
            Value::Integer(n) => u64::try_from(n).unwrap(),
            ref other => panic!("unexpected page_count: {other:?}"),
        };
        assert!(
            wal_pages * 512 > base_bytes_before,
            "WAL DB should have grown beyond base file ({wal_pages} * 512 vs {base_bytes_before})"
        );
        assert_eq!(
            std::fs::metadata(&db_path).unwrap().len(),
            base_bytes_before,
            "normal WAL commits must not extend the base .db file"
        );
        assert!(std::fs::metadata(wal_path_for(&db_path)).unwrap().len() > 32);

        // Uncommitted write + ROLLBACK in WAL mode preserves committed data and clean cache frames.
        db.execute("BEGIN; INSERT INTO items VALUES (2, 'rolled-back'); ROLLBACK;")
            .unwrap();
        assert_eq!(
            db.query("SELECT COUNT(*) FROM items;").unwrap().rows[0][0],
            Value::Integer(1)
        );

        // Switch WAL -> DELETE after growth: backfills all grown pages cleanly and removes -wal.
        assert_eq!(
            db.query("PRAGMA journal_mode = DELETE;").unwrap().rows[0][0],
            Value::Text("delete".to_owned())
        );
        assert!(!wal_path_for(&db_path).exists());
        assert!(!shm_path_for(&db_path).exists());
        assert_eq!(std::fs::read(&db_path).unwrap()[18..20], [1, 1]);
        assert_eq!(std::fs::metadata(&db_path).unwrap().len(), wal_pages * 512);
        assert_eq!(
            db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );

        // Now switch back DELETE -> WAL, delete most rows + VACUUM (shrink in WAL),
        // then switch WAL -> DELETE (tests shrink-safe Catch #6 backfill!).
        assert_eq!(
            db.query("PRAGMA journal_mode = WAL;").unwrap().rows[0][0],
            Value::Text("wal".to_owned())
        );
        let pre_vacuum_base_len = std::fs::metadata(&db_path).unwrap().len();
        db.execute("DELETE FROM extra WHERE id > 2;").unwrap();
        db.execute("VACUUM;").unwrap();
        assert_eq!(
            std::fs::metadata(&db_path).unwrap().len(),
            pre_vacuum_base_len,
            "WAL VACUUM commits compacted pages to -wal without shrinking base file yet"
        );
        let post_vacuum_pages = match db.query("PRAGMA page_count;").unwrap().rows[0][0] {
            Value::Integer(n) => u64::try_from(n).unwrap(),
            ref other => panic!("unexpected page_count: {other:?}"),
        };
        assert!(post_vacuum_pages * 512 < pre_vacuum_base_len);

        assert_eq!(
            db.query("PRAGMA journal_mode = delete;").unwrap().rows[0][0],
            Value::Text("delete".to_owned())
        );
        assert!(!wal_path_for(&db_path).exists());
        assert_eq!(std::fs::read(&db_path).unwrap()[18..20], [1, 1]);
        assert_eq!(
            std::fs::metadata(&db_path).unwrap().len(),
            post_vacuum_pages * 512
        );
        assert_eq!(
            db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
        assert_eq!(
            db.query("SELECT COUNT(*) FROM extra;").unwrap().rows[0][0],
            Value::Integer(2)
        );
    }

    // Verify SQLite CLI validates the final backfilled DELETE-mode file.
    assert_eq!(
        run_sqlite3(&db_path, "PRAGMA integrity_check;"),
        "integrity_check\nok"
    );
    cleanup(&db_path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn wal_mvcc_snapshot_isolation_catalog_pinning_and_busy_snapshot() {
    let db_path = temp_db_path("mvcc_snapshot");
    cleanup(&db_path);

    let page_size = PageSize::new(512).unwrap();
    {
        let mut setup = Database::create(&db_path, page_size).unwrap();
        setup
            .execute("PRAGMA journal_mode = WAL; CREATE TABLE t1 (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t1 VALUES (1, 'tx1-a'), (2, 'tx1-b');")
            .unwrap();
    }

    let mut db_a = Database::open(&db_path).unwrap();
    let mut db_b = Database::open(&db_path).unwrap();

    // 1. Handle A opens a deferred snapshot pinned at TX1.
    let mut sess_a = db_a.begin_deferred().unwrap();
    assert_eq!(
        sess_a.query("SELECT COUNT(*) FROM t1;").unwrap().rows[0][0],
        Value::Integer(2)
    );
    let tx1_page_count = sess_a.query("PRAGMA page_count;").unwrap().rows[0][0].clone();
    let tx1_schema_rows = sess_a
        .query("SELECT name FROM sqlite_schema ORDER BY name;")
        .unwrap()
        .rows;

    // While Handle A holds a pinned reader, Handle B cannot switch WAL -> DELETE.
    assert!(matches!(
        db_b.execute("PRAGMA journal_mode = DELETE;"),
        Err(EngineError::Transaction(TransactionError::Storage(
            StorageError::Busy
        )))
    ));

    // 2. Handle B commits DML + DDL CREATE TABLE t2 (growing DB) + VACUUM while Handle A stays pinned!
    db_b.execute(
        "INSERT INTO t1 VALUES (3, 'tx2-c');
         UPDATE t1 SET v = 'tx2-updated' WHERE id = 1;
         CREATE TABLE t2 (id INTEGER PRIMARY KEY, pad TEXT);
         INSERT INTO t2 VALUES (10, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa');
         INSERT INTO t2 VALUES (20, 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb');
         DELETE FROM t2 WHERE id = 20;
         VACUUM;",
    )
    .unwrap();

    // Handle B sees the new data, new table t2, and updated schema.
    assert_eq!(
        db_b.query("SELECT COUNT(*) FROM t1;").unwrap().rows[0][0],
        Value::Integer(3)
    );
    assert_eq!(
        db_b.query("SELECT COUNT(*) FROM t2;").unwrap().rows[0][0],
        Value::Integer(1)
    );

    // Handle A STILL sees TX1 rows, TX1 page_count, TX1 sqlite_schema, and TX1 Catalog (no t2)!
    assert_eq!(
        sess_a
            .query("SELECT id, v FROM t1 ORDER BY id;")
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Text("tx1-a".to_owned())],
            vec![Value::Integer(2), Value::Text("tx1-b".to_owned())],
        ]
    );
    assert_eq!(
        sess_a.query("PRAGMA page_count;").unwrap().rows[0][0],
        tx1_page_count
    );
    assert_eq!(
        sess_a
            .query("SELECT name FROM sqlite_schema ORDER BY name;")
            .unwrap()
            .rows,
        tx1_schema_rows
    );
    assert!(sess_a.query("SELECT * FROM t2;").is_err());

    // 3. Attempting to upgrade stale pinned Handle A fails with BusySnapshot and leaks ZERO locks!
    let upgrade_err = sess_a.execute("INSERT INTO t1 VALUES (99, 'stale');");
    assert!(matches!(
        upgrade_err,
        Err(EngineError::Transaction(TransactionError::BusySnapshot))
    ));
    drop(sess_a);

    // After BusySnapshot cleanup, Handle A sees TX2/TX3/VACUUM state and can upgrade cleanly when fresh.
    assert_eq!(
        db_a.query("SELECT COUNT(*) FROM t1;").unwrap().rows[0][0],
        Value::Integer(3)
    );
    assert_eq!(
        db_a.query("SELECT COUNT(*) FROM t2;").unwrap().rows[0][0],
        Value::Integer(1)
    );

    let mut fresh_sess_a = db_a.begin_deferred().unwrap();
    assert_eq!(
        fresh_sess_a.query("SELECT COUNT(*) FROM t1;").unwrap().rows[0][0],
        Value::Integer(3)
    );
    fresh_sess_a
        .execute("INSERT INTO t1 VALUES (4, 'fresh-upgrade');")
        .unwrap();
    fresh_sess_a.commit().unwrap();
    assert_eq!(
        db_b.query("SELECT v FROM t1 WHERE id = 4;").unwrap().rows[0][0],
        Value::Text("fresh-upgrade".to_owned())
    );

    // 4. Also verify direct ReadTransaction::upgrade_to_write API on TransactionManager.
    let mut tm_a = TransactionManager::open(
        DatabaseFile::open_read_write(&db_path).unwrap(),
        FileJournalStore::for_database(&db_path),
        16,
    )
    .unwrap();
    let rtx = tm_a.begin_read().unwrap();
    assert!(rtx.is_wal_mode());
    db_b.execute("INSERT INTO t1 VALUES (5, 'concurrent');")
        .unwrap();
    assert!(matches!(
        rtx.upgrade_to_write(),
        Err(TransactionError::BusySnapshot)
    ));
    // Verify lock is cleanly released so db_b can switch back to DELETE now!
    drop(tm_a);
    assert_eq!(
        db_b.query("PRAGMA journal_mode = DELETE;").unwrap().rows[0][0],
        Value::Text("delete".to_owned())
    );

    cleanup(&db_path);
}

#[test]
fn wal_uncheckpointed_reopen_rw_ro_and_torn_frame_recovery() {
    let db_path = temp_db_path("reopen_recovery");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("PRAGMA journal_mode = WAL;").unwrap();
        db.execute("CREATE TABLE log (id INTEGER PRIMARY KEY, msg TEXT);")
            .unwrap();
        db.execute("INSERT INTO log VALUES (1, 'first'), (2, 'second');")
            .unwrap();
    }

    // Remove -shm (if any) and append torn partial frame bytes onto -wal.
    let _ = std::fs::remove_file(shm_path_for(&db_path));
    let wal_path = wal_path_for(&db_path);
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&wal_path)
            .unwrap();
        f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x11, 0x22, 0x33])
            .unwrap();
    }

    // Read-only reopen recovers all committed WAL frames without touching disk or taking write lock.
    {
        let mut ro = Database::open_read_only(&db_path).unwrap();
        assert!(!ro.is_writable());
        assert_eq!(
            ro.query("PRAGMA journal_mode;").unwrap().rows[0][0],
            Value::Text("wal".to_owned())
        );
        assert_eq!(
            ro.query("SELECT id, msg FROM log ORDER BY id;")
                .unwrap()
                .rows,
            vec![
                vec![Value::Integer(1), Value::Text("first".to_owned())],
                vec![Value::Integer(2), Value::Text("second".to_owned())],
            ]
        );
    }

    // Read-write reopen recovers cleanly and can continue committing new transactions.
    {
        let mut rw = Database::open(&db_path).unwrap();
        rw.execute("INSERT INTO log VALUES (3, 'third');").unwrap();
        assert_eq!(
            rw.query("SELECT COUNT(*) FROM log;").unwrap().rows[0][0],
            Value::Integer(3)
        );
    }

    cleanup(&db_path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn wal_end_to_end_bidirectional_sqlite3_interop() {
    // Part 1: sqlite-rs creates uncheckpointed WAL DB -> sqlite3 reads, checkpoints, and checks integrity.
    let rust_to_sqlite = temp_db_path("interop_rust_to_sqlite");
    cleanup(&rust_to_sqlite);

    {
        let mut db = Database::create(&rust_to_sqlite, PageSize::new(4096).unwrap()).unwrap();
        db.execute(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT);
             INSERT INTO kv VALUES (1, 'alpha'), (2, 'beta');",
        )
        .unwrap();
        db.execute("UPDATE kv SET v = 'beta-2' WHERE k = 2;")
            .unwrap();
        db.execute("INSERT INTO kv VALUES (3, 'gamma');").unwrap();
        assert!(wal_path_for(&rust_to_sqlite).exists());
        assert!(!shm_path_for(&rust_to_sqlite).exists());
    }

    assert_eq!(
        run_sqlite3(&rust_to_sqlite, "SELECT k, v FROM kv ORDER BY k;"),
        "k|v\n1|alpha\n2|beta-2\n3|gamma"
    );
    assert_eq!(
        run_sqlite3(
            &rust_to_sqlite,
            "PRAGMA wal_checkpoint(TRUNCATE); PRAGMA integrity_check;"
        ),
        "busy|log|checkpointed\n0|0|0\nintegrity_check\nok"
    );
    cleanup(&rust_to_sqlite);

    // Part 2: sqlite3 creates uncheckpointed WAL DB -> sqlite-rs reads, appends new WAL tx,
    // and warm handle sees external checkpoint.
    let sqlite_to_rust = temp_db_path("interop_sqlite_to_rust");
    let uncheckpointed_copy = temp_db_path("interop_sqlite_uncheckpointed");
    cleanup(&sqlite_to_rust);
    cleanup(&uncheckpointed_copy);

    // Capture a live uncheckpointed WAL from a single piped sqlite3 process (wal_autocheckpoint=0).
    {
        let bin = common::resolve_sqlite3_bin();
        let mut child_cmd = Command::new(&bin);
        child_cmd
            .arg(&sqlite_to_rust)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
        if ucrt64_bin.exists() {
            let current_path = std::env::var_os("PATH").unwrap_or_default();
            let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
            new_path.push(";");
            new_path.push(current_path);
            child_cmd.env("PATH", new_path);
        }
        let mut child = child_cmd.spawn().expect("sqlite3 should launch");
        let mut stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        writeln!(
            stdin,
            ".bail on\n\
             PRAGMA page_size = 4096;\n\
             PRAGMA journal_mode = WAL;\n\
             PRAGMA wal_autocheckpoint = 0;\n\
             CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT);\n\
             INSERT INTO items VALUES (1, 'from-sqlite-1');\n\
             INSERT INTO items VALUES (2, 'from-sqlite-2');\n\
             SELECT 'CAPTURE_READY';"
        )
        .unwrap();
        stdin.flush().unwrap();
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "sqlite3 exited before CAPTURE_READY");
            if line.trim() == "CAPTURE_READY" {
                break;
            }
        }

        // Copy uncheckpointed base .db + -wal (no -shm!) to `uncheckpointed_copy`.
        std::fs::copy(&sqlite_to_rust, &uncheckpointed_copy).unwrap();
        std::fs::copy(
            wal_path_for(&sqlite_to_rust),
            wal_path_for(&uncheckpointed_copy),
        )
        .unwrap();

        writeln!(stdin, ".quit").unwrap();
        stdin.flush().unwrap();
        drop(stdin);
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "sqlite3 failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    assert!(!shm_path_for(&uncheckpointed_copy).exists());
    assert!(
        std::fs::metadata(wal_path_for(&uncheckpointed_copy))
            .unwrap()
            .len()
            > 32
    );

    // Open uncheckpointed sqlite3 WAL in sqlite-rs, verify TX1+TX2, append TX3, and verify in sqlite3!
    {
        let mut warm = Database::open(&uncheckpointed_copy).unwrap();
        assert_eq!(
            warm.query("PRAGMA journal_mode;").unwrap().rows[0][0],
            Value::Text("wal".to_owned())
        );
        assert_eq!(
            warm.query("SELECT id, label FROM items ORDER BY id;")
                .unwrap()
                .rows,
            vec![
                vec![Value::Integer(1), Value::Text("from-sqlite-1".to_owned())],
                vec![Value::Integer(2), Value::Text("from-sqlite-2".to_owned())],
            ]
        );

        // Append TX3 from sqlite-rs onto sqlite3's uncheckpointed WAL!
        warm.execute("INSERT INTO items VALUES (3, 'from-rust-3');")
            .unwrap();
        assert_eq!(
            run_sqlite3(
                &uncheckpointed_copy,
                "SELECT id, label FROM items ORDER BY id;"
            ),
            "id|label\n1|from-sqlite-1\n2|from-sqlite-2\n3|from-rust-3"
        );

        // External sqlite3 update + checkpoint(TRUNCATE) resets -wal and modifies base .db (Catch #2):
        run_sqlite3(
            &uncheckpointed_copy,
            "UPDATE items SET label = 'sqlite-checkpointed' WHERE id = 1;
             INSERT INTO items VALUES (4, 'sqlite-tx4');
             PRAGMA wal_checkpoint(TRUNCATE);",
        );

        // Warm sqlite-rs handle MUST invalidate stale (PageId, 0) base cache and read new rows!
        assert_eq!(
            warm.query("SELECT id, label FROM items ORDER BY id;")
                .unwrap()
                .rows,
            vec![
                vec![
                    Value::Integer(1),
                    Value::Text("sqlite-checkpointed".to_owned())
                ],
                vec![Value::Integer(2), Value::Text("from-sqlite-2".to_owned())],
                vec![Value::Integer(3), Value::Text("from-rust-3".to_owned())],
                vec![Value::Integer(4), Value::Text("sqlite-tx4".to_owned())],
            ]
        );
    }

    assert_eq!(
        run_sqlite3(&uncheckpointed_copy, "PRAGMA integrity_check;"),
        "integrity_check\nok"
    );
    cleanup(&sqlite_to_rust);
    cleanup(&uncheckpointed_copy);
}

#[test]
fn wal_checkpoint_semantics_guards_and_truncate_torn_wal() {
    let db_path = temp_db_path("ckpt_guards");
    cleanup(&db_path);

    // 1. :memory: and DELETE mode return (0, -1, -1).
    {
        let mut mem = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
        assert_eq!(
            mem.query("PRAGMA wal_checkpoint;").unwrap().rows,
            vec![vec![
                Value::Integer(0),
                Value::Integer(-1),
                Value::Integer(-1)
            ]]
        );
    }

    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    assert_eq!(
        db.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows,
        vec![vec![
            Value::Integer(0),
            Value::Integer(-1),
            Value::Integer(-1)
        ]]
    );

    // 2. Empty WAL returns (0, 0, 0).
    db.execute("PRAGMA journal_mode = WAL;").unwrap();
    assert_eq!(
        db.query("PRAGMA wal_checkpoint;").unwrap().rows,
        vec![vec![
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0)
        ]]
    );

    // 3. Rejects checkpoint inside an active explicit transaction.
    let mut sess = db.begin_deferred().unwrap();
    sess.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    let err = sess.execute("PRAGMA wal_checkpoint(PASSIVE);").unwrap_err();
    assert!(err.to_string().contains("within a transaction"));
    sess.commit().unwrap();

    // 4. Repeated PASSIVE calls are idempotent: (0, mx, mx) both times.
    let first = db.query("PRAGMA wal_checkpoint(PASSIVE);").unwrap();
    let second = db.query("PRAGMA wal_checkpoint(PASSIVE);").unwrap();
    assert_eq!(first.rows[0][0], Value::Integer(0));
    let mx = first.rows[0][1].clone();
    assert_eq!(first.rows[0][2], mx);
    assert_eq!(second.rows, first.rows);

    // 5. Read-only handle rejects checkpoint.
    {
        let mut ro = Database::open_read_only(&db_path).unwrap();
        assert!(ro.query("PRAGMA wal_checkpoint(PASSIVE);").is_err());
    }

    // 6. TRUNCATE on mx_frame == 0 with non-empty torn -wal bytes truncates to 0 bytes.
    assert_eq!(
        db.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows,
        vec![vec![
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0)
        ]]
    );
    drop(db);
    let wal_path = wal_path_for(&db_path);
    std::fs::write(&wal_path, [0xAA_u8; 48]).unwrap();
    assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), 48);

    let mut db2 = Database::open(&db_path).unwrap();
    assert_eq!(
        db2.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows,
        vec![vec![
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0)
        ]]
    );
    assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), 0);
    drop(db2);
    cleanup(&db_path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn wal_checkpoint_reader_pinned_partial_backfill_and_shrink_then_grow() {
    let db_path = temp_db_path("ckpt_partial_shrink_grow");
    cleanup(&db_path);

    let mut db_a = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db_a.execute("PRAGMA journal_mode = WAL;").unwrap();
    db_a.execute("PRAGMA wal_autocheckpoint = 0;").unwrap();
    db_a.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT);")
        .unwrap();
    db_a.execute("INSERT INTO kv VALUES (1, 'base');").unwrap();
    assert_eq!(
        db_a.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows,
        vec![vec![
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0)
        ]]
    );

    // A. read_mark == 0 reader blocks PASSIVE from writing base DB.
    let mut db_b = Database::open(&db_path).unwrap();
    let mut r_zero = db_b.begin_deferred().unwrap();
    assert_eq!(
        r_zero
            .query("SELECT val FROM kv WHERE id = 1;")
            .unwrap()
            .rows[0][0],
        Value::Text("base".to_owned())
    );
    db_a.execute("UPDATE kv SET val = 'tx1' WHERE id = 1;")
        .unwrap();
    let res_zero = db_a.query("PRAGMA wal_checkpoint(PASSIVE);").unwrap();
    assert_eq!(res_zero.rows[0][0], Value::Integer(1));
    assert_eq!(res_zero.rows[0][2], Value::Integer(0));
    r_zero.commit().unwrap();

    // B. Multi-version update + growth under pinned reader at TX1.
    // Re-open or start reader at TX1:
    let mut r_tx1 = db_b.begin_deferred().unwrap();
    assert_eq!(
        r_tx1
            .query("SELECT val FROM kv WHERE id = 1;")
            .unwrap()
            .rows[0][0],
        Value::Text("tx1".to_owned())
    );
    let pad = "P".repeat(900);
    for i in 2..=12 {
        db_a.execute(&format!("INSERT INTO kv VALUES ({i}, '{pad}');"))
            .unwrap();
    }
    db_a.execute("UPDATE kv SET val = 'tx2' WHERE id = 1;")
        .unwrap();

    let partial = db_a.query("PRAGMA wal_checkpoint(PASSIVE);").unwrap();
    assert_eq!(partial.rows[0][0], Value::Integer(1));
    let Value::Integer(ckpt_frames) = partial.rows[0][2] else {
        panic!("expected integer");
    };
    assert!(ckpt_frames > 0);
    let Value::Integer(total_frames) = partial.rows[0][1] else {
        panic!("expected integer");
    };
    assert!(ckpt_frames < total_frames);

    // Reader at TX1 still sees 'tx1' and 1 row!
    assert_eq!(
        r_tx1
            .query("SELECT val FROM kv WHERE id = 1;")
            .unwrap()
            .rows[0][0],
        Value::Text("tx1".to_owned())
    );
    assert_eq!(
        r_tx1.query("SELECT COUNT(*) FROM kv;").unwrap().rows[0][0],
        Value::Integer(1)
    );
    r_tx1.commit().unwrap();

    // Now TRUNCATE completes full backfill & truncates -wal to 0 bytes.
    assert_eq!(
        db_a.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows,
        vec![vec![
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0)
        ]]
    );
    assert_eq!(std::fs::metadata(wal_path_for(&db_path)).unwrap().len(), 0);
    assert_eq!(
        db_a.query("SELECT val FROM kv WHERE id = 1;").unwrap().rows[0][0],
        Value::Text("tx2".to_owned())
    );

    // C. Shrink-then-grow partial backfill under pinned reader (Catch 2).
    // Base DB currently has > 4 pages; shrink via DELETE + VACUUM in TX1, then grow in TX2.
    db_a.execute("DELETE FROM kv WHERE id > 1;").unwrap();
    db_a.execute("VACUUM;").unwrap();
    let mut r_shrunk = db_b.begin_deferred().unwrap();
    assert_eq!(
        r_shrunk.query("SELECT COUNT(*) FROM kv;").unwrap().rows[0][0],
        Value::Integer(1)
    );
    for i in 20..=30 {
        db_a.execute(&format!("INSERT INTO kv VALUES ({i}, '{pad}');"))
            .unwrap();
    }
    let partial_shrink = db_a.query("PRAGMA wal_checkpoint(PASSIVE);").unwrap();
    assert_eq!(partial_shrink.rows[0][0], Value::Integer(1));
    assert_eq!(
        r_shrunk.query("SELECT COUNT(*) FROM kv;").unwrap().rows[0][0],
        Value::Integer(1)
    );
    r_shrunk.commit().unwrap();
    assert_eq!(
        db_a.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows,
        vec![vec![
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0)
        ]]
    );
    drop(db_b);
    drop(db_a);

    assert_eq!(
        run_sqlite3(&db_path, "PRAGMA integrity_check;"),
        "integrity_check\nok"
    );
    cleanup(&db_path);
}

#[test]
fn wal_checkpoint_restart_wrap_and_sqlite3_interop() {
    let db_path = temp_db_path("ckpt_restart_interop");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("PRAGMA journal_mode = WAL;").unwrap();
        db.execute("PRAGMA wal_autocheckpoint = 0;").unwrap();
        db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT);")
            .unwrap();
        db.execute("INSERT INTO items VALUES (1, 'tx1'), (2, 'tx2');")
            .unwrap();

        let restart_res = db.query("PRAGMA wal_checkpoint(RESTART);").unwrap();
        assert_eq!(restart_res.rows[0][0], Value::Integer(0));
        assert!(matches!(restart_res.rows[0][1], Value::Integer(n) if n > 0));
        assert_eq!(restart_res.rows[0][1], restart_res.rows[0][2]);
    }

    let wal_len_after_restart = std::fs::metadata(wal_path_for(&db_path)).unwrap().len();
    assert!(wal_len_after_restart > 32);

    // Reopen before TX3 (idempotency after RESTART without new writes) then commit TX3 (frame-1 wrap).
    {
        let mut db = Database::open(&db_path).unwrap();
        assert_eq!(
            db.query("SELECT COUNT(*) FROM items;").unwrap().rows[0][0],
            Value::Integer(2)
        );
        db.execute("INSERT INTO items VALUES (3, 'tx3-after-restart');")
            .unwrap();
    }

    // External SQLite 3.55.0 reads all 3 rows and passes integrity_check (stopping at salt mismatch).
    assert_eq!(
        run_sqlite3(&db_path, "PRAGMA integrity_check;"),
        "integrity_check\nok"
    );
    let rows_out = run_sqlite3(&db_path, "SELECT id, label FROM items ORDER BY id;");
    assert!(rows_out.contains("1|tx1"));
    assert!(rows_out.contains("2|tx2"));
    assert!(rows_out.contains("3|tx3-after-restart"));

    // Reverse direction: sqlite3 writes uncheckpointed WAL -> sqlite-rs runs TRUNCATE -> sqlite3 verifies.
    let rev_copy = temp_db_path("ckpt_restart_rev_copy");
    cleanup(&rev_copy);
    {
        let mut child = std::process::Command::new(common::resolve_sqlite3_bin())
            .arg(&db_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        writeln!(
            stdin,
            "PRAGMA wal_autocheckpoint = 0;\n\
             INSERT INTO items VALUES (4, 'from-sqlite3');\n\
             SELECT 'CAPTURE_READY';"
        )
        .unwrap();
        stdin.flush().unwrap();
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "sqlite3 exited before CAPTURE_READY");
            if line.trim() == "CAPTURE_READY" {
                break;
            }
        }
        std::fs::copy(&db_path, &rev_copy).unwrap();
        std::fs::copy(wal_path_for(&db_path), wal_path_for(&rev_copy)).unwrap();
        writeln!(stdin, ".quit").unwrap();
        stdin.flush().unwrap();
        drop(stdin);
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
    }
    assert!(std::fs::metadata(wal_path_for(&rev_copy)).unwrap().len() > 32);
    {
        let mut db = Database::open(&rev_copy).unwrap();
        assert_eq!(
            db.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap().rows,
            vec![vec![
                Value::Integer(0),
                Value::Integer(0),
                Value::Integer(0)
            ]]
        );
    }
    assert_eq!(std::fs::metadata(wal_path_for(&rev_copy)).unwrap().len(), 0);
    assert_eq!(
        run_sqlite3(&rev_copy, "PRAGMA integrity_check;"),
        "integrity_check\nok"
    );
    let final_rows = run_sqlite3(&rev_copy, "SELECT id, label FROM items ORDER BY id;");
    assert!(final_rows.contains("4|from-sqlite3"));

    cleanup(&rev_copy);
    cleanup(&db_path);
}

#[test]
fn wal_autocheckpoint_threshold_and_best_effort_under_reader() {
    let db_path = temp_db_path("autocheckpoint");
    cleanup(&db_path);

    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute("PRAGMA journal_mode = WAL;").unwrap();
    assert_eq!(
        db.query("PRAGMA wal_autocheckpoint;").unwrap().rows[0][0],
        Value::Integer(1000)
    );
    assert_eq!(
        db.query("PRAGMA wal_autocheckpoint = -5;").unwrap().rows[0][0],
        Value::Integer(0)
    );
    assert_eq!(
        db.query("PRAGMA wal_autocheckpoint = 2;").unwrap().rows[0][0],
        Value::Integer(2)
    );

    db.execute("CREATE TABLE ac (id INTEGER PRIMARY KEY, v INT);")
        .unwrap();

    // Hold a reader at read_mark == 0 (or early mark); commits must still succeed even if auto-ckpt is busy.
    let mut reader_db = Database::open(&db_path).unwrap();
    let mut pinned = reader_db.begin_deferred().unwrap();
    assert_eq!(
        pinned.query("SELECT COUNT(*) FROM ac;").unwrap().rows[0][0],
        Value::Integer(0)
    );

    for i in 1..=4 {
        db.execute(&format!("INSERT INTO ac VALUES ({i}, {i});"))
            .unwrap();
    }
    pinned.commit().unwrap();

    // Next commit with no active reader triggers best-effort PASSIVE auto-checkpoint cleanly.
    db.execute("INSERT INTO ac VALUES (5, 5);").unwrap();
    let ckpt = db.query("PRAGMA wal_checkpoint(PASSIVE);").unwrap();
    assert_eq!(ckpt.rows[0][0], Value::Integer(0));
    assert_eq!(ckpt.rows[0][1], ckpt.rows[0][2]);

    drop(reader_db);
    drop(db);
    cleanup(&db_path);
}

#[test]
fn persistent_wal_handle_survives_external_sqlite3_unlink_and_recreate() {
    let db_path = temp_db_path("external_unlink_recreate");
    cleanup(&db_path);

    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute("PRAGMA journal_mode = WAL;").unwrap();
    db.execute("CREATE TABLE ext_t (id INTEGER PRIMARY KEY, label TEXT);")
        .unwrap();
    db.execute("INSERT INTO ext_t VALUES (1, 'rs-1');").unwrap();

    // External sqlite3 opens, commits row 2, and closes (checkpointing & unlinking -wal).
    run_sqlite3(&db_path, "INSERT INTO ext_t VALUES (2, 'ext-2');");
    assert!(!wal_path_for(&db_path).exists());
    let rows1 = db
        .query("SELECT id, label FROM ext_t ORDER BY id;")
        .unwrap()
        .rows;
    assert_eq!(
        rows1,
        vec![
            vec![Value::Integer(1), Value::Text("rs-1".to_owned())],
            vec![Value::Integer(2), Value::Text("ext-2".to_owned())],
        ]
    );

    // External sqlite3 opens a second time and commits row 3 into a new -wal generation.
    run_sqlite3(
        &db_path,
        "PRAGMA wal_autocheckpoint = 0; INSERT INTO ext_t VALUES (3, 'ext-3');",
    );
    let rows2 = db
        .query("SELECT id, label FROM ext_t ORDER BY id;")
        .unwrap()
        .rows;
    assert_eq!(
        rows2,
        vec![
            vec![Value::Integer(1), Value::Text("rs-1".to_owned())],
            vec![Value::Integer(2), Value::Text("ext-2".to_owned())],
            vec![Value::Integer(3), Value::Text("ext-3".to_owned())],
        ]
    );

    // Verify TRUNCATE and WAL -> DELETE mode switch succeed cleanly with persistent handle.
    db.execute("INSERT INTO ext_t VALUES (4, 'rs-4');").unwrap();
    let ckpt = db.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
    assert_eq!(ckpt.rows[0][0], Value::Integer(0));
    assert_eq!(
        db.query("PRAGMA journal_mode = DELETE;").unwrap().rows[0][0],
        Value::Text("delete".to_owned())
    );
    assert!(!wal_path_for(&db_path).exists());
    assert_eq!(
        db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
        Value::Text("ok".to_owned())
    );

    drop(db);
    assert_eq!(
        run_sqlite3(&db_path, "PRAGMA integrity_check;"),
        "integrity_check\nok"
    );
    cleanup(&db_path);
}

#[test]
fn empty_wal_repeated_reads_stay_cache_warm_and_detect_external_unlink() {
    let db_path = temp_db_path("empty_wal_cache_warm");
    cleanup(&db_path);

    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute("PRAGMA journal_mode = WAL;").unwrap();
    db.execute("CREATE TABLE warm_t (id INTEGER PRIMARY KEY, label TEXT);")
        .unwrap();
    db.execute("INSERT INTO warm_t VALUES (1, 'init');")
        .unwrap();
    let ckpt = db.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
    assert_eq!(ckpt.rows[0][0], Value::Integer(0));
    drop(db);

    // Reopen with no -wal file on disk (or 0-byte -wal).
    let mut db = Database::open(&db_path).unwrap();
    assert_eq!(
        db.query("SELECT id, label FROM warm_t ORDER BY id;")
            .unwrap()
            .rows,
        vec![vec![Value::Integer(1), Value::Text("init".to_owned())]]
    );

    let before = db.cache_stats();
    for _ in 0..5 {
        assert_eq!(
            db.query("SELECT id, label FROM warm_t ORDER BY id;")
                .unwrap()
                .rows,
            vec![vec![Value::Integer(1), Value::Text("init".to_owned())]]
        );
    }
    let after = db.cache_stats();
    assert!(
        after.hits > before.hits,
        "repeated empty-WAL reads must hit clean cache: before={before:?}, after={after:?}"
    );
    assert_eq!(
        after.misses, before.misses,
        "repeated empty-WAL reads must not thrash clean cache: before={before:?}, after={after:?}"
    );

    // External sqlite3 opens, writes row 2, and closes (checkpointing & unlinking -wal).
    // Sleep past coarse filesystem mtime ticks if needed, then verify consecutive external updates are detected.
    std::thread::sleep(std::time::Duration::from_millis(25));
    run_sqlite3(&db_path, "INSERT INTO warm_t VALUES (2, 'ext-2');");
    assert!(!wal_path_for(&db_path).exists());
    assert_eq!(
        db.query("SELECT id, label FROM warm_t ORDER BY id;")
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Text("init".to_owned())],
            vec![Value::Integer(2), Value::Text("ext-2".to_owned())],
        ]
    );

    std::thread::sleep(std::time::Duration::from_millis(25));
    run_sqlite3(&db_path, "INSERT INTO warm_t VALUES (3, 'ext-3');");
    assert!(!wal_path_for(&db_path).exists());
    assert_eq!(
        db.query("SELECT id, label FROM warm_t ORDER BY id;")
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Text("init".to_owned())],
            vec![Value::Integer(2), Value::Text("ext-2".to_owned())],
            vec![Value::Integer(3), Value::Text("ext-3".to_owned())],
        ]
    );

    drop(db);
    cleanup(&db_path);
}

#[test]
fn pragma_busy_timeout_query_set_clamp_and_errors() {
    let db_path = temp_db_path("pragma_busy_timeout");
    cleanup(&db_path);

    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    assert_eq!(
        db.query("PRAGMA busy_timeout;").unwrap().rows,
        vec![vec![Value::Integer(0)]]
    );
    assert_eq!(
        db.query("PRAGMA busy_timeout = 2500;").unwrap().rows,
        vec![vec![Value::Integer(2500)]]
    );
    assert_eq!(
        db.query("PRAGMA busy_timeout;").unwrap().rows,
        vec![vec![Value::Integer(2500)]]
    );
    assert_eq!(
        db.query("PRAGMA busy_timeout = -42;").unwrap().rows,
        vec![vec![Value::Integer(0)]]
    );
    assert_eq!(
        db.query("PRAGMA busy_timeout;").unwrap().rows,
        vec![vec![Value::Integer(0)]]
    );
    assert!(db.query("PRAGMA busy_timeout = 'not_an_int';").is_err());

    drop(db);
    cleanup(&db_path);
}
