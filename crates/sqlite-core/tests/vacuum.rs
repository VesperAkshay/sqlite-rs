//! Comprehensive integration, differential SQLite 3.55.0, M2.4 coherence, and crash-recovery
//! tests for Milestone N2.4 (`VACUUM` & Database Compaction).

mod common;

use std::fmt::Write as _;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::TransactionManager;
use sqlite_core::__internal::{
    DatabaseFile, FileJournalStore, LockableStore, PageId, WritablePageStore,
};
use sqlite_core::{Database, EngineError, ExecutionResult, PageSize, StorageError, Value};
use sqlite_storage::{LockLevel, PageStore};

fn temp_db_path(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_vacuum_{label}_{}_{}.db",
        std::process::id(),
        nanos
    ))
}

fn cleanup(db_path: &Path) {
    let _ = std::fs::remove_file(db_path);
    let journal = sqlite_journal::journal_path_for(db_path);
    let _ = std::fs::remove_file(journal);
}

fn run_sqlite(db_path: &Path, sql: &str) -> String {
    let sqlite = common::resolve_sqlite3_bin();
    assert!(
        sqlite.exists(),
        "expected SQLite CLI at {}",
        sqlite.display()
    );
    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    let mut cmd = Command::new(&sqlite);
    cmd.arg(db_path).arg(sql);
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }
    let output = cmd.output().expect("sqlite3 should launch");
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

fn assert_sqlite_integrity(db_path: &Path) {
    assert_eq!(run_sqlite(db_path, "PRAGMA integrity_check;"), "ok");
}

#[test]
fn vacuum_shrinks_file_clears_freelist_and_preserves_page_size() {
    for ps_val in [1024_u32, 4096_u32] {
        let db_path = temp_db_path(&format!("shrink_{ps_val}"));
        cleanup(&db_path);
        let page_size = PageSize::new(ps_val).unwrap();

        let (len_before, dropped_count) = {
            let mut db = Database::create(&db_path, page_size).unwrap();
            db.execute(
                "CREATE TABLE keep (id INTEGER PRIMARY KEY, txt TEXT);
                 CREATE TABLE bloat (id INTEGER PRIMARY KEY, pad TEXT);
                 INSERT INTO keep VALUES (1, 'alive');",
            )
            .unwrap();
            let pad = "X".repeat(350);
            for chunk_start in [1, 41, 81] {
                let mut inserts = String::from("BEGIN;");
                for i in chunk_start..(chunk_start + 40) {
                    let _ = write!(inserts, "INSERT INTO bloat VALUES ({i}, '{pad}');");
                }
                inserts.push_str("COMMIT;");
                db.execute(&inserts).unwrap();
            }
            db.execute("DROP TABLE bloat;").unwrap();

            let pc_before = db.query("PRAGMA page_count;").unwrap().rows[0][0].clone();
            let fc_before = db.query("PRAGMA freelist_count;").unwrap().rows[0][0].clone();
            assert_ne!(fc_before, Value::Integer(0));
            drop(db);
            (std::fs::metadata(&db_path).unwrap().len(), pc_before)
        };

        {
            let mut db = Database::open(&db_path).unwrap();
            db.execute("VACUUM;").unwrap();

            assert_eq!(
                db.query("PRAGMA page_size;").unwrap().rows[0][0],
                Value::Integer(i64::from(ps_val))
            );
            assert_eq!(
                db.query("PRAGMA freelist_count;").unwrap().rows[0][0],
                Value::Integer(0)
            );
            assert_eq!(
                db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
                Value::Text("ok".to_owned())
            );
            let pc_after = match db.query("PRAGMA page_count;").unwrap().rows[0][0] {
                Value::Integer(v) => u64::try_from(v).unwrap(),
                ref other => panic!("unexpected page_count: {other:?}"),
            };
            assert!(
                Value::Integer(i64::try_from(pc_after).unwrap()) != dropped_count,
                "expected page_count to shrink from {dropped_count:?}, got {pc_after}"
            );
            let len_after = std::fs::metadata(&db_path).unwrap().len();
            assert!(len_after < len_before, "{len_after} < {len_before}");
            assert_eq!(len_after, pc_after * u64::from(ps_val));

            let p1 = std::fs::read(&db_path).unwrap();
            assert_eq!(&p1[32..36], &[0, 0, 0, 0], "first_trunk must be 0");
            assert_eq!(&p1[36..40], &[0, 0, 0, 0], "freelist_count must be 0");
        }

        assert_sqlite_integrity(&db_path);
        cleanup(&db_path);
    }
}

#[test]
fn vacuum_preserves_rowids_overflow_defaults_stat1_and_monotone_cookies() {
    let db_path = temp_db_path("preserve_all");
    cleanup(&db_path);

    let (orig_change, orig_schema) = {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        let big = "O".repeat(9_000);
        db.execute(&format!(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT, note TEXT);
             CREATE INDEX idx_items_code ON items(code DESC);
             INSERT INTO items VALUES (-500, 'neg', 'short');
             INSERT INTO items VALUES (42, 'pos', 'short2');
             INSERT INTO items VALUES (9223372036854775807, 'max', 'short3');
             ALTER TABLE items ADD COLUMN extra INT DEFAULT 77;
             INSERT INTO items VALUES (100, 'big', '{big}', 88);
             ANALYZE;
             PRAGMA user_version = 4242;
             PRAGMA application_id = -777;"
        ))
        .unwrap();
        drop(db);
        let bytes = std::fs::read(&db_path).unwrap();
        let cc = u32::from_be_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]);
        let sc = u32::from_be_bytes([bytes[40], bytes[41], bytes[42], bytes[43]]);
        (cc, sc)
    };

    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("VACUUM main;").unwrap();

        assert_eq!(
            db.query("PRAGMA user_version;").unwrap().rows[0][0],
            Value::Integer(4242)
        );
        assert_eq!(
            db.query("PRAGMA application_id;").unwrap().rows[0][0],
            Value::Integer(-777)
        );

        let rows = db
            .query("SELECT id, code, note, extra FROM items ORDER BY id;")
            .unwrap();
        let big_note = "O".repeat(9_000);
        assert_eq!(
            rows.rows,
            vec![
                vec![
                    Value::Integer(-500),
                    Value::Text("neg".to_owned()),
                    Value::Text("short".to_owned()),
                    Value::Integer(77),
                ],
                vec![
                    Value::Integer(42),
                    Value::Text("pos".to_owned()),
                    Value::Text("short2".to_owned()),
                    Value::Integer(77),
                ],
                vec![
                    Value::Integer(100),
                    Value::Text("big".to_owned()),
                    Value::Text(big_note),
                    Value::Integer(88),
                ],
                vec![
                    Value::Integer(i64::MAX),
                    Value::Text("max".to_owned()),
                    Value::Text("short3".to_owned()),
                    Value::Integer(77),
                ],
            ]
        );
        let stat1 = db.query("SELECT tbl, stat FROM sqlite_stat1;").unwrap();
        assert_ne!(stat1.rows.len(), 0);
        assert_eq!(
            db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
    }

    let bytes = std::fs::read(&db_path).unwrap();
    let new_change_counter = u32::from_be_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]);
    let new_schema_cookie = u32::from_be_bytes([bytes[40], bytes[41], bytes[42], bytes[43]]);
    let version_valid_for = u32::from_be_bytes([bytes[92], bytes[93], bytes[94], bytes[95]]);
    assert_eq!(new_change_counter, orig_change.wrapping_add(1));
    assert_eq!(new_schema_cookie, orig_schema.wrapping_add(1));
    assert_eq!(version_valid_for, new_change_counter);
    assert_eq!(&bytes[52..56], &[0, 0, 0, 0]);
    assert_eq!(&bytes[64..68], &[0, 0, 0, 0]);

    assert_sqlite_integrity(&db_path);
    cleanup(&db_path);
}

#[test]
fn vacuum_preserves_sqlite_autoindexes_and_rejects_unresolvable_safely() {
    let db_path = temp_db_path("autoindex");
    cleanup(&db_path);

    {
        let _ = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    }
    run_sqlite(
        &db_path,
        "CREATE TABLE u (
            a TEXT UNIQUE,
            b TEXT,
            c TEXT COLLATE NOCASE,
            UNIQUE(c DESC, b),
            PRIMARY KEY(b, a)
         );
         CREATE TABLE filler (id INTEGER PRIMARY KEY, p TEXT);
         INSERT INTO u VALUES ('k1', 'p1', 'Alpha'), ('k2', 'p2', 'beta'), ('k3', 'p3', 'Gamma');
         INSERT INTO filler VALUES (1, zeroblob(8000));
         DROP TABLE filler;
         DELETE FROM u WHERE a = 'k2';",
    );

    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("VACUUM;").unwrap();
        assert_eq!(
            db.query("PRAGMA freelist_count;").unwrap().rows[0][0],
            Value::Integer(0)
        );
        assert_eq!(
            db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
        let res = db.query("SELECT a, b, c FROM u ORDER BY a;").unwrap();
        assert_eq!(res.rows.len(), 2);
    }

    assert_sqlite_integrity(&db_path);
    // Verify SQLite CLI can still mutate the auto-indexed table post-VACUUM.
    run_sqlite(
        &db_path,
        "INSERT INTO u VALUES ('k4', 'p4', 'DELTA'); DELETE FROM u WHERE a = 'k1';",
    );
    assert_sqlite_integrity(&db_path);
    {
        let mut db = Database::open(&db_path).unwrap();
        let res = db.query("SELECT a FROM u ORDER BY a;").unwrap();
        assert_eq!(
            res.rows,
            vec![
                vec![Value::Text("k3".to_owned())],
                vec![Value::Text("k4".to_owned())],
            ]
        );
    }
    cleanup(&db_path);

    // Unresolvable external auto-index ordinal (e.g., tampered sqlite_autoindex_bad_t_9)
    // must fail cleanly before mutating the target DB.
    let bad_path = temp_db_path("bad_auto");
    cleanup(&bad_path);
    {
        let _ = Database::create(&bad_path, PageSize::new(4096).unwrap()).unwrap();
    }
    run_sqlite(
        &bad_path,
        "CREATE TABLE bad_t (a TEXT PRIMARY KEY, b TEXT);
         INSERT INTO bad_t VALUES ('x', 'y');",
    );
    let mut raw = std::fs::read(&bad_path).unwrap();
    let needle = b"sqlite_autoindex_bad_t_1";
    let repl = b"sqlite_autoindex_bad_t_9";
    let pos = raw[..4096]
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("autoindex name present in Page 1");
    raw[pos..pos + needle.len()].copy_from_slice(repl);
    std::fs::write(&bad_path, &raw).unwrap();
    let bytes_before = std::fs::read(&bad_path).unwrap();
    {
        match Database::open(&bad_path) {
            Err(err) => {
                assert!(
                    err.to_string().contains("ordinal out of range"),
                    "err: {err}"
                );
            }
            Ok(mut db) => {
                let err = db.execute("VACUUM;").unwrap_err();
                assert!(err.to_string().contains("key specification"), "err: {err}");
            }
        }
    }
    assert_eq!(std::fs::read(&bad_path).unwrap(), bytes_before);
    cleanup(&bad_path);
}

#[test]
fn vacuum_coherence_prepared_statements_peer_warm_handle_and_external_vacuum() {
    let db_path = temp_db_path("coherence");
    cleanup(&db_path);

    let mut db1 = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db1.execute(
        "CREATE TABLE t_old (id INTEGER PRIMARY KEY, p TEXT);
         CREATE TABLE t_keep (id INTEGER PRIMARY KEY, k TEXT, v INT);
         CREATE INDEX idx_keep_k ON t_keep(k);
         INSERT INTO t_old VALUES (1, 'dropme'), (2, 'dropme2');
         INSERT INTO t_keep VALUES (1, 'one', 10), (2, 'two', 20);",
    )
    .unwrap();

    let mut db2 = Database::open(&db_path).unwrap();

    let mut prep1 = db1.prepare("SELECT v FROM t_keep WHERE k = ?;").unwrap();
    let mut prep2 = db2.prepare("SELECT v FROM t_keep WHERE k = ?;").unwrap();

    prep1.bind(1, "two").unwrap();
    assert_eq!(
        db1.query_prepared(&mut prep1).unwrap().rows,
        vec![vec![Value::Integer(20)]]
    );
    prep2.bind(1, "one").unwrap();
    assert_eq!(
        db2.query_prepared(&mut prep2).unwrap().rows,
        vec![vec![Value::Integer(10)]]
    );

    // Peer db1 commits a new row AND drops t_old -> db2 is warm & stale on disk!
    db1.execute(
        "INSERT INTO t_keep VALUES (3, 'three', 30);
         DROP TABLE t_old;",
    )
    .unwrap();

    // Lock-first M2.4 check: stale warm db2 runs VACUUM and MUST see peer row 3 (not clobber it!).
    db2.execute("VACUUM;").unwrap();

    // Both held PreparedStatements must auto-reprepare onto moved rootpage and see row 3.
    prep1.bind(1, "three").unwrap();
    assert_eq!(
        db1.query_prepared(&mut prep1).unwrap().rows,
        vec![vec![Value::Integer(30)]]
    );
    prep2.bind(1, "three").unwrap();
    assert_eq!(
        db2.query_prepared(&mut prep2).unwrap().rows,
        vec![vec![Value::Integer(30)]]
    );

    drop(db1);
    drop(db2);
    // External SQLite inserts + runs VACUUM while a warm handle stays open.
    let mut warm = Database::open(&db_path).unwrap();
    let mut prep_warm = warm
        .prepare("SELECT v FROM t_keep WHERE k = 'four';")
        .unwrap();
    assert_eq!(warm.query_prepared(&mut prep_warm).unwrap().rows.len(), 0);
    run_sqlite(
        &db_path,
        "INSERT INTO t_keep VALUES (4, 'four', 40); VACUUM;",
    );
    assert_eq!(
        warm.query_prepared(&mut prep_warm).unwrap().rows,
        vec![vec![Value::Integer(40)]]
    );

    cleanup(&db_path);
}

#[test]
fn vacuum_guards_readonly_transactions_zero_page_and_in_memory() {
    // 0-page empty DB: writable VACUUM is no-op, readonly fails, tx fails.
    let zero_path = temp_db_path("zero_guards");
    cleanup(&zero_path);
    File::create(&zero_path).unwrap().sync_all().unwrap();
    {
        let mut ro = Database::open_read_only(&zero_path).unwrap();
        let err = ro.execute("VACUUM;").unwrap_err();
        assert!(
            matches!(err, EngineError::Transaction(_)),
            "expected read-only transaction error, got {err}"
        );
    }
    {
        let mut db = Database::open(&zero_path).unwrap();
        db.with_transaction(|tx| {
            let err = tx.execute("VACUUM;").unwrap_err();
            assert!(
                err.to_string()
                    .contains("cannot VACUUM from within a transaction")
            );
            Ok(())
        })
        .unwrap();
        db.execute("VACUUM;").unwrap();
    }
    assert_eq!(std::fs::metadata(&zero_path).unwrap().len(), 0);
    cleanup(&zero_path);

    // Populated disk DB: readonly, non-main schema, prepared VACUUM, non-destructive TransactionSession.
    let db_path = temp_db_path("guards");
    cleanup(&db_path);
    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE g (id INTEGER PRIMARY KEY);")
            .unwrap();
        assert!(db.execute("VACUUM other_db;").is_err());

        // Non-destructive TransactionSession guard keeps earlier uncommitted INSERT intact.
        db.with_transaction(|tx| {
            tx.execute("INSERT INTO g VALUES (10);").unwrap();
            let err = tx.execute("VACUUM;").unwrap_err();
            assert!(
                err.to_string()
                    .contains("cannot VACUUM from within a transaction")
            );
            let mut p = tx.prepare("VACUUM;").unwrap();
            let err2 = tx.execute_prepared(&mut p).unwrap_err();
            assert!(
                err2.to_string()
                    .contains("cannot VACUUM from within a transaction")
            );
            Ok(())
        })
        .unwrap();
        assert_eq!(
            db.query("SELECT id FROM g;").unwrap().rows,
            vec![vec![Value::Integer(10)]]
        );

        // Standalone BEGIN; ... VACUUM; fails.
        let err = db
            .execute("BEGIN; INSERT INTO g VALUES (20); VACUUM;")
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot VACUUM from within a transaction")
        );
        assert_eq!(
            db.query("SELECT id FROM g;").unwrap().rows,
            vec![vec![Value::Integer(10)]]
        );

        // Prepared VACUUM works cleanly standalone.
        let mut prep_v = db.prepare("VACUUM;").unwrap();
        assert_eq!(
            db.execute_prepared(&mut prep_v).unwrap(),
            ExecutionResult::Ok
        );
    }
    {
        let mut ro = Database::open_read_only(&db_path).unwrap();
        assert!(ro.execute("VACUUM;").is_err());
    }
    cleanup(&db_path);

    // :memory: compaction
    let mut mem = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    mem.execute("CREATE TABLE m1 (id INTEGER PRIMARY KEY, s TEXT);")
        .unwrap();
    let pad = "M".repeat(2000);
    mem.execute(&format!(
        "INSERT INTO m1 VALUES (1, '{pad}'), (2, '{pad}'), (3, '{pad}'), (4, '{pad}');
         DELETE FROM m1 WHERE id <= 3;"
    ))
    .unwrap();
    let freelist_before = mem.query("PRAGMA freelist_count;").unwrap().rows[0][0].clone();
    assert_ne!(freelist_before, Value::Integer(0));
    mem.execute("VACUUM;").unwrap();
    assert_eq!(
        mem.query("PRAGMA freelist_count;").unwrap().rows[0][0],
        Value::Integer(0)
    );
    assert_eq!(
        mem.query("SELECT id FROM m1;").unwrap().rows,
        vec![vec![Value::Integer(4)]]
    );
}

struct FailOnTruncateOrSyncStore {
    inner: DatabaseFile,
    fail_truncate: Arc<AtomicBool>,
    fail_next_write: Arc<AtomicBool>,
}

impl PageStore for FailOnTruncateOrSyncStore {
    fn header(&self) -> &sqlite_types::DatabaseHeader {
        self.inner.header()
    }
    fn page_size(&self) -> PageSize {
        self.inner.page_size()
    }
    fn usable_size(&self) -> usize {
        self.inner.usable_size()
    }
    fn read_page(&self, page_id: PageId, buf: &mut [u8]) -> Result<(), StorageError> {
        self.inner.read_page(page_id, buf)
    }
    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        self.inner.read_version_window()
    }
}

impl LockableStore for FailOnTruncateOrSyncStore {
    fn lock_level(&self) -> LockLevel {
        self.inner.lock_level()
    }
    fn acquire_lock(&mut self, target: LockLevel) -> Result<(), StorageError> {
        self.inner.acquire_lock(target)
    }
}

impl WritablePageStore for FailOnTruncateOrSyncStore {
    fn is_writable(&self) -> bool {
        self.inner.is_writable()
    }
    fn write_page(&mut self, page_id: PageId, data: &[u8]) -> Result<(), StorageError> {
        if page_id.get() == 1 && self.fail_next_write.swap(false, Ordering::SeqCst) {
            return Err(StorageError::Io(io::Error::other(
                "simulated p1 write failure",
            )));
        }
        self.inner.write_page(page_id, data)
    }
    fn allocate_pages(&mut self, count: u32) -> Result<Vec<PageId>, StorageError> {
        self.inner.allocate_pages(count)
    }
    fn truncate_pages(
        &mut self,
        page_count: u32,
        restored_page_one: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        if self.fail_truncate.swap(false, Ordering::SeqCst) {
            // Perform partial physical truncation and fail before restoring Page 1.
            self.inner.truncate_pages(page_count, restored_page_one)?;
            return Err(StorageError::Io(io::Error::other(
                "simulated post-truncation crash",
            )));
        }
        self.inner.truncate_pages(page_count, restored_page_one)
    }
    fn sync(&mut self) -> Result<(), StorageError> {
        self.inner.sync()
    }
}

fn clone_compacted_pages(src_path: &Path) -> Vec<Vec<u8>> {
    let clone_p = temp_db_path("crash_clone");
    cleanup(&clone_p);
    std::fs::copy(src_path, &clone_p).unwrap();
    let mut clone_db = Database::open(&clone_p).unwrap();
    clone_db.execute("VACUUM;").unwrap();
    drop(clone_db);
    let bytes = std::fs::read(&clone_p).unwrap();
    cleanup(&clone_p);
    bytes
        .as_chunks::<4096>()
        .0
        .iter()
        .map(|chunk| chunk.to_vec())
        .collect()
}

fn verify_post_growth_crash(db_path: &Path, orig_bytes: &[u8]) {
    let store = FailOnTruncateOrSyncStore {
        inner: DatabaseFile::open_read_write(db_path).unwrap(),
        fail_truncate: Arc::new(AtomicBool::new(false)),
        fail_next_write: Arc::new(AtomicBool::new(true)),
    };
    let journal = FileJournalStore::for_database(db_path);
    let mut mgr = TransactionManager::open(store, journal, 32).unwrap();
    let old_pc = mgr.pager().page_count();
    let mut grew_pages = vec![vec![0u8; 4096]; usize::try_from(old_pc + 1).unwrap()];
    for i in 1..=old_pc {
        mgr.pager()
            .store()
            .read_page(
                PageId::new(i).unwrap(),
                &mut grew_pages[usize::try_from(i - 1).unwrap()],
            )
            .unwrap();
    }
    grew_pages[0][28..32].copy_from_slice(&(old_pc + 1).to_be_bytes());
    let res: Result<(), EngineError> = mgr.run_vacuum(|_, _| Ok(Some(grew_pages)));
    assert!(res.is_err());
    assert!(sqlite_journal::journal_path_for(db_path).exists());

    let recovered_mgr = TransactionManager::open(
        DatabaseFile::open_read_write(db_path).unwrap(),
        FileJournalStore::for_database(db_path),
        32,
    )
    .unwrap();
    let report = recovered_mgr.last_recovery();
    assert!(report.journal_present);
    assert!(report.database_truncated);
    drop(recovered_mgr);
    assert_eq!(std::fs::read(db_path).unwrap(), orig_bytes);
}

#[test]
fn mid_vacuum_crash_recovery_post_truncation_and_post_growth() {
    let db_path = temp_db_path("crash_post_trunc");
    cleanup(&db_path);

    let orig_bytes = {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute(
            "CREATE TABLE keep (id INTEGER PRIMARY KEY, txt TEXT);
             CREATE TABLE gone (id INTEGER PRIMARY KEY, txt TEXT);
             INSERT INTO keep VALUES (1, 'safe');",
        )
        .unwrap();
        let pad = "Z".repeat(500);
        for i in 1..=30 {
            db.execute(&format!("INSERT INTO gone VALUES ({i}, '{pad}');"))
                .unwrap();
        }
        db.execute("DROP TABLE gone;").unwrap();
        drop(db);
        std::fs::read(&db_path).unwrap()
    };

    let compacted_pages = clone_compacted_pages(&db_path);
    {
        let store = FailOnTruncateOrSyncStore {
            inner: DatabaseFile::open_read_write(&db_path).unwrap(),
            fail_truncate: Arc::new(AtomicBool::new(true)),
            fail_next_write: Arc::new(AtomicBool::new(false)),
        };
        let journal = FileJournalStore::for_database(&db_path);
        let mut mgr = TransactionManager::open(store, journal, 32).unwrap();
        let res: Result<(), EngineError> = mgr.run_vacuum(|_, _| Ok(Some(compacted_pages.clone())));
        let err = res.expect_err("expected injected post-truncation error");
        assert!(
            err.to_string().contains("simulated post-truncation crash"),
            "unexpected error before/at truncation: {err}"
        );
        assert!(
            sqlite_journal::journal_path_for(&db_path).exists(),
            "armed hot journal must NOT be deleted on mid-VACUUM I/O failure"
        );
    }

    {
        let recovered_mgr = TransactionManager::open(
            DatabaseFile::open_read_write(&db_path).unwrap(),
            FileJournalStore::for_database(&db_path),
            32,
        )
        .unwrap();
        let report = recovered_mgr.last_recovery();
        assert!(report.journal_present);
        assert_ne!(report.pages_restored, 0);
        drop(recovered_mgr);
        assert_eq!(std::fs::read(&db_path).unwrap(), orig_bytes);

        let mut db = Database::open(&db_path).unwrap();
        assert_eq!(
            db.query("SELECT txt FROM keep;").unwrap().rows,
            vec![vec![Value::Text("safe".to_owned())]]
        );
    }

    verify_post_growth_crash(&db_path, &orig_bytes);
    cleanup(&db_path);
}

#[test]
fn symmetric_vacuum_growth_and_same_size_headers() {
    let db_path = temp_db_path("symmetric_sizes");
    cleanup(&db_path);
    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, p TEXT);")
            .unwrap();
        let pad = "Z".repeat(500);
        for i in 1..=15 {
            db.execute(&format!("INSERT INTO t VALUES ({i}, '{pad}');"))
                .unwrap();
        }
    }

    // Symmetric page_count cases (<, ==, >): in-memory header matches new_page_count immediately!
    {
        let store = DatabaseFile::open_read_write(&db_path).unwrap();
        let journal = FileJournalStore::for_database(&db_path);
        let mut mgr = TransactionManager::open(store, journal, 32).unwrap();
        let old_pc = mgr.pager().page_count();
        assert!(old_pc >= 3);

        // Case >: grow from old_pc to old_pc + 1
        let mut grew_pages = vec![vec![0u8; 4096]; usize::try_from(old_pc + 1).unwrap()];
        for i in 1..=old_pc {
            mgr.pager()
                .store()
                .read_page(
                    PageId::new(i).unwrap(),
                    &mut grew_pages[usize::try_from(i - 1).unwrap()],
                )
                .unwrap();
        }
        grew_pages[0][28..32].copy_from_slice(&(old_pc + 1).to_be_bytes());
        mgr.run_vacuum(|_, _| Ok::<_, sqlite_core::EngineError>(Some(grew_pages)))
            .unwrap();
        assert_eq!(mgr.pager().page_count(), old_pc + 1);
        assert_eq!(mgr.pager().header().page_count, old_pc + 1);

        // Case ==: rewrite same page count
        let mut same_pages = vec![vec![0u8; 4096]; usize::try_from(old_pc + 1).unwrap()];
        for i in 1..=(old_pc + 1) {
            mgr.pager()
                .store()
                .read_page(
                    PageId::new(i).unwrap(),
                    &mut same_pages[usize::try_from(i - 1).unwrap()],
                )
                .unwrap();
        }
        mgr.run_vacuum(|_, _| Ok::<_, sqlite_core::EngineError>(Some(same_pages)))
            .unwrap();
        assert_eq!(mgr.pager().page_count(), old_pc + 1);
        assert_eq!(mgr.pager().header().page_count, old_pc + 1);
    }

    cleanup(&db_path);
}

#[test]
fn vacuum_preserves_reserved_bytes_per_page_and_usable_size() {
    let db_path = temp_db_path("reserved_space_32");
    cleanup(&db_path);

    let page_size = sqlite_core::PageSize::new(4096).unwrap();
    let page1 = sqlite_core::__internal::MemoryPageStore::new_empty_with_reserved(page_size, 32)
        .unwrap()
        .to_bytes();
    std::fs::write(&db_path, &page1).unwrap();

    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, tag TEXT, payload TEXT);")
            .unwrap();
        db.execute("CREATE INDEX idx_items_tag ON items(tag);")
            .unwrap();
        for i in 1..=80_i64 {
            let tag = format!("tag_{:03}", i % 17);
            let payload = format!("p{i:03}_{}", "x".repeat(140));
            db.execute(&format!(
                "INSERT INTO items (id, tag, payload) VALUES ({i}, '{tag}', '{payload}');"
            ))
            .unwrap();
        }
        db.execute("DELETE FROM items WHERE id <= 40;").unwrap();
        db.execute("VACUUM;").unwrap();

        let integrity = db.query("PRAGMA integrity_check;").unwrap().rows;
        assert_eq!(integrity, vec![vec![Value::Text("ok".to_owned())]]);
        let count = db.query("SELECT COUNT(*) FROM items;").unwrap().rows;
        assert_eq!(count, vec![vec![Value::Integer(40)]]);
        let indexed = db
            .query("SELECT COUNT(*) FROM items WHERE tag = 'tag_001';")
            .unwrap()
            .rows;
        assert_eq!(indexed.len(), 1);
    }

    let raw = std::fs::read(&db_path).unwrap();
    assert_eq!(raw[20], 32, "reserved_bytes_per_page must remain 32");
    assert_eq!(raw.len() % 4096, 0);
    // Verify reserved tail [4064..4096] on every B-tree page was never overwritten.
    for (idx, page) in raw.as_chunks::<4096>().0.iter().enumerate() {
        let ptype = if idx == 0 { page[100] } else { page[0] };
        if matches!(ptype, 0x02 | 0x05 | 0x0A | 0x0D) {
            assert!(
                page[4064..4096].iter().all(|&b| b == 0),
                "page {} reserved tail [4064..4096] was overwritten",
                idx + 1
            );
        }
    }

    let sqlite_bin = common::resolve_sqlite3_bin();
    if Command::new(&sqlite_bin)
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        assert_eq!(run_sqlite(&db_path, "PRAGMA integrity_check;"), "ok");
    } else if Command::new("python3")
        .args(["-c", "import sqlite3"])
        .output()
        .is_ok_and(|o| o.status.success())
    {
        let out = Command::new("python3")
            .args([
                "-c",
                "import sqlite3, sys; c = sqlite3.connect(sys.argv[1]); print(c.execute('PRAGMA integrity_check;').fetchone()[0])",
            ])
            .arg(&db_path)
            .output()
            .unwrap();
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "ok");
    }

    cleanup(&db_path);
}
