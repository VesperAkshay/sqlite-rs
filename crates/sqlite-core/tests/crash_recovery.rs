//! Crash-recovery matrix and SQLite hot-journal interoperability tests.

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use sqlite_core::__internal::{TransactionManager, TransactionState};
use sqlite_core::{
    DatabaseFile, FileJournalStore, JournalError, JournalStore, LockableStore, MemoryJournalStore,
    MemoryPageStore, PageId, PageSize, StorageError, Value, WritablePageStore,
};
use sqlite_storage::{LockLevel, PageStore};
use sqlite_types::{DatabaseHeader, TableLeafCell};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root should resolve")
}

fn oracle_path(name: &str) -> PathBuf {
    workspace_root().join("tests/fixtures").join(name)
}

fn run_sqlite(db_path: &Path, sql: &str) -> String {
    let sqlite = common::resolve_sqlite3_bin();
    let mut cmd = Command::new(&sqlite);
    cmd.arg(db_path).arg(sql);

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
        "sqlite3.exe failed (status={:?}):\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    String::from_utf8(output.stdout)
        .expect("sqlite3 output should be valid UTF-8")
        .replace("\r\n", "\n")
        .trim()
        .to_owned()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CrashAt {
    None,
    BeforeJournalSync,
    AfterJournalSyncBeforeDbWrite,
    DuringDbPageWrite { after_writes: usize },
    AfterDbFlushBeforeJournalDelete,
    AfterJournalDeleteBeforeSnapshot,
    DuringRecoveryWrite { fail_on_write: usize },
}

#[derive(Debug, Clone)]
struct SharedCrashDisk {
    db: MemoryPageStore,
    journal: MemoryJournalStore,
    crash_at: CrashAt,
    crashed: bool,
    journal_syncs: usize,
    db_writes: usize,
}

#[derive(Debug, Clone)]
struct CrashJournalHandle {
    shared: Arc<Mutex<SharedCrashDisk>>,
}

/// Wrapper keeping a local `DatabaseHeader` mirror so `PageStore::header(&self)` returns `&DatabaseHeader`.
#[derive(Debug, Clone)]
struct MirrorCrashDb {
    shared: Arc<Mutex<SharedCrashDisk>>,
    cached_header: DatabaseHeader,
}

impl MirrorCrashDb {
    fn new(shared: Arc<Mutex<SharedCrashDisk>>) -> Self {
        let cached_header = shared.lock().unwrap().db.header().clone();
        Self {
            shared,
            cached_header,
        }
    }
}

impl PageStore for MirrorCrashDb {
    fn header(&self) -> &DatabaseHeader {
        &self.cached_header
    }
    fn page_size(&self) -> PageSize {
        self.shared.lock().unwrap().db.page_size()
    }
    fn usable_size(&self) -> usize {
        self.shared.lock().unwrap().db.usable_size()
    }
    fn read_page(&self, page_id: PageId, buf: &mut [u8]) -> Result<(), StorageError> {
        self.shared.lock().unwrap().db.read_page(page_id, buf)
    }
    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        let mut disk = self.shared.lock().unwrap();
        if disk.crash_at == CrashAt::AfterJournalDeleteBeforeSnapshot
            && disk.db_writes > 0
            && !disk.journal.exists().unwrap_or(true)
        {
            disk.crashed = true;
            return Err(StorageError::Io(std::io::Error::other(
                "injected fault in post-commit snapshot bookkeeping",
            )));
        }
        disk.db.read_version_window()
    }
}

impl LockableStore for MirrorCrashDb {
    fn lock_level(&self) -> LockLevel {
        self.shared.lock().unwrap().db.lock_level()
    }

    fn acquire_lock(&mut self, target: LockLevel) -> Result<(), StorageError> {
        let mut disk = self.shared.lock().unwrap();
        if disk.crashed {
            return Err(StorageError::Io(std::io::Error::other("process crashed")));
        }
        disk.db.acquire_lock(target)?;
        self.cached_header = disk.db.header().clone();
        Ok(())
    }
}

impl WritablePageStore for MirrorCrashDb {
    fn is_writable(&self) -> bool {
        true
    }

    fn write_page(&mut self, page_id: PageId, data: &[u8]) -> Result<(), StorageError> {
        let mut disk = self.shared.lock().unwrap();
        if disk.crashed {
            return Err(StorageError::Io(std::io::Error::other("process crashed")));
        }
        disk.db_writes += 1;
        match disk.crash_at {
            CrashAt::AfterJournalSyncBeforeDbWrite => {
                disk.crashed = true;
                return Err(StorageError::Io(std::io::Error::other(
                    "simulated crash before DB write",
                )));
            }
            CrashAt::DuringDbPageWrite { after_writes } if disk.db_writes > after_writes => {
                disk.crashed = true;
                return Err(StorageError::Io(std::io::Error::other(
                    "simulated crash mid DB write",
                )));
            }
            CrashAt::DuringRecoveryWrite { fail_on_write } if disk.db_writes == fail_on_write => {
                disk.crashed = true;
                return Err(StorageError::Io(std::io::Error::other(
                    "simulated crash during recovery",
                )));
            }
            _ => {}
        }

        disk.db.write_page(page_id, data)?;
        self.cached_header = disk.db.header().clone();
        Ok(())
    }

    fn allocate_pages(&mut self, count: u32) -> Result<Vec<PageId>, StorageError> {
        let mut disk = self.shared.lock().unwrap();
        if disk.crashed || matches!(disk.crash_at, CrashAt::AfterJournalSyncBeforeDbWrite) {
            disk.crashed = true;
            return Err(StorageError::Io(std::io::Error::other(
                "simulated crash before DB allocate",
            )));
        }
        let ids = disk.db.allocate_pages(count)?;
        self.cached_header = disk.db.header().clone();
        Ok(ids)
    }

    fn truncate_pages(
        &mut self,
        page_count: u32,
        restored_page_one: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        let mut disk = self.shared.lock().unwrap();
        if disk.crashed {
            return Err(StorageError::Io(std::io::Error::other("process crashed")));
        }
        disk.db.truncate_pages(page_count, restored_page_one)?;
        self.cached_header = disk.db.header().clone();
        Ok(())
    }

    fn sync(&mut self) -> Result<(), StorageError> {
        if self.shared.lock().unwrap().crashed {
            return Err(StorageError::Io(std::io::Error::other("process crashed")));
        }
        Ok(())
    }
}

impl JournalStore for CrashJournalHandle {
    fn exists(&self) -> Result<bool, JournalError> {
        self.shared.lock().unwrap().journal.exists()
    }
    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
        self.shared.lock().unwrap().journal.read_all()
    }
    fn create_with_header(&mut self, header: &[u8]) -> Result<(), JournalError> {
        let mut disk = self.shared.lock().unwrap();
        if disk.crashed {
            return Err(JournalError::Io(std::io::Error::other("process crashed")));
        }
        disk.journal.create_with_header(header)
    }
    fn append(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let mut disk = self.shared.lock().unwrap();
        if disk.crashed {
            return Err(JournalError::Io(std::io::Error::other("process crashed")));
        }
        disk.journal.append(bytes)
    }
    fn write_at_start(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let mut disk = self.shared.lock().unwrap();
        if disk.crashed {
            return Err(JournalError::Io(std::io::Error::other("process crashed")));
        }
        disk.journal.write_at_start(bytes)
    }
    fn sync(&mut self) -> Result<(), JournalError> {
        let mut disk = self.shared.lock().unwrap();
        if disk.crashed {
            return Err(JournalError::Io(std::io::Error::other("process crashed")));
        }
        disk.journal_syncs += 1;
        if disk.crash_at == CrashAt::BeforeJournalSync {
            disk.crashed = true;
            return Err(JournalError::Io(std::io::Error::other(
                "simulated crash before journal sync",
            )));
        }
        disk.journal.sync()
    }
    fn remove(&mut self) -> Result<(), JournalError> {
        let mut disk = self.shared.lock().unwrap();
        if disk.crashed || disk.crash_at == CrashAt::AfterDbFlushBeforeJournalDelete {
            disk.crashed = true;
            return Err(JournalError::Io(std::io::Error::other(
                "simulated crash before journal remove",
            )));
        }
        disk.journal.remove()
    }
}

fn run_crash_scenario(crash_at: CrashAt) -> (Vec<TableLeafCell>, u32, bool) {
    let base_bytes = std::fs::read(oracle_path("record-oracle.db")).unwrap();
    let shared = Arc::new(Mutex::new(SharedCrashDisk {
        db: MemoryPageStore::from_bytes(base_bytes).unwrap(),
        journal: MemoryJournalStore::new(),
        crash_at,
        crashed: false,
        journal_syncs: 0,
        db_writes: 0,
    }));

    let root = PageId::new(2).unwrap();

    // Perform an abruptly terminated transaction (use `std::mem::forget` on Err
    // so `Drop` doesn't run clean teardown — simulating an abrupt process crash!).
    {
        let db = MirrorCrashDb::new(Arc::clone(&shared));
        let jrnl = CrashJournalHandle {
            shared: Arc::clone(&shared),
        };
        let mut tm = TransactionManager::open(db, jrnl, 16).unwrap();
        let mut tx = tm.begin().unwrap();
        for i in 2_i64..=30 {
            tx.insert_table_row(
                root,
                i * 10,
                &[
                    Value::Null,
                    Value::Integer(i),
                    Value::Integer(i + 1),
                    Value::Real(1.5),
                    Value::Text(format!("tx-row-{i:03}-{}", "x".repeat(24))),
                ],
            )
            .unwrap();
        }
        let res = tx.commit();
        if crash_at == CrashAt::None {
            assert_eq!(res.unwrap(), TransactionState::Committed);
        } else {
            assert!(res.is_err(), "expected simulated crash at {crash_at:?}");
        }
        // Simulate abrupt process death without running clean manager drop.
        std::mem::forget(tm);
    }

    // Reopen on the raw surviving disk bytes (with crashes disabled).
    {
        let mut disk = shared.lock().unwrap();
        disk.crash_at = CrashAt::None;
        disk.crashed = false;
    }
    let db = MirrorCrashDb::new(Arc::clone(&shared));
    let jrnl = CrashJournalHandle {
        shared: Arc::clone(&shared),
    };
    let mut tm = TransactionManager::open(db, jrnl, 16).unwrap();
    let rows = tm.read_table(root).unwrap();
    let page_count = tm.pager().page_count();
    let recovered_hot_journal = tm.last_recovery().journal_present;
    assert!(!tm.journal().exists().unwrap());
    (rows, page_count, recovered_hot_journal)
}

#[test]
fn crash_recovery_matrix_across_all_persistence_boundaries() {
    // 1. Crash before journal synchronization -> original DB remains valid.
    let (rows, pages, journal_present) = run_crash_scenario(CrashAt::BeforeJournalSync);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].rowid, 1);
    assert_eq!(pages, 2);
    assert!(journal_present);

    // 2. Crash after journal sync, before DB write -> original DB recoverable.
    let (rows, pages, journal_present) = run_crash_scenario(CrashAt::AfterJournalSyncBeforeDbWrite);
    assert_eq!(rows.len(), 1);
    assert_eq!(pages, 2);
    assert!(journal_present);

    // 3. Crash during DB page writes (after 1 page write, DB grew!) -> restores original + truncates.
    let (rows, pages, journal_present) =
        run_crash_scenario(CrashAt::DuringDbPageWrite { after_writes: 1 });
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].rowid, 1);
    assert_eq!(pages, 2);
    assert!(journal_present);

    // 4. Crash after all DB writes, before journal delete -> rolls back cleanly to pre-commit.
    let (rows, pages, journal_present) =
        run_crash_scenario(CrashAt::AfterDbFlushBeforeJournalDelete);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].rowid, 1);
    assert_eq!(pages, 2);
    assert!(journal_present);

    // 5. After successful commit -> new database state survives reopening.
    let (rows, pages, journal_present) = run_crash_scenario(CrashAt::None);
    assert_eq!(rows.len(), 30);
    assert!(pages > 2);
    assert!(!journal_present);
}

#[test]
fn crash_during_recovery_itself_can_be_safely_retried() {
    let base_bytes = std::fs::read(oracle_path("record-oracle.db")).unwrap();
    let shared = Arc::new(Mutex::new(SharedCrashDisk {
        db: MemoryPageStore::from_bytes(base_bytes).unwrap(),
        journal: MemoryJournalStore::new(),
        crash_at: CrashAt::DuringDbPageWrite { after_writes: 1 },
        crashed: false,
        journal_syncs: 0,
        db_writes: 0,
    }));
    let root = PageId::new(2).unwrap();

    // Crash mid-commit.
    {
        let db = MirrorCrashDb::new(Arc::clone(&shared));
        let jrnl = CrashJournalHandle {
            shared: Arc::clone(&shared),
        };
        let mut tm = TransactionManager::open(db, jrnl, 16).unwrap();
        let mut tx = tm.begin().unwrap();
        for i in 2_i64..=20 {
            tx.insert_table_row(
                root,
                i * 10,
                &[
                    Value::Null,
                    Value::Integer(i),
                    Value::Integer(i + 1),
                    Value::Real(1.5),
                    Value::Text(format!("row-{i:03}-{}", "r".repeat(20))),
                ],
            )
            .unwrap();
        }
        assert!(tx.commit().is_err());
        std::mem::forget(tm);
    }

    // Attempt recovery, but crash during recovery write #1!
    {
        let mut disk = shared.lock().unwrap();
        disk.db_writes = 0;
        disk.crashed = false;
        disk.crash_at = CrashAt::DuringRecoveryWrite { fail_on_write: 1 };
    }
    {
        let db = MirrorCrashDb::new(Arc::clone(&shared));
        let jrnl = CrashJournalHandle {
            shared: Arc::clone(&shared),
        };
        assert!(TransactionManager::open(db, jrnl, 16).is_err());
        assert!(shared.lock().unwrap().journal.exists().unwrap());
    }

    // Retry recovery with faults cleared -> succeeds and restores exact original database.
    {
        let mut disk = shared.lock().unwrap();
        disk.db_writes = 0;
        disk.crashed = false;
        disk.crash_at = CrashAt::None;
    }
    let db = MirrorCrashDb::new(Arc::clone(&shared));
    let jrnl = CrashJournalHandle {
        shared: Arc::clone(&shared),
    };
    let mut tm = TransactionManager::open(db, jrnl, 16).unwrap();
    assert!(tm.last_recovery().journal_present);
    assert_eq!(tm.pager().page_count(), 2);
    let rows = tm.read_table(root).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].rowid, 1);
}

#[test]
fn post_commit_snapshot_bookkeeping_error_never_rolls_back_durable_commit() {
    let base_bytes = std::fs::read(oracle_path("record-oracle.db")).unwrap();
    let shared = Arc::new(Mutex::new(SharedCrashDisk {
        db: MemoryPageStore::from_bytes(base_bytes).unwrap(),
        journal: MemoryJournalStore::new(),
        crash_at: CrashAt::None,
        crashed: false,
        journal_syncs: 0,
        db_writes: 0,
    }));
    let root = PageId::new(2).unwrap();

    // Commit a new row, injecting a failure in post-commit `record_committed_snapshot()`
    // AFTER `journal.remove()` has already succeeded.
    {
        let mut tm = TransactionManager::open(
            MirrorCrashDb::new(Arc::clone(&shared)),
            CrashJournalHandle {
                shared: Arc::clone(&shared),
            },
            16,
        )
        .unwrap();
        let mut tx = tm.begin().unwrap();
        tx.insert_table_row(
            root,
            42,
            &[Value::Integer(42), Value::Text("durable".into())],
        )
        .unwrap();
        shared.lock().unwrap().crash_at = CrashAt::AfterJournalDeleteBeforeSnapshot;
        let commit_res = tx.commit();
        assert!(
            matches!(commit_res, Ok(TransactionState::Committed)),
            "post-commit snapshot bookkeeping fault must not turn a durable commit into Err"
        );
        // `tx` was dropped here; `Drop` must NOT roll back the already-durable commit!
    }

    // Clear fault and reopen: committed row 42 must be present and intact.
    {
        let mut disk = shared.lock().unwrap();
        disk.crashed = false;
        disk.crash_at = CrashAt::None;
        assert!(
            !disk.journal.exists().unwrap(),
            "journal was already removed"
        );
    }
    let mut tm = TransactionManager::open(
        MirrorCrashDb::new(Arc::clone(&shared)),
        CrashJournalHandle {
            shared: Arc::clone(&shared),
        },
        16,
    )
    .unwrap();
    let rows = tm.read_table(root).unwrap();
    assert!(
        rows.iter().any(|r| r.rowid == 42),
        "durable commit must survive post-commit snapshot error without Drop rollback"
    );
}

#[test]
fn explicit_rollback_and_drop_rollback_preserve_original_database() {
    let temp_db = std::env::temp_dir().join("sqlite_rs_tx_rollback.db");
    std::fs::copy(oracle_path("record-oracle.db"), &temp_db).unwrap();
    let root = PageId::new(2).unwrap();

    {
        let mut tm = TransactionManager::open(
            DatabaseFile::open_read_write(&temp_db).unwrap(),
            FileJournalStore::for_database(&temp_db),
            16,
        )
        .unwrap();

        // Explicit rollback
        {
            let mut tx = tm.begin().unwrap();
            for i in 2_i64..=25 {
                tx.insert_table_row(
                    root,
                    i,
                    &[
                        Value::Null,
                        Value::Integer(i),
                        Value::Integer(0),
                        Value::Real(1.0),
                        Value::Text("abort".to_owned()),
                    ],
                )
                .unwrap();
            }
            assert_eq!(tx.read_table(root).unwrap().len(), 25);
            assert_eq!(tx.rollback().unwrap(), TransactionState::RolledBack);
        }
        assert_eq!(tm.read_table(root).unwrap().len(), 1);

        // Drop without commit
        {
            let mut tx = tm.begin().unwrap();
            tx.insert_table_row(
                root,
                99,
                &[
                    Value::Null,
                    Value::Integer(99),
                    Value::Integer(0),
                    Value::Real(1.0),
                    Value::Text("drop".to_owned()),
                ],
            )
            .unwrap();
        }
        assert_eq!(tm.read_table(root).unwrap().len(), 1);
    }

    assert_eq!(run_sqlite(&temp_db, "PRAGMA integrity_check;"), "ok");
    assert_eq!(run_sqlite(&temp_db, "SELECT COUNT(*) FROM records;"), "1");
    let _ = std::fs::remove_file(&temp_db);
}

#[test]
fn sqlite_replays_rust_hot_journal_and_interoperates_across_transactions() {
    let temp_db = std::env::temp_dir().join("sqlite_rs_hot_journal_interop.db");
    let temp_journal = sqlite_journal::journal_path_for(&temp_db);
    let _ = std::fs::remove_file(&temp_journal);
    std::fs::copy(oracle_path("record-oracle.db"), &temp_db).unwrap();
    let root = PageId::new(2).unwrap();

    // Part A: Rust creates a valid SQLite hot journal, partially mutates the DB file
    // (including growing DB pages and corrupting page 2 on disk), then "crashes".
    // Verify SQLite CLI automatically rolls back Rust's hot journal!
    {
        let orig_bytes = std::fs::read(&temp_db).unwrap();
        let nonce = 0xCAFE_BABE;
        let hdr = sqlite_journal::encode_journal_header(&sqlite_journal::JournalHeader {
            record_count: 2,
            nonce,
            initial_db_pages: 2,
            sector_size: sqlite_journal::DEFAULT_SECTOR_SIZE,
            page_size: 512,
        })
        .unwrap();

        let mut jrnl = FileJournalStore::for_database(&temp_db);
        jrnl.create_with_header(&hdr).unwrap();
        jrnl.append(&sqlite_journal::encode_journal_record(
            PageId::new(1).unwrap(),
            &orig_bytes[..512],
            nonce,
        ))
        .unwrap();
        jrnl.append(&sqlite_journal::encode_journal_record(
            PageId::new(2).unwrap(),
            &orig_bytes[512..1024],
            nonce,
        ))
        .unwrap();
        jrnl.sync().unwrap();

        // Simulate partial/dirty DB growth + overwrite after journal sync.
        let mut db = DatabaseFile::open_read_write(&temp_db).unwrap();
        db.allocate_pages(2).unwrap();
        let garbage = vec![0xAA_u8; 512];
        db.write_page(PageId::new(2).unwrap(), &garbage).unwrap();
        db.sync().unwrap();
    }

    // SQLite opens the DB + hot journal, rolls back automatically, and passes integrity_check!
    assert_eq!(run_sqlite(&temp_db, "PRAGMA integrity_check;"), "ok");
    assert_eq!(run_sqlite(&temp_db, "SELECT COUNT(*) FROM records;"), "1");
    assert!(!temp_journal.exists());

    // Part B: Rust commits a multi-page transaction -> SQLite commits another -> Rust reads both.
    {
        let mut tm = TransactionManager::open(
            DatabaseFile::open_read_write(&temp_db).unwrap(),
            FileJournalStore::for_database(&temp_db),
            64,
        )
        .unwrap();
        let mut tx = tm.begin().unwrap();
        for i in 2_i64..=35 {
            tx.insert_table_row(
                root,
                i * 10,
                &[
                    Value::Null,
                    Value::Integer(i),
                    Value::Integer(i + 1),
                    Value::Real(2.5),
                    Value::Text(format!("rust-tx-{i:03}-{}", "k".repeat(20))),
                ],
            )
            .unwrap();
        }
        assert_eq!(tx.commit().unwrap(), TransactionState::Committed);
    }

    assert_eq!(run_sqlite(&temp_db, "PRAGMA integrity_check;"), "ok");
    run_sqlite(
        &temp_db,
        "BEGIN; INSERT INTO records(rowid, a, b, c, d, e) VALUES (5000, NULL, 50, 51, 9.5, 'sqlite-tx'); COMMIT;",
    );
    assert_eq!(run_sqlite(&temp_db, "PRAGMA integrity_check;"), "ok");

    let mut tm = TransactionManager::open(
        DatabaseFile::open_read_write(&temp_db).unwrap(),
        FileJournalStore::for_database(&temp_db),
        16,
    )
    .unwrap();
    let rows = tm.read_table(root).unwrap();
    assert_eq!(rows.len(), 36);
    assert_eq!(rows[0].rowid, 1);
    assert_eq!(rows[35].rowid, 5000);
    assert_eq!(rows[35].values[4], Value::Text("sqlite-tx".to_owned()));

    drop(tm);
    let _ = std::fs::remove_file(&temp_db);
    let _ = std::fs::remove_file(&temp_journal);
}
