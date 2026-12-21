//! Concurrency, 5-state locking, cross-process OS locks, and SQLite hot-journal recovery tests.

mod common;

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlite_core::__internal::{TransactionManager, TransactionState};
use sqlite_core::{
    DatabaseFile, FileJournalStore, JournalError, JournalStore, LockableStore, MemoryJournalStore,
    MemoryPageStore, PageId, StorageError, TransactionError, Value,
};
use sqlite_journal::journal_path_for;
use sqlite_storage::{LockLevel, PageStore};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root should resolve")
}

fn oracle_path(name: &str) -> PathBuf {
    workspace_root().join("tests/fixtures").join(name)
}

fn sqlite_cmd(db_path: &Path) -> Command {
    let sqlite = common::resolve_sqlite3_bin();
    let mut cmd = Command::new(&sqlite);
    cmd.arg(db_path);

    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }
    cmd
}

fn run_sqlite(db_path: &Path, sql: &str) -> String {
    let output = sqlite_cmd(db_path)
        .arg(sql)
        .output()
        .expect("sqlite3.exe should launch");
    assert!(
        output.status.success(),
        "sqlite3.exe failed (status={:?}):\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .replace("\r\n", "\n")
        .trim()
        .to_owned()
}

#[derive(Debug, Clone, Default)]
struct SharedMemoryJournal {
    inner: Arc<Mutex<MemoryJournalStore>>,
    // Simulate a commit removing the journal between the unlocked probe and SHARED.
    stale_probe: Arc<std::sync::atomic::AtomicBool>,
}

impl JournalStore for SharedMemoryJournal {
    fn exists(&self) -> Result<bool, JournalError> {
        if self
            .stale_probe
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Ok(true);
        }
        self.inner.lock().unwrap().exists()
    }
    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
        self.inner.lock().unwrap().read_all()
    }
    fn create_with_header(&mut self, header: &[u8]) -> Result<(), JournalError> {
        self.inner.lock().unwrap().create_with_header(header)
    }
    fn append(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        self.inner.lock().unwrap().append(bytes)
    }
    fn write_at_start(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        self.inner.lock().unwrap().write_at_start(bytes)
    }
    fn sync(&mut self) -> Result<(), JournalError> {
        self.inner.lock().unwrap().sync()
    }
    fn remove(&mut self) -> Result<(), JournalError> {
        self.inner.lock().unwrap().remove()
    }
}

#[test]
fn open_rechecks_stale_journal_before_contending_with_next_writer() {
    let mut writer =
        MemoryPageStore::from_bytes(std::fs::read(oracle_path("record-oracle.db")).unwrap())
            .unwrap();
    let reader = writer.open_shared_handle();
    writer.acquire_lock(LockLevel::Shared).unwrap();
    writer.acquire_lock(LockLevel::Reserved).unwrap();

    // The previous commit has finished and the next writer already owns RESERVED.
    // Opening a reader must work even with a zero busy timeout.
    let journal = SharedMemoryJournal::default();
    journal
        .stale_probe
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let mut tm = TransactionManager::open(reader, journal, 8).unwrap();
    assert!(!tm.last_recovery().journal_present);
    assert_eq!(tm.read_table(PageId::new(2).unwrap()).unwrap().len(), 1);
    writer.acquire_lock(LockLevel::Pending).unwrap();
    writer.acquire_lock(LockLevel::Exclusive).unwrap();
    writer.release_lock().unwrap();
}

#[test]
fn single_process_locking_serializes_writers_and_respects_busy_timeout() {
    let base = MemoryPageStore::from_bytes(std::fs::read(oracle_path("record-oracle.db")).unwrap())
        .unwrap();
    let shared_journal = SharedMemoryJournal::default();
    let root = PageId::new(2).unwrap();

    let mut tm1 =
        TransactionManager::open(base.open_shared_handle(), shared_journal.clone(), 8).unwrap();
    tm1.set_busy_timeout(Duration::from_secs(2));
    let mut tm2 = TransactionManager::open(base, shared_journal, 8).unwrap();

    // Writer 1 acquires Reserved lock via begin().
    let mut tx1 = tm1.begin().unwrap();
    tx1.insert_table_row(
        root,
        10,
        &[
            Value::Null,
            Value::Integer(10),
            Value::Integer(11),
            Value::Real(2.0),
            Value::Text("writer-1".to_owned()),
        ],
    )
    .unwrap();

    // Concurrent reader (tm2) CAN still read while Writer 1 holds Reserved!
    assert_eq!(tm2.read_table(root).unwrap().len(), 1);

    // Writer 2 without busy_timeout fails immediately with Busy!
    assert!(matches!(
        tm2.begin(),
        Err(TransactionError::Storage(StorageError::Busy))
    ));

    // Commit Writer 1 on a scoped background thread after a short delay while Writer 2 waits with busy_timeout.
    tm2.set_busy_timeout(Duration::from_secs(2));
    std::thread::scope(|s| {
        s.spawn(move || {
            std::thread::sleep(Duration::from_millis(25));
            assert_eq!(tx1.commit().unwrap(), TransactionState::Committed);
        });

        let mut tx2 = tm2.begin().unwrap();
        assert_eq!(tx2.read_table(root).unwrap().len(), 2);
        tx2.insert_table_row(
            root,
            20,
            &[
                Value::Null,
                Value::Integer(20),
                Value::Integer(21),
                Value::Real(3.0),
                Value::Text("writer-2".to_owned()),
            ],
        )
        .unwrap();
        assert_eq!(tx2.commit().unwrap(), TransactionState::Committed);
    });

    assert_eq!(tm2.read_table(root).unwrap().len(), 3);
}

#[cfg(windows)]
#[test]
fn cross_process_os_locking_interoperates_with_sqlite_cli() {
    let temp_db = std::env::temp_dir().join("sqlite_rs_os_lock_interop.db");
    std::fs::copy(oracle_path("record-oracle.db"), &temp_db).unwrap();

    // 1. Rust holds Exclusive OS lock -> sqlite3.exe fails with "database is locked".
    {
        let mut db = DatabaseFile::open_read_write(&temp_db).unwrap();
        db.acquire_lock(LockLevel::Shared).unwrap();
        db.acquire_lock(LockLevel::Exclusive).unwrap();

        let output = sqlite_cmd(&temp_db)
            .arg("INSERT INTO records VALUES (NULL, 2, 3, 4.5, 'blocked');")
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr).to_lowercase();
        assert!(
            stderr.contains("locked")
                || stderr.contains("busy")
                || stderr.contains("disk i/o error"),
            "unexpected sqlite3 stderr: {stderr}"
        );
    }

    // 2. sqlite3.exe holds BEGIN EXCLUSIVE -> Rust gets StorageError::Busy until COMMIT.
    let mut child = sqlite_cmd(&temp_db)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    {
        let stdin = child.stdin.as_mut().unwrap();
        writeln!(
            stdin,
            "BEGIN EXCLUSIVE; INSERT INTO records VALUES (NULL, 2, 3, 4.5, 'from-sqlite'); SELECT 'LOCKED';"
        )
        .unwrap();
        stdin.flush().unwrap();
    }

    // Poll briefly until sqlite3.exe has acquired its OS lock.
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let mut db = DatabaseFile::open_read_write(&temp_db).unwrap();
        match db.acquire_lock(LockLevel::Shared) {
            Err(StorageError::Busy) => break,
            Ok(()) => {
                db.release_lock().unwrap();
                assert!(
                    Instant::now() < deadline,
                    "sqlite3 did not acquire lock in time"
                );
                std::thread::sleep(Duration::from_millis(15));
            }
            Err(other) => panic!("unexpected lock error: {other:?}"),
        }
    }

    // Commit and close sqlite3.exe.
    {
        let mut stdin = child.stdin.take().unwrap();
        writeln!(stdin, "COMMIT;\n.quit").unwrap();
        stdin.flush().unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "sqlite3.exe failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Now Rust acquires Shared/Exclusive cleanly and sees SQLite's committed row.
    let mut tm = TransactionManager::open(
        DatabaseFile::open_read_write(&temp_db).unwrap(),
        FileJournalStore::for_database(&temp_db),
        8,
    )
    .unwrap();
    let rows = tm.read_table(PageId::new(2).unwrap()).unwrap();
    assert_eq!(rows.len(), 2);

    drop(tm);
    let _ = std::fs::remove_file(&temp_db);
}

#[test]
fn cross_process_os_locking_between_rust_processes() {
    use std::io::BufRead;

    if let Ok(db_path) = std::env::var("SQLITE_RS_OS_LOCK_CHECK_BUSY_DB") {
        let ready_path = std::env::var("SQLITE_RS_OS_LOCK_READY_FILE").unwrap();
        let mut db = DatabaseFile::open_read_write(&db_path).unwrap();
        std::fs::write(&ready_path, b"opened").unwrap();
        let mut line = String::new();
        let _ = std::io::stdin().lock().read_line(&mut line);
        assert!(matches!(
            db.acquire_lock(LockLevel::Shared),
            Err(StorageError::Busy)
        ));
        return;
    }

    if let Ok(db_path) = std::env::var("SQLITE_RS_OS_LOCK_HOLD_DB") {
        let ready_path = std::env::var("SQLITE_RS_OS_LOCK_READY_FILE").unwrap();
        let mut db = DatabaseFile::open_read_write(&db_path).unwrap();
        db.acquire_lock(LockLevel::Shared).unwrap();
        db.acquire_lock(LockLevel::Exclusive).unwrap();
        std::fs::write(&ready_path, b"locked").unwrap();
        let mut line = String::new();
        let _ = std::io::stdin().lock().read_line(&mut line);
        return;
    }

    let temp_db = std::env::temp_dir().join("sqlite_rs_rust_os_lock_interop.db");
    let ready_file = std::env::temp_dir().join("sqlite_rs_rust_os_lock_interop.ready");
    let _ = std::fs::remove_file(&ready_file);
    std::fs::copy(oracle_path("record-oracle.db"), &temp_db).unwrap();
    let exe = std::env::current_exe().unwrap();

    // 1. Child opens DB, parent acquires Exclusive OS lock -> child observes StorageError::Busy.
    {
        let mut child = Command::new(&exe)
            .args(["--exact", "cross_process_os_locking_between_rust_processes"])
            .env("SQLITE_RS_OS_LOCK_CHECK_BUSY_DB", &temp_db)
            .env("SQLITE_RS_OS_LOCK_READY_FILE", &ready_file)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while !ready_file.exists() {
            assert!(
                Instant::now() < deadline,
                "child busy-check worker did not open database in time"
            );
            std::thread::sleep(Duration::from_millis(10));
        }

        let mut db = DatabaseFile::open_read_write(&temp_db).unwrap();
        db.acquire_lock(LockLevel::Shared).unwrap();
        db.acquire_lock(LockLevel::Exclusive).unwrap();

        {
            let mut stdin = child.stdin.take().unwrap();
            let _ = writeln!(stdin, "check");
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "child busy-check worker failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let _ = std::fs::remove_file(&ready_file);

    // 2. Parent opens DB, child acquires Exclusive OS lock -> parent observes StorageError::Busy until child exits.
    let mut parent_db = DatabaseFile::open_read_write(&temp_db).unwrap();
    let mut child = Command::new(&exe)
        .args(["--exact", "cross_process_os_locking_between_rust_processes"])
        .env("SQLITE_RS_OS_LOCK_HOLD_DB", &temp_db)
        .env("SQLITE_RS_OS_LOCK_READY_FILE", &ready_file)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while !ready_file.exists() {
        assert!(
            Instant::now() < deadline,
            "child lock worker did not become ready"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    assert!(matches!(
        parent_db.acquire_lock(LockLevel::Shared),
        Err(StorageError::Busy)
    ));

    {
        let mut stdin = child.stdin.take().unwrap();
        let _ = writeln!(stdin, "release");
    }
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "child lock worker failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    parent_db.acquire_lock(LockLevel::Shared).unwrap();
    parent_db.acquire_lock(LockLevel::Exclusive).unwrap();
    drop(parent_db);

    let _ = std::fs::remove_file(&ready_file);
    let _ = std::fs::remove_file(&temp_db);
}

#[test]
fn rust_recovers_sqlite_generated_hot_journal() {
    let temp_db = std::env::temp_dir().join("sqlite_rs_recover_sqlite_journal.db");
    let temp_journal = journal_path_for(&temp_db);
    let _ = std::fs::remove_file(&temp_journal);
    std::fs::copy(oracle_path("multi-page-oracle.db"), &temp_db).unwrap();

    // Start sqlite3.exe with tiny cache_size=2 in DELETE journal mode, start an
    // EXCLUSIVE transaction, and insert enough rows to force SQLite to flush
    // dirty pages + a real SQLite hot journal to disk before COMMIT.
    let mut child = sqlite_cmd(&temp_db)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    {
        let stdin = child.stdin.as_mut().unwrap();
        writeln!(
            stdin,
            "PRAGMA journal_mode = DELETE;\n\
             PRAGMA synchronous = FULL;\n\
             PRAGMA cache_size = 2;\n\
             BEGIN EXCLUSIVE;\n\
             WITH RECURSIVE extra(x) AS (\n\
                 SELECT 1 UNION ALL SELECT x + 1 FROM extra WHERE x < 40\n\
             )\n\
             INSERT INTO items(id, label, score)\n\
             SELECT 1000 + x, printf('uncommitted-%03d', x), x * 1.5 FROM extra;\n\
             SELECT 'SPILLED';"
        )
        .unwrap();
        stdin.flush().unwrap();
    }

    // Wait until SQLite has finished the spilled INSERT (so syncJournal finalized
    // the journal header's record_count and dirty pages hit disk) BEFORE COMMIT.
    {
        use std::io::BufRead;
        let stdout = child.stdout.as_mut().unwrap();
        let mut reader = std::io::BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "sqlite3 exited unexpectedly before spilling journal");
            if line.trim() == "SPILLED" {
                break;
            }
        }
    }
    assert!(
        temp_journal.exists() && std::fs::metadata(&temp_journal).is_ok_and(|m| m.len() > 512),
        "sqlite3 did not leave a non-empty hot journal"
    );

    // Abruptly terminate sqlite3 BEFORE COMMIT, leaving a genuine SQLite hot journal!
    child.kill().unwrap();
    let _ = child.wait();
    assert!(temp_journal.exists());

    // Open with Rust TransactionManager: must detect & recover SQLite's hot journal!
    {
        let open_deadline = Instant::now() + Duration::from_secs(2);
        let mut tm = loop {
            match TransactionManager::open(
                DatabaseFile::open_read_write(&temp_db).unwrap(),
                FileJournalStore::for_database(&temp_db),
                16,
            ) {
                Ok(tm) => break tm,
                Err(TransactionError::Storage(StorageError::Busy))
                    if Instant::now() < open_deadline =>
                {
                    std::thread::sleep(Duration::from_millis(15));
                }
                Err(other) => panic!("failed to recover hot journal: {other:?}"),
            }
        };
        let report = tm.last_recovery();
        assert!(report.journal_present);
        assert!(report.headers_replayed >= 1);
        assert!(report.pages_restored >= 1);
        assert!(!temp_journal.exists());

        let rows = tm.read_table(PageId::new(2).unwrap()).unwrap();
        assert_eq!(rows.len(), 80);
        assert_eq!(rows[0].rowid, 10);
        assert_eq!(rows[79].rowid, 800);
    }

    // Confirm SQLite itself agrees the recovered database is 100% consistent.
    assert_eq!(run_sqlite(&temp_db, "PRAGMA integrity_check;"), "ok");
    assert_eq!(run_sqlite(&temp_db, "SELECT COUNT(*) FROM items;"), "80");

    let _ = std::fs::remove_file(&temp_db);
    let _ = std::fs::remove_file(&temp_journal);
}

#[test]
fn failure_paths_release_locks_without_leaking() {
    #[derive(Debug)]
    struct FailCreateJournal;
    impl JournalStore for FailCreateJournal {
        fn exists(&self) -> Result<bool, JournalError> {
            Ok(false)
        }
        fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
            Ok(None)
        }
        fn create_with_header(&mut self, _header: &[u8]) -> Result<(), JournalError> {
            Err(JournalError::Io(std::io::Error::other(
                "injected journal create failure",
            )))
        }
        fn append(&mut self, _bytes: &[u8]) -> Result<(), JournalError> {
            Ok(())
        }
        fn write_at_start(&mut self, _bytes: &[u8]) -> Result<(), JournalError> {
            Ok(())
        }
        fn sync(&mut self) -> Result<(), JournalError> {
            Ok(())
        }
        fn remove(&mut self) -> Result<(), JournalError> {
            Ok(())
        }
    }

    let base = MemoryPageStore::from_bytes(std::fs::read(oracle_path("record-oracle.db")).unwrap())
        .unwrap();
    let mut peer = base.open_shared_handle();
    let root = PageId::new(2).unwrap();

    let mut tm = TransactionManager::open(base, FailCreateJournal, 8).unwrap();
    let mut tx = tm.begin().unwrap();
    tx.insert_table_row(
        root,
        77,
        &[
            Value::Null,
            Value::Integer(77),
            Value::Integer(0),
            Value::Real(1.0),
            Value::Text("fail-journal".to_owned()),
        ],
    )
    .unwrap();

    // Journal creation fails during commit -> Drop cleans up and releases lock!
    assert!(tx.commit().is_err());

    // Another handle must be able to acquire Exclusive lock immediately (no leaked lock).
    peer.acquire_lock(LockLevel::Shared).unwrap();
    peer.acquire_lock(LockLevel::Exclusive).unwrap();
}

#[derive(Debug)]
struct FailNextWriteStore {
    inner: MemoryPageStore,
    fail_next_write: bool,
}

impl PageStore for FailNextWriteStore {
    fn header(&self) -> &sqlite_types::DatabaseHeader {
        self.inner.header()
    }
    fn page_size(&self) -> sqlite_core::PageSize {
        self.inner.page_size()
    }
    fn usable_size(&self) -> usize {
        self.inner.usable_size()
    }
    fn page_count(&self) -> u32 {
        self.inner.page_count()
    }
    fn read_page(&self, page_id: PageId, out: &mut [u8]) -> Result<(), StorageError> {
        self.inner.read_page(page_id, out)
    }
    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        self.inner.read_version_window()
    }
}

impl sqlite_core::WritablePageStore for FailNextWriteStore {
    fn is_writable(&self) -> bool {
        self.inner.is_writable()
    }
    fn allocate_pages(&mut self, count: u32) -> Result<Vec<PageId>, StorageError> {
        self.inner.allocate_pages(count)
    }
    fn write_page(&mut self, page_id: PageId, data: &[u8]) -> Result<(), StorageError> {
        if self.fail_next_write {
            self.fail_next_write = false;
            return Err(StorageError::Io(std::io::Error::other(
                "injected page write fault",
            )));
        }
        self.inner.write_page(page_id, data)
    }
    fn sync(&mut self) -> Result<(), StorageError> {
        self.inner.sync()
    }
    fn truncate_pages(
        &mut self,
        new_page_count: u32,
        restored_page_one: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        self.inner.truncate_pages(new_page_count, restored_page_one)
    }
}

impl LockableStore for FailNextWriteStore {
    fn lock_level(&self) -> LockLevel {
        self.inner.lock_level()
    }
    fn acquire_lock(&mut self, level: LockLevel) -> Result<(), StorageError> {
        self.inner.acquire_lock(level)
    }
    fn release_lock(&mut self) -> Result<(), StorageError> {
        self.inner.release_lock()
    }
}

#[test]
fn fault_injection_multi_tree_and_flush_failures_preserve_atomic_state() {
    use sqlite_core::{Database, PageSize, PagerError};
    use sqlite_pager::{BtreeMutation, Pager};
    use sqlite_types::{Collation, IndexColumnSpec};

    // 1. Table + 1st unique index succeed in overlay, 2nd unique index fails -> all unchanged.
    let page_size = PageSize::new(1024).unwrap();
    let mut db = Database::open_memory(page_size).expect("open mem db");
    db.execute(
        "CREATE TABLE multi (id INTEGER PRIMARY KEY, a TEXT, b TEXT);
         CREATE UNIQUE INDEX idx_a ON multi(a);
         CREATE UNIQUE INDEX idx_b ON multi(b);
         INSERT INTO multi VALUES (1, 'a1', 'b1');",
    )
    .expect("seed data");

    assert!(
        db.execute("INSERT INTO multi VALUES (2, 'a2', 'b1');")
            .is_err()
    );
    assert_eq!(
        db.query("SELECT id, a, b FROM multi ORDER BY id;")
            .unwrap()
            .rows,
        vec![vec![
            Value::Integer(1),
            Value::Text("a1".to_owned()),
            Value::Text("b1".to_owned()),
        ]]
    );
    assert_eq!(
        db.query("SELECT id FROM multi WHERE a = 'a2';")
            .unwrap()
            .rows
            .len(),
        0
    );

    // 2. Cache exhaustion (`NoEvictableFrame`) during multi-tree batch leaves cache/storage intact.
    let base = MemoryPageStore::new_empty(page_size).unwrap();
    let mut pager = Pager::open(base, 2).unwrap();
    let t_root = pager.allocate_table_leaf_page().unwrap();
    pager.flush().unwrap();
    let i_root = pager.allocate_index_leaf_page().unwrap();
    pager.flush().unwrap();

    // Pin page 1 (clean); Op 1 dirties `t_root` (filling the 2-frame cache with 1 pinned + 1
    // dirty page), so Op 2 (`i_root`) exhausts cache (`NoEvictableFrame`) and rolls back Op 1.
    let p1 = pager.acquire(PageId::new(1).unwrap()).unwrap();
    let specs = vec![IndexColumnSpec {
        collation: Collation::Binary,
        descending: false,
    }];
    let pin_err = pager.execute_mutations(&[
        BtreeMutation::TableInsert {
            root_page: t_root,
            rowid: 1,
            values: vec![Value::Integer(1), Value::Text("k".to_owned())],
        },
        BtreeMutation::IndexInsert {
            root_page: i_root,
            specs,
            unique: true,
            entry: vec![Value::Text("k".to_owned()), Value::Integer(1)],
        },
    ]);
    assert!(matches!(pin_err, Err(PagerError::NoEvictableFrame)));
    pager.release(p1);
    assert_eq!(pager.dirty_pages().len(), 0);
    assert_eq!(pager.read_table(t_root).unwrap().len(), 0);
    assert_eq!(pager.read_index(i_root).unwrap().len(), 0);

    // 3. Storage page write failure during commit leaves database untouched.
    let base_store =
        MemoryPageStore::from_bytes(std::fs::read(oracle_path("record-oracle.db")).unwrap())
            .unwrap();
    let wrapped = FailNextWriteStore {
        inner: base_store,
        fail_next_write: true,
    };
    let mut tm = TransactionManager::open(wrapped, MemoryJournalStore::new(), 8).unwrap();
    let before = tm.read_table(PageId::new(2).unwrap()).unwrap();

    let mut tx = tm.begin().unwrap();
    tx.insert_table_row(
        PageId::new(2).unwrap(),
        99,
        &[
            Value::Null,
            Value::Integer(99),
            Value::Text("bad".to_owned()),
        ],
    )
    .unwrap();
    assert!(tx.commit().is_err());
    assert_eq!(tm.read_table(PageId::new(2).unwrap()).unwrap(), before);
}

#[test]
fn delete_mode_multiprocess_concurrent_inserts_zero_lost_updates() {
    use sqlite_core::Database;

    if let Ok(worker_id_str) = std::env::var("SQLITE_RS_DELETE_MP_WORKER") {
        let worker_id: i64 = worker_id_str.parse().unwrap();
        let db_path = PathBuf::from(std::env::var("SQLITE_RS_DELETE_MP_DB").unwrap());
        let mut db = sqlite_core::OpenOptions::new()
            .busy_timeout(Duration::from_millis(10_000))
            .open(&db_path)
            .unwrap();
        for seq in 1..=30_i64 {
            let id = worker_id * 100 + seq;
            db.execute(&format!(
                "INSERT INTO items (id, worker, seq) VALUES ({id}, {worker_id}, {seq});"
            ))
            .unwrap();
        }
        return;
    }

    let dir = std::env::temp_dir().join(format!(
        "sqlite_rs_delete_mp_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("delete_mp.db");

    {
        let mut db =
            Database::open_or_create(&db_path, sqlite_core::PageSize::new(4096).unwrap()).unwrap();
        db.execute("PRAGMA journal_mode = DELETE;").unwrap();
        db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, worker INTEGER, seq INTEGER);")
            .unwrap();
    }

    let exe = std::env::current_exe().unwrap();
    let mut children = Vec::new();
    for worker_id in [1_i64, 2_i64] {
        let child = Command::new(&exe)
            .args([
                "--exact",
                "delete_mode_multiprocess_concurrent_inserts_zero_lost_updates",
            ])
            .env("SQLITE_RS_DELETE_MP_WORKER", worker_id.to_string())
            .env("SQLITE_RS_DELETE_MP_DB", &db_path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        children.push((worker_id, child));
    }

    for (worker_id, child) in children {
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "worker {worker_id} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let mut db = Database::open(&db_path).unwrap();
    let count = db.query("SELECT COUNT(*) FROM items;").unwrap().rows;
    assert_eq!(count, vec![vec![Value::Integer(60)]]);
    let w1 = db
        .query("SELECT COUNT(*) FROM items WHERE worker = 1;")
        .unwrap()
        .rows;
    let w2 = db
        .query("SELECT COUNT(*) FROM items WHERE worker = 2;")
        .unwrap()
        .rows;
    assert_eq!(w1, vec![vec![Value::Integer(30)]]);
    assert_eq!(w2, vec![vec![Value::Integer(30)]]);
    let integrity = db.query("PRAGMA integrity_check;").unwrap().rows;
    assert_eq!(integrity, vec![vec![Value::Text("ok".to_owned())]]);

    let _ = std::fs::remove_dir_all(&dir);
}
