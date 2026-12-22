//! Invocation and ordering tests for parent-directory `fsync` hooks.
//!
//! Note: These tests verify **invocation and ordering** of `sync_dir` calls
//! (and execute real Unix `fsync(dir_fd)` calls on Linux/macOS when backed by
//! disk files). They do **not** simulate kernel directory-entry power loss.

use std::sync::{Arc, Mutex};

use sqlite_core::__internal::TransactionManager;
use sqlite_core::__internal::{
    DatabaseFile, FileJournalStore, JournalStore, LockableStore, PageId, WalStore,
    WritablePageStore,
};
use sqlite_core::{Database, JournalError, PageSize, StorageError, Value, WalError, WalSyncMode};
use sqlite_journal::{FileWalStore, WAL_HEADER_SIZE, WalHeaderProbe};
use sqlite_storage::{LockLevel, PageStore};
use sqlite_types::DatabaseHeader;

fn unique_db_path(label: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "sqlite_rs_dir_sync_{label}_{}_{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("test.db")
}

fn cleanup(db_path: &std::path::Path) {
    if let Some(dir) = db_path.parent() {
        let _ = std::fs::remove_dir_all(dir);
    }
}

struct TracingStore<S> {
    inner: S,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl<S: PageStore> PageStore for TracingStore<S> {
    fn header(&self) -> &DatabaseHeader {
        self.inner.header()
    }
    fn page_size(&self) -> PageSize {
        self.inner.page_size()
    }
    fn usable_size(&self) -> usize {
        self.inner.usable_size()
    }
    fn page_count(&self) -> u32 {
        self.inner.page_count()
    }
    fn is_in_memory(&self) -> bool {
        self.inner.is_in_memory()
    }
    fn database_path(&self) -> Option<&std::path::Path> {
        self.inner.database_path()
    }
    fn read_page(&self, page_id: PageId, buf: &mut [u8]) -> Result<(), StorageError> {
        self.inner.read_page(page_id, buf)
    }
    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        self.inner.read_version_window()
    }
    fn cached_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        self.inner.cached_version_window()
    }
    fn last_modified(&self) -> Option<std::time::SystemTime> {
        self.inner.last_modified()
    }
    fn read_wal_checkpoint_epoch(&self) -> Result<u64, StorageError> {
        self.inner.read_wal_checkpoint_epoch()
    }
}

impl<S: LockableStore> LockableStore for TracingStore<S> {
    fn lock_level(&self) -> LockLevel {
        self.inner.lock_level()
    }
    fn acquire_lock(&mut self, target: LockLevel) -> Result<(), StorageError> {
        self.inner.acquire_lock(target)
    }
    fn release_lock(&mut self) -> Result<(), StorageError> {
        self.inner.release_lock()
    }
}

impl<S: WritablePageStore> WritablePageStore for TracingStore<S> {
    fn is_writable(&self) -> bool {
        self.inner.is_writable()
    }
    fn write_page(&mut self, page_id: PageId, data: &[u8]) -> Result<(), StorageError> {
        self.events.lock().unwrap().push("db_write");
        self.inner.write_page(page_id, data)
    }
    fn write_contiguous_pages(
        &mut self,
        start_page: PageId,
        pages: &[u8],
    ) -> Result<(), StorageError> {
        self.events.lock().unwrap().push("db_write");
        self.inner.write_contiguous_pages(start_page, pages)
    }
    fn allocate_pages(&mut self, count: u32) -> Result<Vec<PageId>, StorageError> {
        self.inner.allocate_pages(count)
    }
    fn truncate_pages(
        &mut self,
        page_count: u32,
        restored_page_one: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        self.inner.truncate_pages(page_count, restored_page_one)
    }
    fn sync(&mut self) -> Result<(), StorageError> {
        self.events.lock().unwrap().push("db_sync");
        self.inner.sync()
    }
    fn sync_parent_dir(&mut self) -> Result<(), StorageError> {
        self.events.lock().unwrap().push("db_dir_sync");
        self.inner.sync_parent_dir()
    }
}

struct TracingJournal<J> {
    inner: J,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl<J: JournalStore> JournalStore for TracingJournal<J> {
    fn exists(&self) -> Result<bool, JournalError> {
        self.inner.exists()
    }
    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
        self.inner.read_all()
    }
    fn create_with_header(&mut self, header: &[u8]) -> Result<(), JournalError> {
        self.events.lock().unwrap().push("journal_create");
        self.inner.create_with_header(header)
    }
    fn append(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        self.inner.append(bytes)
    }
    fn write_at_start(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        self.events.lock().unwrap().push("journal_write_start");
        self.inner.write_at_start(bytes)
    }
    fn sync(&mut self) -> Result<(), JournalError> {
        self.events.lock().unwrap().push("journal_sync");
        self.inner.sync()
    }
    fn sync_dir(&mut self) -> Result<(), JournalError> {
        self.events.lock().unwrap().push("journal_dir_sync");
        self.inner.sync_dir()
    }
    fn remove(&mut self) -> Result<(), JournalError> {
        self.events.lock().unwrap().push("journal_remove");
        self.inner.remove()
    }
}

struct TracingWal<W> {
    inner: W,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl<W: WalStore> WalStore for TracingWal<W> {
    fn exists(&self) -> Result<bool, WalError> {
        self.inner.exists()
    }
    fn file_len(&self) -> Result<u64, WalError> {
        self.inner.file_len()
    }
    fn read_header(&self) -> Result<Option<[u8; WAL_HEADER_SIZE]>, WalError> {
        self.inner.read_header()
    }
    fn inspect_header(&self) -> Result<WalHeaderProbe, WalError> {
        self.inner.inspect_header()
    }
    fn read_frame_payload_into(
        &self,
        frame_index: u32,
        page_size: PageSize,
        out: &mut [u8],
    ) -> Result<(), WalError> {
        self.inner
            .read_frame_payload_into(frame_index, page_size, out)
    }
    fn read_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize, WalError> {
        self.inner.read_range(offset, buf)
    }
    fn write_header(&mut self, header: &[u8; WAL_HEADER_SIZE]) -> Result<(), WalError> {
        self.events.lock().unwrap().push("wal_write_header");
        self.inner.write_header(header)
    }
    fn write_frames_at(
        &mut self,
        start_frame: u32,
        page_size: PageSize,
        coalesced_frames: &[u8],
    ) -> Result<(), WalError> {
        self.events.lock().unwrap().push("wal_write_frames");
        self.inner
            .write_frames_at(start_frame, page_size, coalesced_frames)
    }
    fn sync(&mut self) -> Result<(), WalError> {
        self.events.lock().unwrap().push("wal_sync");
        self.inner.sync()
    }
    fn needs_dir_sync(&self) -> bool {
        self.inner.needs_dir_sync()
    }
    fn sync_dir(&mut self) -> Result<(), WalError> {
        self.events.lock().unwrap().push("wal_dir_sync");
        self.inner.sync_dir()
    }
    fn truncate(&mut self, new_len: u64) -> Result<(), WalError> {
        self.inner.truncate(new_len)
    }
    fn remove(&mut self) -> Result<(), WalError> {
        self.inner.remove()
    }
    fn write_raw_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), WalError> {
        self.inner.write_raw_at(offset, bytes)
    }
}

#[test]
fn delete_mode_syncs_dir_before_db_writes_and_skips_post_unlink_sync_under_full() {
    let db_path = unique_db_path("delete_order");
    let ps = PageSize::new(4096).unwrap();
    {
        let mut db = Database::create(&db_path, ps).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
    }

    let events = Arc::new(Mutex::new(Vec::new()));
    let store = TracingStore {
        inner: DatabaseFile::open_read_write(&db_path).unwrap(),
        events: Arc::clone(&events),
    };
    let journal = TracingJournal {
        inner: FileJournalStore::for_database(&db_path),
        events: Arc::clone(&events),
    };
    let mut tm = TransactionManager::open(store, journal, 64).unwrap();
    let mut tx = tm.begin().unwrap();
    tx.insert_table_row(
        PageId::new(2).unwrap(),
        1,
        &[Value::Integer(1), Value::Text("hello".into())],
    )
    .unwrap();
    tx.commit().unwrap();

    assert_eq!(tm.io_stats().dir_syncs, 1);

    let log = events.lock().unwrap().clone();
    let j_create = log.iter().position(|&e| e == "journal_create").unwrap();
    let j_sync = log.iter().position(|&e| e == "journal_sync").unwrap();
    let j_dir_sync = log.iter().position(|&e| e == "journal_dir_sync").unwrap();
    let db_write = log.iter().position(|&e| e == "db_write").unwrap();
    let db_sync = log.iter().position(|&e| e == "db_sync").unwrap();
    let j_remove = log.iter().position(|&e| e == "journal_remove").unwrap();

    assert!(
        j_create < j_sync,
        "expected journal_create < journal_sync: {log:?}"
    );
    assert!(
        j_sync < j_dir_sync,
        "expected journal_sync < journal_dir_sync: {log:?}"
    );
    assert!(
        j_dir_sync < db_write,
        "expected journal_dir_sync < db_write: {log:?}"
    );
    assert!(db_write < db_sync, "expected db_write < db_sync: {log:?}");
    assert!(
        db_sync < j_remove,
        "expected db_sync < journal_remove: {log:?}"
    );

    assert_eq!(
        log.iter().filter(|&&e| e == "journal_dir_sync").count(),
        1,
        "DELETE + FULL must sync dir once on journal creation and NOT after unlink: {log:?}"
    );
    assert!(
        !log[j_remove..].contains(&"journal_dir_sync"),
        "DELETE + FULL must not sync dir after unlinking journal: {log:?}"
    );

    cleanup(&db_path);
}

#[test]
fn wal_mode_syncs_dir_once_on_creation_and_respects_sync_off() {
    let db_path = unique_db_path("wal_order");
    let ps = PageSize::new(4096).unwrap();
    {
        let mut db = Database::create(&db_path, ps).unwrap();
        db.execute("PRAGMA journal_mode = WAL;").unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
    }
    // Remove `-wal` so the next WAL commit creates a brand-new `-wal` file.
    let wal_path = sqlite_journal::wal_path_for(&db_path);
    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
    }
    let _ = std::fs::remove_file(&wal_path);

    let events = Arc::new(Mutex::new(Vec::new()));
    let store = TracingStore {
        inner: DatabaseFile::open_read_write(&db_path).unwrap(),
        events: Arc::clone(&events),
    };
    let journal = FileJournalStore::for_database(&db_path);
    let wal = TracingWal {
        inner: FileWalStore::for_database(&db_path),
        events: Arc::clone(&events),
    };
    let mut tm = TransactionManager::open_with_wal(store, journal, Box::new(wal), 64).unwrap();

    // Commit 1 under `synchronous = OFF`: skips both file sync and dir sync.
    tm.set_sync_mode(WalSyncMode::Off);
    {
        let mut tx = tm.begin().unwrap();
        tx.insert_table_row(
            PageId::new(2).unwrap(),
            1,
            &[Value::Integer(1), Value::Text("off".into())],
        )
        .unwrap();
        tx.commit().unwrap();
    }
    assert_eq!(tm.io_stats().dir_syncs, 0);
    {
        let log = events.lock().unwrap();
        assert!(
            !log.contains(&"wal_sync"),
            "synchronous=OFF must skip wal_sync: {log:?}"
        );
        assert!(
            !log.contains(&"wal_dir_sync"),
            "synchronous=OFF must skip wal_dir_sync: {log:?}"
        );
    }

    // Commit 2 under `synchronous = FULL`: syncs dir once before commit frames.
    events.lock().unwrap().clear();
    tm.set_sync_mode(WalSyncMode::Full);
    {
        let mut tx = tm.begin().unwrap();
        tx.insert_table_row(
            PageId::new(2).unwrap(),
            2,
            &[Value::Integer(2), Value::Text("full-1".into())],
        )
        .unwrap();
        tx.commit().unwrap();
    }
    assert_eq!(tm.io_stats().dir_syncs, 1);
    {
        let log = events.lock().unwrap();
        let dsync = log.iter().position(|&e| e == "wal_dir_sync").unwrap();
        let frames = log.iter().position(|&e| e == "wal_write_frames").unwrap();
        assert!(
            dsync < frames,
            "expected wal_dir_sync before commit frames: {log:?}"
        );
    }

    // Commit 3 to the same `-wal`: 0 additional dir syncs.
    events.lock().unwrap().clear();
    {
        let mut tx = tm.begin().unwrap();
        tx.insert_table_row(
            PageId::new(2).unwrap(),
            3,
            &[Value::Integer(3), Value::Text("full-2".into())],
        )
        .unwrap();
        tx.commit().unwrap();
    }
    assert_eq!(tm.io_stats().dir_syncs, 1);
    {
        let log = events.lock().unwrap();
        assert!(
            !log.contains(&"wal_dir_sync"),
            "second commit to existing -wal must not sync dir: {log:?}"
        );
    }

    cleanup(&db_path);
}

#[test]
fn in_memory_commits_never_invoke_dir_sync() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 'mem');").unwrap();
    assert_eq!(db.io_stats().dir_syncs, 0);
}
