//! Verification tests for `PRAGMA synchronous = OFF | NORMAL | FULL | EXTRA`
//! across `DELETE` and `WAL` journal modes, including exact sync/dir-sync counts,
//! ordering, dirty-page spill, checkpoint syncs, and non-fatal post-unlink errors.

#![forbid(unsafe_code)]

use std::sync::{Arc, Mutex};

use sqlite_core::__internal::TransactionManager;
use sqlite_core::__internal::{
    DatabaseFile, FileJournalStore, JournalStore, LockableStore, PageId, WalStore,
    WritablePageStore,
};
use sqlite_core::{
    CheckpointMode, Database, ExecutionResult, JournalError, PageSize, StorageError, Value,
    WalError, WalSyncMode,
};
use sqlite_journal::{FileWalStore, WAL_HEADER_SIZE, WalHeaderProbe};
use sqlite_storage::{LockLevel, PageStore};
use sqlite_types::DatabaseHeader;

fn unique_db_path(label: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "sqlite_rs_sync_modes_{label}_{}_{:?}",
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
        new_page_count: u32,
        page_one_update: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        self.inner.truncate_pages(new_page_count, page_one_update)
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
    fail_dir_sync_after_remove: bool,
    removed: bool,
}

impl<J: JournalStore> JournalStore for TracingJournal<J> {
    fn exists(&self) -> Result<bool, JournalError> {
        self.inner.exists()
    }
    fn create_with_header(&mut self, header: &[u8]) -> Result<(), JournalError> {
        self.removed = false;
        self.events.lock().unwrap().push("journal_create");
        self.inner.create_with_header(header)
    }
    fn append(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        self.inner.append(bytes)
    }
    fn write_at_start(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        self.inner.write_at_start(bytes)
    }
    fn sync(&mut self) -> Result<(), JournalError> {
        self.events.lock().unwrap().push("journal_sync");
        self.inner.sync()
    }
    fn sync_dir(&mut self) -> Result<(), JournalError> {
        self.events.lock().unwrap().push("journal_dir_sync");
        if self.fail_dir_sync_after_remove && self.removed {
            return Err(JournalError::Io(std::io::Error::other(
                "injected post-unlink dir sync failure",
            )));
        }
        self.inner.sync_dir()
    }
    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
        self.inner.read_all()
    }
    fn remove(&mut self) -> Result<(), JournalError> {
        self.removed = true;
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
    fn write_header(&mut self, header: &[u8; WAL_HEADER_SIZE]) -> Result<(), WalError> {
        self.events.lock().unwrap().push("wal_write_header");
        self.inner.write_header(header)
    }
    fn read_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize, WalError> {
        self.inner.read_range(offset, buf)
    }
    fn write_raw_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), WalError> {
        self.inner.write_raw_at(offset, bytes)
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
    fn write_frames_at(
        &mut self,
        start_frame: u32,
        page_size: PageSize,
        frames: &[u8],
    ) -> Result<(), WalError> {
        self.events.lock().unwrap().push("wal_write_frames");
        self.inner.write_frames_at(start_frame, page_size, frames)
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
        self.events.lock().unwrap().push("wal_truncate");
        self.inner.truncate(new_len)
    }
    fn remove(&mut self) -> Result<(), WalError> {
        self.events.lock().unwrap().push("wal_remove");
        self.inner.remove()
    }
}

fn count_event(log: &[&'static str], name: &str) -> usize {
    log.iter().filter(|&&e| e == name).count()
}

#[test]
fn pragma_synchronous_accepts_all_four_modes_and_rejects_invalid() {
    let mut db = Database::open_in_memory().unwrap();
    assert_eq!(
        db.query("PRAGMA synchronous;").unwrap().rows[0][0],
        Value::Integer(2)
    );
    for (input, expected) in [
        ("OFF", 0),
        ("off", 0),
        ("0", 0),
        ("NORMAL", 1),
        ("normal", 1),
        ("1", 1),
        ("FULL", 2),
        ("Full", 2),
        ("2", 2),
        ("EXTRA", 3),
        ("extra", 3),
        ("3", 3),
    ] {
        assert_eq!(
            db.execute(&format!("PRAGMA synchronous = {input};"))
                .unwrap(),
            vec![ExecutionResult::Ok]
        );
        assert_eq!(
            db.query("PRAGMA synchronous;").unwrap().rows[0][0],
            Value::Integer(expected)
        );
    }
    assert!(db.execute("PRAGMA synchronous = 4;").is_err());
    assert!(db.execute("PRAGMA synchronous = -1;").is_err());
    assert!(db.execute("PRAGMA synchronous = INVALID;").is_err());
}

#[test]
fn delete_mode_sync_counts_and_extra_post_unlink_ordering() {
    let modes = [
        (WalSyncMode::Off, 0, 0, 0),
        (WalSyncMode::Normal, 2, 1, 0),
        (WalSyncMode::Full, 2, 1, 2),
        (WalSyncMode::Extra, 2, 1, 2),
    ];

    for (mode, exp_j_syncs, exp_db_syncs, exp_dir_syncs) in modes {
        let db_path = unique_db_path(&format!("del_{}", mode.as_i64()));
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
            fail_dir_sync_after_remove: false,
            removed: false,
        };
        let mut tm = TransactionManager::open(store, journal, 64).unwrap();
        tm.set_sync_mode(mode);

        let mut tx = tm.begin().unwrap();
        tx.insert_table_row(
            PageId::new(2).unwrap(),
            1,
            &[Value::Integer(1), Value::Text("row".into())],
        )
        .unwrap();
        tx.commit().unwrap();

        let stats = tm.io_stats();
        assert_eq!(stats.journal_syncs, exp_j_syncs, "mode={mode:?}");
        assert_eq!(stats.db_syncs, exp_db_syncs, "mode={mode:?}");
        assert_eq!(stats.dir_syncs, exp_dir_syncs, "mode={mode:?}");

        let log = events.lock().unwrap().clone();
        assert_eq!(
            count_event(&log, "journal_sync"),
            usize::try_from(exp_j_syncs).unwrap(),
            "mode={mode:?}: {log:?}"
        );
        assert_eq!(
            count_event(&log, "db_sync"),
            usize::try_from(exp_db_syncs).unwrap(),
            "mode={mode:?}: {log:?}"
        );
        assert_eq!(
            count_event(&log, "journal_dir_sync"),
            usize::try_from(exp_dir_syncs).unwrap(),
            "mode={mode:?}: {log:?}"
        );
        if matches!(mode, WalSyncMode::Full | WalSyncMode::Extra) {
            let remove_pos = log.iter().position(|&e| e == "journal_remove").unwrap();
            let post_dir_sync = log[remove_pos + 1..]
                .iter()
                .position(|&e| e == "journal_dir_sync");
            assert!(
                post_dir_sync.is_some(),
                "DELETE+FULL/EXTRA must call sync_dir after journal_remove: {log:?}"
            );
        }
        cleanup(&db_path);
    }
}

#[test]
fn delete_extra_post_unlink_dir_sync_error_is_non_fatal() {
    let db_path = unique_db_path("del_extra_fault");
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
        fail_dir_sync_after_remove: true,
        removed: false,
    };
    let mut tm = TransactionManager::open(store, journal, 64).unwrap();
    tm.set_sync_mode(WalSyncMode::Extra);

    let mut tx = tm.begin().unwrap();
    tx.insert_table_row(
        PageId::new(2).unwrap(),
        42,
        &[Value::Integer(42), Value::Text("committed".into())],
    )
    .unwrap();
    // Must succeed despite post-unlink sync_dir failure.
    tx.commit()
        .expect("post-unlink dir sync failure is non-fatal");
    drop(tm);

    let mut db = Database::open(&db_path).unwrap();
    let res = db.query("SELECT id, v FROM t;").unwrap();
    assert_eq!(
        res.rows,
        vec![vec![Value::Integer(42), Value::Text("committed".into())]]
    );
    cleanup(&db_path);
}

#[test]
fn wal_mode_sync_counts_across_commits_and_checkpoint() {
    let cases = [
        (WalSyncMode::Off, 0, 0, 0, 0, 0),
        (WalSyncMode::Normal, 0, 0, 0, 1, 1),
        (WalSyncMode::Full, 2, 1, 1, 1, 1),
        (WalSyncMode::Extra, 2, 1, 1, 1, 1),
    ];

    for (mode, exp_c1_wsync, exp_c1_dsync, exp_c2_wsync, exp_ckpt_db_sync, exp_ckpt_min_wsync) in
        cases
    {
        assert_wal_sync_mode_case(
            mode,
            exp_c1_wsync,
            exp_c1_dsync,
            exp_c2_wsync,
            exp_ckpt_db_sync,
            exp_ckpt_min_wsync,
        );
    }
}

fn assert_wal_sync_mode_case(
    mode: WalSyncMode,
    exp_c1_wal_sync: usize,
    exp_c1_dir_sync: usize,
    exp_c2_wal_sync: usize,
    exp_ckpt_db_sync: usize,
    exp_ckpt_min_wal_sync: usize,
) {
    let db_path = unique_db_path(&format!("wal_{}", mode.as_i64()));
    let ps = PageSize::new(4096).unwrap();
    {
        let mut db = Database::create(&db_path, ps).unwrap();
        db.execute("PRAGMA journal_mode = WAL;").unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
    }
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
    tm.set_sync_mode(mode);

    // Commit 1: creates brand-new -wal.
    {
        let mut tx = tm.begin().unwrap();
        tx.insert_table_row(
            PageId::new(2).unwrap(),
            1,
            &[Value::Integer(1), Value::Text("one".into())],
        )
        .unwrap();
        tx.commit().unwrap();
    }
    let log1 = events.lock().unwrap().clone();
    assert_eq!(
        count_event(&log1, "wal_sync"),
        exp_c1_wal_sync,
        "c1 {mode:?}"
    );
    assert_eq!(
        count_event(&log1, "wal_dir_sync"),
        exp_c1_dir_sync,
        "c1 {mode:?}"
    );

    // Commit 2: appends to existing -wal.
    events.lock().unwrap().clear();
    {
        let mut tx = tm.begin().unwrap();
        tx.insert_table_row(
            PageId::new(2).unwrap(),
            2,
            &[Value::Integer(2), Value::Text("two".into())],
        )
        .unwrap();
        tx.commit().unwrap();
    }
    let log2 = events.lock().unwrap().clone();
    assert_eq!(
        count_event(&log2, "wal_sync"),
        exp_c2_wal_sync,
        "c2 {mode:?}"
    );
    assert_eq!(count_event(&log2, "wal_dir_sync"), 0, "c2 {mode:?}");

    // Checkpoint TRUNCATE.
    events.lock().unwrap().clear();
    let outcome = tm.checkpoint(CheckpointMode::Truncate).unwrap();
    assert!(!outcome.busy);
    let log3 = events.lock().unwrap().clone();
    assert_eq!(
        count_event(&log3, "db_sync"),
        exp_ckpt_db_sync,
        "ckpt {mode:?}"
    );
    if exp_ckpt_min_wal_sync == 0 {
        assert_eq!(count_event(&log3, "wal_sync"), 0, "ckpt OFF {log3:?}");
    } else {
        assert!(
            count_event(&log3, "wal_sync") >= exp_ckpt_min_wal_sync,
            "ckpt {mode:?}: {log3:?}"
        );
    }

    cleanup(&db_path);
}

#[test]
fn delete_dirty_spill_respects_synchronous_mode() {
    for (mode, exp_dir_syncs, exp_nonzero_jsyncs) in [
        (WalSyncMode::Off, 0, false),
        (WalSyncMode::Normal, 0, true),
        (WalSyncMode::Full, 2, true),
        (WalSyncMode::Extra, 2, true),
    ] {
        let db_path = unique_db_path(&format!("spill_{}", mode.as_i64()));
        let ps = PageSize::new(4096).unwrap();
        {
            let mut db = Database::create(&db_path, ps).unwrap();
            db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT);")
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
            fail_dir_sync_after_remove: false,
            removed: false,
        };
        // Tiny cache (8 pages) to force dirty-page spill in DELETE mode.
        let mut tm = TransactionManager::open(store, journal, 8).unwrap();
        tm.set_sync_mode(mode);

        let mut tx = tm.begin().unwrap();
        let pad = "x".repeat(900);
        for i in 1_i64..=80 {
            tx.insert_table_row(
                PageId::new(2).unwrap(),
                i,
                &[Value::Integer(i), Value::Text(pad.clone())],
            )
            .unwrap();
        }
        tx.commit().unwrap();

        let stats = tm.io_stats();
        assert_eq!(stats.dir_syncs, exp_dir_syncs, "spill mode={mode:?}");
        if exp_nonzero_jsyncs {
            assert!(stats.journal_syncs >= 2, "spill mode={mode:?}: {stats:?}");
            assert_eq!(stats.db_syncs, 1, "spill mode={mode:?}: {stats:?}");
        } else {
            assert_eq!(stats.journal_syncs, 0, "spill mode={mode:?}: {stats:?}");
            assert_eq!(stats.db_syncs, 0, "spill mode={mode:?}: {stats:?}");
        }
        cleanup(&db_path);
    }
}
