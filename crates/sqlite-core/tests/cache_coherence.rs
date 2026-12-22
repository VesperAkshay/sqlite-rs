//! Milestone M2.4 — Change-Counter Read-Cache Validation & Cross-Handle Coherence tests.

mod common;

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use sqlite_core::__internal::{
    FileJournalStore, JournalStore, LockableStore, MemoryJournalStore, MemoryPageStore, PageId,
    WritablePageStore,
};
use sqlite_core::{Database, EngineError, ExecutionResult, PageSize, StorageError, Value};
use sqlite_journal::{
    DEFAULT_SECTOR_SIZE, JournalHeader, encode_journal_header, encode_journal_record,
    journal_path_for,
};
use sqlite_storage::{LockLevel, PageStore};
use sqlite_types::DatabaseHeader;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDbDir {
    dir: PathBuf,
}

impl TempDbDir {
    fn new(label: &str) -> Self {
        let id = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_m24_{label}_{}_{}",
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
        .expect("sqlite3 stdout UTF-8")
        .replace("\r\n", "\n")
        .trim()
        .to_owned()
}

#[derive(Debug, Default, Clone, Copy)]
struct StoreIoCounts {
    read_pages: u64,
    read_version_windows: u64,
    write_pages: u64,
}

#[derive(Debug)]
struct CountingPageStore<S> {
    inner: S,
    counts: Arc<Mutex<StoreIoCounts>>,
}

impl<S> CountingPageStore<S> {
    fn new(inner: S) -> (Self, Arc<Mutex<StoreIoCounts>>) {
        let counts = Arc::new(Mutex::new(StoreIoCounts::default()));
        (
            Self {
                inner,
                counts: Arc::clone(&counts),
            },
            counts,
        )
    }
}

impl<S: PageStore> PageStore for CountingPageStore<S> {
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

    fn read_page(&self, page_id: PageId, buf: &mut [u8]) -> Result<(), StorageError> {
        self.counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .read_pages += 1;
        self.inner.read_page(page_id, buf)
    }

    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        self.counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .read_version_windows += 1;
        self.inner.read_version_window()
    }
}

impl<S: LockableStore> LockableStore for CountingPageStore<S> {
    fn lock_level(&self) -> LockLevel {
        self.inner.lock_level()
    }

    fn acquire_lock(&mut self, target: LockLevel) -> Result<(), StorageError> {
        self.inner.acquire_lock(target)
    }
}

impl<S: WritablePageStore> WritablePageStore for CountingPageStore<S> {
    fn is_writable(&self) -> bool {
        self.inner.is_writable()
    }

    fn write_page(&mut self, page_id: PageId, data: &[u8]) -> Result<(), StorageError> {
        self.counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .write_pages += 1;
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
        self.inner.truncate_pages(page_count, restored_page_one)
    }

    fn sync(&mut self) -> Result<(), StorageError> {
        self.inner.sync()
    }
}

fn read_header_u32(db_path: &Path, offset: u64) -> u32 {
    let mut f = OpenOptions::new()
        .read(true)
        .open(db_path)
        .expect("open db file");
    f.seek(SeekFrom::Start(offset)).expect("seek header");
    let mut bytes = [0_u8; 4];
    f.read_exact(&mut bytes).expect("read header u32");
    u32::from_be_bytes(bytes)
}

fn patch_header_u32(db_path: &Path, offset: u64, value: u32) {
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(db_path)
        .expect("open db file rw");
    f.seek(SeekFrom::Start(offset)).expect("seek header");
    f.write_all(&value.to_be_bytes()).expect("write header u32");
    f.sync_all().expect("sync header");
}

#[test]
fn m24_01_warm_cache_hit_rate_exceeds_ninety_percent_on_repeated_reads() {
    let tmp = TempDbDir::new("warm_hits");
    let db_path = tmp.path("warm.db");
    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");

    let mut script = String::from(
        "BEGIN;\nCREATE TABLE items (id INTEGER PRIMARY KEY, cat INTEGER, val TEXT);\nCREATE INDEX idx_cat ON items(cat);\n",
    );
    for i in 1..=300 {
        use std::fmt::Write as _;
        let _ = writeln!(
            script,
            "INSERT INTO items VALUES ({i}, {}, 'row_{i:04}_payload');",
            i % 25
        );
    }
    script.push_str("COMMIT;\n");
    db.execute(&script).expect("seed rows");

    // First pass warms clean frames in the bounded page cache.
    let (_warm, _) = db
        .query_with_stats("SELECT COUNT(*) FROM items WHERE cat >= 0;")
        .expect("warm scan");
    let (_warm_idx, _) = db
        .query_with_stats("SELECT id, val FROM items WHERE cat = 7;")
        .expect("warm idx");

    let mut total_hits = 0_u64;
    let mut total_misses = 0_u64;
    for _ in 0..10 {
        let (cnt_res, cnt_stats) = db
            .query_with_stats("SELECT COUNT(*) FROM items;")
            .expect("warm count");
        assert_eq!(cnt_res.rows[0][0], Value::Integer(300));
        total_hits += cnt_stats.cache_hits;
        total_misses += cnt_stats.cache_misses;

        let (pt_res, pt_stats) = db
            .query_with_stats("SELECT id, val FROM items WHERE cat = 7;")
            .expect("warm point lookup");
        assert_eq!(pt_res.rows.len(), 12);
        total_hits += pt_stats.cache_hits;
        total_misses += pt_stats.cache_misses;
    }

    let total = total_hits + total_misses;
    assert!(total > 0);
    assert!(
        total_hits * 100 > total * 90,
        "expected >90% warm cache hit rate (hits={total_hits}, misses={total_misses}, total={total})"
    );
}

#[test]
fn m24_02_warm_reads_perform_version_window_checks_with_zero_extra_read_page_calls() {
    let mem = MemoryPageStore::new_empty(PageSize::new(4096).unwrap()).expect("mem store");
    let (counting_store, counts) = CountingPageStore::new(mem);
    let mut db = Database::from_parts(counting_store, MemoryJournalStore::default(), 64)
        .expect("open counting db");

    db.execute(
        "BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, v TEXT);\nCREATE INDEX idx_k ON t(k);\nINSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c');\nCOMMIT;",
    )
    .expect("seed");

    // Warm read once so clean pages and validation snapshot are populated.
    let (r0, s0) = db
        .query_with_stats("SELECT v FROM t WHERE k = 20;")
        .expect("initial read");
    assert_eq!(r0.rows, vec![vec![Value::Text("b".to_owned())]]);
    assert!(s0.cache_hits + s0.cache_misses > 0);

    let after_warm = *counts.lock().unwrap();

    for _ in 0..10 {
        let (res, stats) = db
            .query_with_stats("SELECT v FROM t WHERE k = 20;")
            .expect("warm repeated read");
        assert_eq!(res.rows, vec![vec![Value::Text("b".to_owned())]]);
        assert_eq!(stats.cache_misses, 0, "warm reads must not miss");
        assert!(stats.cache_hits > 0, "warm reads must hit cache");
    }

    let after_10 = *counts.lock().unwrap();
    assert_eq!(
        after_10.read_pages, after_warm.read_pages,
        "10 warm reads must perform 0 additional full-page storage reads"
    );
    assert_eq!(
        after_10.read_version_windows - after_warm.read_version_windows,
        10,
        "each shared read validates the 20-byte version window once"
    );
}

#[test]
fn m24_03_cross_handle_insert_invalidates_stale_reader_and_rewarms() {
    let tmp = TempDbDir::new("cross_insert");
    let db_path = tmp.path("shared.db");

    {
        let mut init = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");
        init.execute(
            "BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT);\nINSERT INTO t VALUES (1, 'one'), (2, 'two');\nCOMMIT;",
        )
        .expect("seed");
    }

    let mut handle_a = Database::open(&db_path).expect("open A");
    let mut handle_b = Database::open(&db_path).expect("open B");

    // Warm Handle A's page cache across multiple reads.
    assert_eq!(
        handle_a.query("SELECT COUNT(*) FROM t;").unwrap().rows[0][0],
        Value::Integer(2)
    );
    let (_r_warm, s_warm) = handle_a
        .query_with_stats("SELECT name FROM t ORDER BY id;")
        .unwrap();
    assert_eq!(s_warm.cache_misses, 0);
    assert!(s_warm.cache_hits > 0);

    let counter_before = read_header_u32(&db_path, 24);

    // Handle B executes a leaf-only Page 2+ INSERT (no page growth).
    handle_b
        .execute("INSERT INTO t VALUES (3, 'three');")
        .expect("insert on B");

    let counter_after = read_header_u32(&db_path, 24);
    let valid_for_after = read_header_u32(&db_path, 92);
    assert_eq!(counter_after, counter_before.wrapping_add(1));
    assert_eq!(valid_for_after, counter_after);

    // Handle A must detect change_counter bump, invalidate clean pages, and return 3 rows.
    let (res_after, stats_after) = handle_a
        .query_with_stats("SELECT name FROM t ORDER BY id;")
        .expect("query A after B insert");
    assert_eq!(
        res_after.rows,
        vec![
            vec![Value::Text("one".to_owned())],
            vec![Value::Text("two".to_owned())],
            vec![Value::Text("three".to_owned())],
        ]
    );
    assert!(
        stats_after.cache_misses > 0,
        "stale clean cache must invalidate on cross-handle commit"
    );

    // Subsequent read on Handle A hits the re-warmed cache cleanly.
    let (_res_rewarm, stats_rewarm) = handle_a
        .query_with_stats("SELECT COUNT(*) FROM t;")
        .expect("rewarmed query A");
    assert_eq!(stats_rewarm.cache_misses, 0);
    assert!(stats_rewarm.cache_hits > 0);

    // Also verify shared MemoryPageStore handles follow the same coherence contract.
    let mem_a = MemoryPageStore::new_empty(PageSize::new(4096).unwrap()).expect("mem A");
    let mem_b = mem_a.open_shared_handle();
    let mut mem_db_a =
        Database::from_parts(mem_a, MemoryJournalStore::default(), 64).expect("mem db A");
    mem_db_a
        .execute("BEGIN; CREATE TABLE m (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO m VALUES (1, 'a'); COMMIT;")
        .unwrap();
    let mut mem_db_b =
        Database::from_parts(mem_b, MemoryJournalStore::default(), 64).expect("mem db B");
    assert_eq!(
        mem_db_a.query("SELECT v FROM m;").unwrap().rows,
        vec![vec![Value::Text("a".to_owned())]]
    );
    mem_db_b
        .execute("INSERT INTO m VALUES (2, 'b');")
        .expect("mem insert B");
    assert_eq!(
        mem_db_a.query("SELECT v FROM m ORDER BY id;").unwrap().rows,
        vec![
            vec![Value::Text("a".to_owned())],
            vec![Value::Text("b".to_owned())],
        ]
    );
}

#[test]
fn m24_04_cross_handle_update_and_delete_page_two_only_invalidates_reader() {
    let tmp = TempDbDir::new("cross_upd_del");
    let db_path = tmp.path("upd_del.db");

    {
        let mut init = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");
        init.execute(
            "BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);\nINSERT INTO t VALUES (1, 10), (2, 20), (3, 30);\nCOMMIT;",
        )
        .expect("seed");
    }

    let mut reader = Database::open(&db_path).expect("reader");
    let mut writer = Database::open(&db_path).expect("writer");

    assert_eq!(
        reader
            .query("SELECT id, v FROM t ORDER BY id;")
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Integer(10)],
            vec![Value::Integer(2), Value::Integer(20)],
            vec![Value::Integer(3), Value::Integer(30)],
        ]
    );

    let c1 = read_header_u32(&db_path, 24);
    writer
        .execute("UPDATE t SET v = 200 WHERE id = 2;")
        .expect("update on page 2 only");
    let c2 = read_header_u32(&db_path, 24);
    assert_eq!(c2, c1.wrapping_add(1));

    assert_eq!(
        reader
            .query("SELECT id, v FROM t ORDER BY id;")
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Integer(10)],
            vec![Value::Integer(2), Value::Integer(200)],
            vec![Value::Integer(3), Value::Integer(30)],
        ]
    );

    writer
        .execute("DELETE FROM t WHERE id = 1;")
        .expect("delete on page 2 only");
    let c3 = read_header_u32(&db_path, 24);
    assert_eq!(c3, c2.wrapping_add(1));

    assert_eq!(
        reader
            .query("SELECT id, v FROM t ORDER BY id;")
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(2), Value::Integer(200)],
            vec![Value::Integer(3), Value::Integer(30)],
        ]
    );
}

#[test]
fn m24_05_external_sqlite_data_changes_are_detected_by_warm_handle() {
    let tmp = TempDbDir::new("ext_sqlite_dml");
    let db_path = tmp.path("ext_dml.db");

    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");
    db.execute(
        "BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, label TEXT);\nINSERT INTO t VALUES (1, 'alpha'), (2, 'beta');\nCOMMIT;",
    )
    .expect("seed");

    // Warm Handle A twice.
    assert_eq!(
        db.query("SELECT COUNT(*) FROM t;").unwrap().rows[0][0],
        Value::Integer(2)
    );
    let (_r2, s2) = db
        .query_with_stats("SELECT label FROM t ORDER BY id;")
        .unwrap();
    assert_eq!(s2.cache_misses, 0);

    // Mutate the file via official SQLite 3.55.0 CLI while `db` remains open & unlocked.
    run_sqlite(
        &db_path,
        "UPDATE t SET label = 'BETA_EXT' WHERE id = 2; INSERT INTO t VALUES (3, 'gamma_ext');",
    );

    let (after_res, after_stats) = db
        .query_with_stats("SELECT label FROM t ORDER BY id;")
        .expect("query after external sqlite DML");
    assert!(after_stats.cache_misses > 0);
    assert_eq!(
        after_res.rows,
        vec![
            vec![Value::Text("alpha".to_owned())],
            vec![Value::Text("BETA_EXT".to_owned())],
            vec![Value::Text("gamma_ext".to_owned())],
        ]
    );
    drop(db);
    assert_eq!(run_sqlite(&db_path, "PRAGMA integrity_check;"), "ok");
}

#[test]
fn m24_06_external_sqlite_and_peer_ddl_reload_schema_cookie_and_catalog() {
    let tmp = TempDbDir::new("ext_sqlite_ddl");
    let db_path = tmp.path("ext_ddl.db");

    let mut handle_a = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");
    handle_a
        .execute("BEGIN;\nCREATE TABLE t1 (id INTEGER PRIMARY KEY, k INTEGER);\nINSERT INTO t1 VALUES (1, 10), (2, 20);\nCOMMIT;")
        .expect("seed");

    // Warm Handle A.
    assert_eq!(
        handle_a
            .query("SELECT k FROM t1 WHERE id = 1;")
            .unwrap()
            .rows,
        vec![vec![Value::Integer(10)]]
    );
    let cookie_initial = read_header_u32(&db_path, 40);

    // Peer Rust Handle B creates an index -> must bump schema_cookie [40..44).
    {
        let mut handle_b = Database::open(&db_path).expect("open B");
        handle_b
            .execute("CREATE INDEX idx_t1_k ON t1(k);")
            .expect("B create index");
    }
    let cookie_after_b = read_header_u32(&db_path, 40);
    assert_eq!(cookie_after_b, cookie_initial.wrapping_add(1));

    // Handle A writes to t1 AFTER Handle B added `idx_t1_k`: Handle A MUST reload catalog BEFORE planning INSERT!
    handle_a
        .execute("INSERT INTO t1 VALUES (3, 30);")
        .expect("A insert after B created index");
    assert!(handle_a.catalog().get_index("idx_t1_k").is_some());

    // Official SQLite 3.55.0 executes DDL externally (CREATE TABLE t2 + CREATE INDEX).
    run_sqlite(
        &db_path,
        "CREATE TABLE t2 (id INTEGER PRIMARY KEY, note TEXT); INSERT INTO t2 VALUES (10, 'from_sqlite');",
    );
    let cookie_after_sqlite = read_header_u32(&db_path, 40);
    assert!(cookie_after_sqlite > cookie_after_b);

    // Handle A queries newly created external table `t2` without reopening!
    let res_t2 = handle_a
        .query("SELECT note FROM t2 WHERE id = 10;")
        .expect("query new external table t2 on warm Handle A");
    assert_eq!(
        res_t2.rows,
        vec![vec![Value::Text("from_sqlite".to_owned())]]
    );
    assert!(handle_a.catalog().get_table("t2").is_some());

    // Handle A can also start `with_transaction` / `BEGIN` and write into `t2` cleanly.
    handle_a
        .execute("BEGIN;\nINSERT INTO t2 VALUES (11, 'from_rust');\nCOMMIT;")
        .expect("write into externally created table");

    drop(handle_a);
    assert_eq!(run_sqlite(&db_path, "PRAGMA integrity_check;"), "ok");
    assert_eq!(run_sqlite(&db_path, "SELECT COUNT(*) FROM t2;"), "2");
}

#[test]
fn m24_07_change_counter_wraps_u32_max_to_zero_without_stale_reads() {
    let tmp = TempDbDir::new("counter_wrap");
    let db_path = tmp.path("wrap.db");

    {
        let mut init = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");
        init.execute("BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);\nINSERT INTO t VALUES (1, 'init');\nCOMMIT;")
            .expect("seed");
    }

    // Force change_counter [24..28) and version_valid_for [92..96) to u32::MAX on disk.
    patch_header_u32(&db_path, 24, u32::MAX);
    patch_header_u32(&db_path, 92, u32::MAX);

    let mut reader = Database::open(&db_path).expect("reader");
    let mut writer = Database::open(&db_path).expect("writer");

    assert_eq!(
        reader.query("SELECT v FROM t WHERE id = 1;").unwrap().rows,
        vec![vec![Value::Text("init".to_owned())]]
    );
    assert_eq!(
        &reader.pager().validated_snapshot().unwrap().db_file_vers[0..4],
        &u32::MAX.to_be_bytes()
    );

    // Leaf-only write wraps change_counter u32::MAX -> 0.
    writer
        .execute("INSERT INTO t VALUES (2, 'wrapped');")
        .expect("insert at u32::MAX");
    assert_eq!(read_header_u32(&db_path, 24), 0);
    assert_eq!(read_header_u32(&db_path, 92), 0);

    // Reader detects u32::MAX -> 0 wraparound and observes new row.
    assert_eq!(
        reader.query("SELECT v FROM t ORDER BY id;").unwrap().rows,
        vec![
            vec![Value::Text("init".to_owned())],
            vec![Value::Text("wrapped".to_owned())],
        ]
    );

    // Also test a page-allocating write wrapping u32::MAX -> 0 (must advance by exactly +1).
    drop(reader);
    drop(writer);
    patch_header_u32(&db_path, 24, u32::MAX);
    patch_header_u32(&db_path, 92, u32::MAX);
    let mut growing_writer = Database::open(&db_path).expect("growing writer");
    growing_writer
        .execute("CREATE TABLE t_grow (id INTEGER PRIMARY KEY, x INTEGER);")
        .expect("growing DDL at u32::MAX");
    assert_eq!(read_header_u32(&db_path, 24), 0);
    assert_eq!(read_header_u32(&db_path, 92), 0);
    drop(growing_writer);
    assert_eq!(run_sqlite(&db_path, "PRAGMA integrity_check;"), "ok");
}

#[test]
fn m24_08_truncated_file_invalidates_cache_and_errors_cleanly() {
    let tmp = TempDbDir::new("truncate");
    let db_path = tmp.path("trunc.db");

    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");
    db.execute("BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);\nINSERT INTO t VALUES (1, 'hello');\nCOMMIT;")
        .expect("seed");

    assert_eq!(
        db.query("SELECT v FROM t;").unwrap().rows,
        vec![vec![Value::Text("hello".to_owned())]]
    );
    assert!(db.pager().validated_snapshot().is_some());

    // Truncate file below 100 bytes externally while unlocked.
    {
        let f = OpenOptions::new()
            .write(true)
            .open(&db_path)
            .expect("open for truncate");
        f.set_len(50).expect("truncate to 50 bytes");
        f.sync_all().expect("sync truncate");
    }

    // Query must NOT return stale cached 'hello'; validate_cache must invalidate on < 100 bytes.
    let err = db
        .query("SELECT v FROM t;")
        .expect_err("truncated database must fail cleanly");
    assert!(matches!(
        err,
        EngineError::Transaction(_) | EngineError::Schema(_)
    ));
    assert!(
        db.pager().validated_snapshot().is_none(),
        "truncated header must leave pager unvalidated"
    );
    drop(db);

    // Reopening truncated file is rejected cleanly.
    assert!(Database::open(&db_path).is_err());
}

#[test]
fn m24_09_database_replacement_detection_and_identical_header_boundary() {
    let tmp = TempDbDir::new("replace_db");
    let db1_path = tmp.path("db1.db");
    let db2_path = tmp.path("db2.db");
    let db_same_len_path = tmp.path("db_same_len.db");

    {
        let mut d1 = Database::create(&db1_path, PageSize::new(4096).unwrap()).expect("create d1");
        d1.execute("BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);\nINSERT INTO t VALUES (1, 'from_db1');\nCOMMIT;")
            .unwrap();

        let mut d2 = Database::create(&db2_path, PageSize::new(4096).unwrap()).expect("create d2");
        d2.execute("BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);\nINSERT INTO t VALUES (1, 'from_db2'), (2, 'extra_row');\nCREATE TABLE t2 (x INTEGER PRIMARY KEY);\nCOMMIT;")
            .unwrap();
    }

    // Copy distinct d2 bytes over d1 (Windows-portable: overwrite in-place while unlocked, and test close+replace+reopen).
    let mut handle = Database::open(&db1_path).expect("open db1");
    assert_eq!(
        handle.query("SELECT v FROM t;").unwrap().rows,
        vec![vec![Value::Text("from_db1".to_owned())]]
    );

    let d2_bytes = std::fs::read(&db2_path).expect("read db2");
    {
        let mut f = OpenOptions::new()
            .write(true)
            .truncate(false)
            .open(&db1_path)
            .expect("open db1 for overwrite");
        f.set_len(u64::try_from(d2_bytes.len()).unwrap()).unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&d2_bytes).unwrap();
        f.sync_all().unwrap();
    }

    // Because physical_len and [24..44) changed, the live handle invalidates cache & schema and reads db2's data.
    assert_eq!(
        handle.query("SELECT v FROM t ORDER BY id;").unwrap().rows,
        vec![
            vec![Value::Text("from_db2".to_owned())],
            vec![Value::Text("extra_row".to_owned())],
        ]
    );
    drop(handle);

    // Documented SQLite boundary: if an external file of IDENTICAL length AND IDENTICAL [24..44)
    // header bytes replaces a cached file in-place without changing change_counter, page_count,
    // freelist, or schema_cookie, header+length validation treats the cache as valid until reopen.
    let db1_now = std::fs::read(&db1_path).expect("read db1_now");
    let mut alt = Database::create(&db_same_len_path, PageSize::new(4096).unwrap()).unwrap();
    alt.execute("BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);\nINSERT INTO t VALUES (1, 'stealth');\nCOMMIT;")
        .unwrap();
    drop(alt);

    let mut stealth_bytes = std::fs::read(&db_same_len_path).expect("read stealth");
    stealth_bytes.resize(db1_now.len(), 0);
    stealth_bytes[24..44].copy_from_slice(&db1_now[24..44]);
    stealth_bytes[92..96].copy_from_slice(&db1_now[92..96]);

    let mut same_len_handle = Database::open(&db1_path).expect("open db1 again");
    let _warm = same_len_handle
        .query("SELECT v FROM t ORDER BY id;")
        .unwrap();
    {
        let mut f = OpenOptions::new().write(true).open(&db1_path).unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&stealth_bytes).unwrap();
        f.sync_all().unwrap();
    }
    // Cached version window [24..44) and physical_len are byte-identical -> clean cache hit preserved.
    let (_cached_res, cached_stats) = same_len_handle
        .query_with_stats("SELECT v FROM t ORDER BY id;")
        .unwrap();
    assert_eq!(cached_stats.cache_misses, 0);
    drop(same_len_handle);

    // Close + reopen observes the replaced file on disk cleanly.
    let mut reopened = Database::open(&db1_path).expect("reopen after replacement");
    assert_eq!(
        reopened.query("SELECT v FROM t;").unwrap().rows,
        vec![vec![Value::Text("stealth".to_owned())]]
    );
}

#[test]
fn m24_10_rollback_marks_pager_unvalidated_and_prevents_stale_reads() {
    let tmp = TempDbDir::new("rollback_inv");
    let db_path = tmp.path("rb.db");

    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");
    db.execute("BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);\nINSERT INTO t VALUES (1, 'original');\nCOMMIT;")
        .expect("seed");

    assert_eq!(
        db.query("SELECT v FROM t WHERE id = 1;").unwrap().rows,
        vec![vec![Value::Text("original".to_owned())]]
    );
    assert!(db.pager().validated_snapshot().is_some());

    // Explicit ROLLBACK in SQL discards dirty pages and triggers clean reload.
    let res = db
        .execute("BEGIN;\nUPDATE t SET v = 'mutated' WHERE id = 1;\nROLLBACK;")
        .expect("rollback script");
    assert_eq!(
        res,
        vec![
            ExecutionResult::Ok,
            ExecutionResult::RowsAffected(1),
            ExecutionResult::Ok,
        ]
    );
    assert_eq!(
        db.query("SELECT v FROM t WHERE id = 1;").unwrap().rows,
        vec![vec![Value::Text("original".to_owned())]]
    );

    // Error-triggered rollback inside `with_transaction` also leaves cache coherent.
    let tx_err = db.with_transaction(|tx| -> Result<(), EngineError> {
        tx.execute("INSERT INTO t VALUES (2, 'uncommitted');")?;
        tx.execute("CREATE TABLE temp_abort (id INTEGER PRIMARY KEY);")?;
        Err(EngineError::Execution("forced abort".to_owned()))
    });
    assert!(tx_err.is_err());
    assert!(db.catalog().get_table("temp_abort").is_none());
    assert_eq!(
        db.query("SELECT v FROM t ORDER BY id;").unwrap().rows,
        vec![vec![Value::Text("original".to_owned())]]
    );
}

#[test]
fn m24_11_hot_journal_recovery_invalidates_warm_cache() {
    let tmp = TempDbDir::new("hot_journal_inv");
    let db_path = tmp.path("hot.db");
    let journal_path = journal_path_for(&db_path);

    {
        let mut init = Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create");
        init.execute("BEGIN;\nCREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);\nINSERT INTO t VALUES (1, 'clean_committed');\nCOMMIT;")
            .expect("seed");
    }

    let mut handle_a = Database::open(&db_path).expect("open A");
    assert_eq!(
        handle_a.query("SELECT v FROM t ORDER BY id;").unwrap().rows,
        vec![vec![Value::Text("clean_committed".to_owned())]]
    );
    assert!(handle_a.pager().validated_snapshot().is_some());

    // Simulate a writer that captured original Page 1 & Page 2 pre-images into a hot journal,
    // flushed modified Page 2 bytes to the main DB file (even WITHOUT updating Page 1's change_counter!),
    // and crashed before removing the hot journal.
    let orig_bytes = std::fs::read(&db_path).expect("read original db");
    let p1_orig = orig_bytes[0..4096].to_vec();
    let p2_orig = orig_bytes[4096..8192].to_vec();

    // Create a hot journal using official `sqlite_journal` FileJournalStore.
    {
        let mut js = FileJournalStore::for_database(&db_path);
        let nonce = 0x1234_5678_u32;
        let hdr = encode_journal_header(&JournalHeader {
            record_count: 2,
            nonce,
            initial_db_pages: 2,
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size: 4096,
        })
        .expect("encode hdr");
        js.create_with_header(&hdr).expect("create hot journal");
        js.append(&encode_journal_record(
            PageId::new(1).unwrap(),
            &p1_orig,
            nonce,
        ))
        .expect("append p1");
        js.append(&encode_journal_record(
            PageId::new(2).unwrap(),
            &p2_orig,
            nonce,
        ))
        .expect("append p2");
        js.sync().expect("sync hot journal");
    }
    assert!(journal_path.exists());

    // Overwrite Page 2 on disk with uncommitted garbage while leaving Page 1's change_counter unchanged!
    {
        let mut f = OpenOptions::new().write(true).open(&db_path).unwrap();
        f.seek(SeekFrom::Start(4096)).unwrap();
        f.write_all(&vec![0xAB_u8; 4096]).unwrap();
        f.sync_all().unwrap();
    }

    // Handle A runs a SELECT -> must recover hot journal, call mark_unvalidated(), invalidate cache,
    // and return 'clean_committed' (and delete the hot journal).
    let rows = handle_a
        .query("SELECT v FROM t ORDER BY id;")
        .expect("query after hot journal recovery")
        .rows;
    assert_eq!(rows, vec![vec![Value::Text("clean_committed".to_owned())]]);
    assert!(!journal_path.exists());

    drop(handle_a);
    assert_eq!(run_sqlite(&db_path, "PRAGMA integrity_check;"), "ok");
}
