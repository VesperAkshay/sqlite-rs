//! Integration tests for `DROP TABLE` / `DROP INDEX` and Format 3 B-tree freelist reclamation.

mod common;

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{
    DatabaseFile, FileJournalStore, JournalStore, PageId, WritablePageStore,
};
use sqlite_core::{Database, PageSize, Value};

fn temp_db_path(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_drop_{label}_{}_{}.db",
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
        "sqlite3 failed ({:?}) on {}: stdout='{}' stderr='{}'",
        output.status.code(),
        db_path.display(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .replace("\r\n", "\n")
}

/// Run `PRAGMA integrity_check` via the reference SQLite CLI and assert it returns `ok`.
fn assert_integrity(db_path: &Path) {
    let sqlite = common::resolve_sqlite3_bin();
    if !sqlite.exists() {
        return;
    }
    let result = run_sqlite(db_path, "PRAGMA integrity_check;");
    assert_eq!(
        result,
        "ok",
        "PRAGMA integrity_check failed for {}",
        db_path.display()
    );
}

/// Reads `(page_count, first_trunk, freelist_count, schema_cookie)` from page 1 of a closed DB.
fn read_header_counters(db_path: &Path) -> (u32, u32, u32, u32) {
    let bytes = std::fs::read(db_path).expect("db file must be readable");
    assert!(bytes.len() >= 100, "db header must be >= 100 bytes");
    let page_count = u32::from_be_bytes([bytes[28], bytes[29], bytes[30], bytes[31]]);
    let first_trunk = u32::from_be_bytes([bytes[32], bytes[33], bytes[34], bytes[35]]);
    let freelist_count = u32::from_be_bytes([bytes[36], bytes[37], bytes[38], bytes[39]]);
    let schema_cookie = u32::from_be_bytes([bytes[40], bytes[41], bytes[42], bytes[43]]);
    (page_count, first_trunk, freelist_count, schema_cookie)
}

// ---------------------------------------------------------------------------
// 1. Basic DROP TABLE + reopen + integrity_check
// ---------------------------------------------------------------------------
#[test]
fn drop_table_basic_persists_and_passes_integrity() {
    let db_path = temp_db_path("drop_table_basic");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
            .unwrap();
        db.execute("INSERT INTO t1 VALUES (1, 'hello'), (2, 'world')")
            .unwrap();
        db.execute("DROP TABLE t1").unwrap();
    }

    {
        let mut db = Database::open(&db_path).expect("reopen db");
        let rows = db
            .query("SELECT name FROM sqlite_schema WHERE type='table'")
            .unwrap();
        assert!(
            rows.rows.is_empty(),
            "expected no tables after DROP TABLE, got {:?}",
            rows.rows
        );
    }

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 2. Basic DROP INDEX + verify query correctness + integrity_check
// ---------------------------------------------------------------------------
#[test]
fn drop_index_basic_query_still_correct() {
    let db_path = temp_db_path("drop_idx_basic");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_val ON t(val)").unwrap();
        for i in 0..20_i64 {
            db.execute(&format!("INSERT INTO t VALUES ({i}, 'v{i}')"))
                .unwrap();
        }
        db.execute("DROP INDEX idx_val").unwrap();

        let rows = db.query("SELECT id FROM t WHERE val = 'v5'").unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(rows.rows[0][0], Value::Integer(5));
    }

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 3. IF EXISTS no-op for missing table/index — schema_cookie must NOT change
// ---------------------------------------------------------------------------
#[test]
fn drop_if_exists_noop_on_missing() {
    let db_path = temp_db_path("drop_if_exists_noop");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
    }
    let (_, _, _, cookie_before) = read_header_counters(&db_path);

    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("DROP TABLE IF EXISTS no_such_table").unwrap();
        db.execute("DROP INDEX IF EXISTS no_such_index").unwrap();
        db.execute("DROP TABLE IF EXISTS sqlite_stat1").unwrap();
        db.execute("DROP INDEX IF EXISTS sqlite_autoindex_missing_1")
            .unwrap();

        let rows = db
            .query("SELECT name FROM sqlite_schema WHERE type='table' AND name='t'")
            .unwrap();
        assert_eq!(rows.rows.len(), 1);
    }

    let (_, _, _, cookie_after) = read_header_counters(&db_path);
    assert_eq!(
        cookie_before, cookie_after,
        "schema_cookie must not change on IF EXISTS no-op"
    );

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 4. DROP without IF EXISTS on missing table/index/stat1 returns an error
// ---------------------------------------------------------------------------
#[test]
fn drop_without_if_exists_errors_on_missing() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();

    let err_tbl = db.execute("DROP TABLE no_such_table").unwrap_err();
    let msg_tbl = err_tbl.to_string();
    assert!(
        msg_tbl.contains("no such table") || msg_tbl.contains("no_such_table"),
        "unexpected error message: {msg_tbl}"
    );

    let err_idx = db.execute("DROP INDEX no_such_index").unwrap_err();
    let msg_idx = err_idx.to_string();
    assert!(
        msg_idx.contains("no such index") || msg_idx.contains("no_such_index"),
        "unexpected error message: {msg_idx}"
    );

    let err_stat1 = db.execute("DROP TABLE sqlite_stat1").unwrap_err();
    assert!(err_stat1.to_string().contains("no such table"));
}

// ---------------------------------------------------------------------------
// 5. Reject DROP TABLE on reserved sqlite_* names (except sqlite_stat1)
// ---------------------------------------------------------------------------
#[test]
fn drop_table_rejects_reserved_sqlite_names() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();

    for reserved in &[
        "sqlite_schema",
        "sqlite_master",
        "sqlite_sequence",
        "sqlite_temp_master",
    ] {
        for sql in [
            format!("DROP TABLE {reserved}"),
            format!("DROP TABLE IF EXISTS {reserved}"),
        ] {
            let result = db.execute(&sql);
            assert!(result.is_err(), "expected error for `{sql}`, got Ok");
            let msg = result.unwrap_err().to_string();
            assert!(
                msg.contains("reserved") || msg.contains("sqlite_"),
                "unexpected error for `{sql}`: {msg}"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// 6. DROP TABLE sqlite_stat1 is allowed (parity with SQLite 3.55.0)
// ---------------------------------------------------------------------------
#[test]
fn drop_table_sqlite_stat1_allowed() {
    let db_path = temp_db_path("drop_stat1");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER)")
            .unwrap();
        db.execute("CREATE INDEX idx_val ON t(val)").unwrap();
        for i in 0..20_i64 {
            db.execute(&format!("INSERT INTO t VALUES ({i}, {i})"))
                .unwrap();
        }
        db.execute("ANALYZE").unwrap();

        let tables = db
            .query("SELECT name FROM sqlite_schema WHERE type='table'")
            .unwrap();
        let names: Vec<String> = tables
            .rows
            .iter()
            .filter_map(|r| match r.first() {
                Some(Value::Text(s)) => Some(s.clone()),
                _ => None,
            })
            .collect();
        assert!(
            names.iter().any(|n| n == "sqlite_stat1"),
            "stat1 should exist after ANALYZE: {names:?}"
        );

        db.execute("DROP TABLE sqlite_stat1").unwrap();

        let tables2 = db
            .query("SELECT name FROM sqlite_schema WHERE type='table'")
            .unwrap();
        let names2: Vec<String> = tables2
            .rows
            .iter()
            .filter_map(|r| match r.first() {
                Some(Value::Text(s)) => Some(s.clone()),
                _ => None,
            })
            .collect();
        assert!(
            !names2.iter().any(|n| n == "sqlite_stat1"),
            "stat1 should be gone: {names2:?}"
        );
    }

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 7. Reject DROP INDEX on SQLite-created auto-index, and reclaim it on DROP TABLE
// ---------------------------------------------------------------------------
#[test]
fn drop_index_rejects_auto_index_and_drop_table_reclaims_it() {
    let db_path = temp_db_path("drop_auto_idx");
    cleanup(&db_path);

    let sqlite = common::resolve_sqlite3_bin();
    assert!(
        sqlite.exists(),
        "sqlite3 CLI required for autoindex fixture"
    );

    // Initialize a clean `auto_vacuum = NONE` Format 3 DB before invoking the SQLite CLI
    // (macOS system `sqlite3` may default new files to `auto_vacuum`, adding a ptrmap page).
    {
        let _db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    }

    // Populate via SQLite CLI with TEXT PRIMARY KEY -> real sqlite_autoindex_t_1 (`sql IS NULL`).
    run_sqlite(
        &db_path,
        "CREATE TABLE t (id TEXT PRIMARY KEY, code TEXT NOT NULL); \
         INSERT INTO t VALUES ('k1', 'a'), ('k2', 'b'), ('k3', 'c');",
    );

    {
        let mut db = Database::open(&db_path).unwrap();
        let err = db.execute("DROP INDEX sqlite_autoindex_t_1").unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("auto-index") || msg.contains("sqlite_autoindex_t_1"),
            "unexpected error dropping autoindex: {msg}"
        );

        // Even with IF EXISTS, dropping an existing auto-index must fail.
        assert!(
            db.execute("DROP INDEX IF EXISTS sqlite_autoindex_t_1")
                .is_err()
        );

        // Dropping the owning table MUST reclaim both table pages and the auto-index's pages!
        db.execute("DROP TABLE t").unwrap();
    }

    let (page_count, first_trunk, freelist_count, _) = read_header_counters(&db_path);
    assert!(
        page_count >= 3,
        "expected table + autoindex pages before drop"
    );
    assert_ne!(first_trunk, 0);
    assert_eq!(
        freelist_count,
        page_count - 1,
        "all pages except page 1 must be reclaimed (including autoindex)"
    );

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 8. Multi-index + overflow table drop — exact freelist reclamation
// ---------------------------------------------------------------------------
#[test]
fn drop_table_with_multiple_indexes_and_overflow_reclaims_exact_pages() {
    let db_path = temp_db_path("drop_multi_idx_ovfl");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c INTEGER)")
            .unwrap();
        db.execute("CREATE INDEX ia ON t(a)").unwrap();
        db.execute("CREATE INDEX ib ON t(b)").unwrap();
        db.execute("CREATE INDEX ic ON t(c)").unwrap();

        let big = "Z".repeat(5500);
        for i in 0..30_i64 {
            db.execute(&format!(
                "INSERT INTO t VALUES ({i}, 'aval{i}_{big}', 'bval{i}', {i})"
            ))
            .unwrap();
        }
    }

    let (pc_before, _, fl_before, _) = read_header_counters(&db_path);
    assert_eq!(fl_before, 0);
    assert!(pc_before > 30, "expected overflow + index pages");
    let size_before = std::fs::metadata(&db_path).unwrap().len();

    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("DROP TABLE t").unwrap();
    }

    let (pc_after, first_trunk, fl_after, _) = read_header_counters(&db_path);
    let size_after = std::fs::metadata(&db_path).unwrap().len();
    assert_eq!(
        pc_before, pc_after,
        "file page_count must not shrink on DROP"
    );
    assert_eq!(size_before, size_after, "file size must not change on DROP");
    assert_ne!(first_trunk, 0);
    assert_eq!(
        fl_after,
        pc_after - 1,
        "every table, index, and overflow page must be reclaimed onto freelist"
    );

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 9. Multi-trunk freelist chain (> write_cap pages freed) + multi-trunk pop
// ---------------------------------------------------------------------------
#[test]
fn multi_trunk_freelist_chain_and_reuse() {
    let db_path = temp_db_path("multi_trunk_freelist");
    cleanup(&db_path);

    // 512-byte pages: write_cap = 512/4 - 8 = 120 leaves per trunk!
    // Inserting 60 rows with ~2200-byte overflow payload produces ~270+ pages -> 3 trunk pages.
    {
        let mut db = Database::create(&db_path, PageSize::new(512).unwrap()).unwrap();
        db.execute("CREATE TABLE big (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let payload = "M".repeat(2200);
        for i in 0..60_i64 {
            db.execute(&format!("INSERT INTO big VALUES ({i}, '{payload}')"))
                .unwrap();
        }
        db.execute("DROP TABLE big").unwrap();
    }

    let (pc_after_drop, first_trunk, fl_after_drop, _) = read_header_counters(&db_path);
    assert!(
        fl_after_drop > 250,
        "expected > 250 freed pages to span 3+ trunks at 512B pagesize, got {fl_after_drop}"
    );
    assert_ne!(first_trunk, 0);
    assert_eq!(fl_after_drop, pc_after_drop - 1);
    assert_integrity(&db_path);

    // Now reuse ALL freed pages across multiple trunks by creating & populating another table.
    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("CREATE TABLE big2 (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let payload = "N".repeat(2200);
        for i in 0..60_i64 {
            db.execute(&format!("INSERT INTO big2 VALUES ({i}, '{payload}')"))
                .unwrap();
        }
    }

    let (pc_after_reuse, _, fl_after_reuse, _) = read_header_counters(&db_path);
    assert_eq!(
        pc_after_reuse, pc_after_drop,
        "reusing freed multi-trunk pages must not grow the database"
    );
    assert!(
        fl_after_reuse < 20,
        "most multi-trunk pages should have been popped: remaining={fl_after_reuse}"
    );
    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 10. Freelist page reuse — zero file growth after DROP + INSERT
// ---------------------------------------------------------------------------
#[test]
fn freelist_pages_reused_after_drop_insert() {
    let db_path = temp_db_path("freelist_reuse");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE src (id INTEGER PRIMARY KEY, data TEXT)")
            .unwrap();
        let pad = "x".repeat(50);
        for i in 0..100_i64 {
            db.execute(&format!("INSERT INTO src VALUES ({i}, '{pad}')"))
                .unwrap();
        }
    }

    let (pc_before, _, _, _) = read_header_counters(&db_path);
    let size_before = std::fs::metadata(&db_path).unwrap().len();

    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("DROP TABLE src").unwrap();
        db.execute("CREATE TABLE dst (id INTEGER PRIMARY KEY, data TEXT)")
            .unwrap();
        let pad = "x".repeat(50);
        for i in 0..100_i64 {
            db.execute(&format!("INSERT INTO dst VALUES ({i}, '{pad}')"))
                .unwrap();
        }
    }

    let (pc_after, _, _, _) = read_header_counters(&db_path);
    let size_after = std::fs::metadata(&db_path).unwrap().len();
    assert!(
        pc_after <= pc_before && size_after <= size_before,
        "file should not grow beyond original size when freelist pages are reused; \
         pc {pc_before}->{pc_after}, size {size_before}->{size_after}"
    );

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 11. DROP TABLE rollback (SQL ROLLBACK + Rust with_transaction abort)
// ---------------------------------------------------------------------------
#[test]
fn drop_table_rollback_restores_fully() {
    let db_path = temp_db_path("drop_rollback");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        for i in 0..20_i64 {
            db.execute(&format!("INSERT INTO t VALUES ({i}, 'row{i}')"))
                .unwrap();
        }
        db.execute("CREATE INDEX idx_val ON t(val)").unwrap();
    }

    // Part A: Explicit SQL BEGIN ... DROP TABLE ... ROLLBACK
    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("BEGIN; DROP TABLE t; ROLLBACK;").unwrap();

        let rows = db.query("SELECT id FROM t ORDER BY id").unwrap();
        assert_eq!(rows.rows.len(), 20, "SQL ROLLBACK must restore all rows");

        let schema = db
            .query("SELECT name FROM sqlite_schema WHERE type='index' AND name='idx_val'")
            .unwrap();
        assert_eq!(schema.rows.len(), 1, "SQL ROLLBACK must restore index");
    }

    // Part B: Programmatic with_transaction abort after DROP INDEX + DROP TABLE
    {
        let mut db = Database::open(&db_path).unwrap();
        let res: Result<(), sqlite_core::EngineError> = db.with_transaction(|session| {
            session.execute("DROP INDEX idx_val")?;
            session.execute("DROP TABLE t")?;
            Err(sqlite_core::EngineError::Execution("abort drop".to_owned()))
        });
        assert!(res.is_err());

        let rows = db.query("SELECT id FROM t ORDER BY id").unwrap();
        assert_eq!(rows.rows.len(), 20, "tx abort must restore all rows");
    }

    let (_, _, fl_after, _) = read_header_counters(&db_path);
    assert_eq!(fl_after, 0, "freelist must still be empty after rollback");
    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 12. Same-tx create + populate + drop + commit — file remains valid
// ---------------------------------------------------------------------------
#[test]
fn create_populate_drop_in_same_tx() {
    let db_path = temp_db_path("create_pop_drop");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        let mut script =
            String::from("BEGIN;\nCREATE TABLE temp_t (id INTEGER PRIMARY KEY, x INTEGER);\n");
        for i in 0..50_i64 {
            let _ = writeln!(script, "INSERT INTO temp_t VALUES ({i}, {i});");
        }
        script.push_str(
            "CREATE INDEX idx_x ON temp_t(x);\n\
             DROP INDEX idx_x;\n\
             DROP TABLE temp_t;\n\
             COMMIT;",
        );
        db.execute(&script).unwrap();

        let rows = db.query("SELECT name FROM sqlite_schema").unwrap();
        assert!(
            rows.rows.is_empty(),
            "schema should be empty: {:?}",
            rows.rows
        );
    }

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 13. Failed INSERT (UNIQUE violation) after freelist pop restores freelist
// ---------------------------------------------------------------------------
#[test]
fn failed_insert_after_freelist_pop_restores_freelist() {
    let db_path = temp_db_path("failed_insert_freelist");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE drop_me (id INTEGER PRIMARY KEY, pad TEXT)")
            .unwrap();
        let pad = "P".repeat(200);
        for i in 0..30_i64 {
            db.execute(&format!("INSERT INTO drop_me VALUES ({i}, '{pad}')"))
                .unwrap();
        }
        db.execute("DROP TABLE drop_me").unwrap();
        db.execute("CREATE TABLE uniq_t (id INTEGER PRIMARY KEY, k INTEGER, body TEXT)")
            .unwrap();
        db.execute("CREATE UNIQUE INDEX idx_k ON uniq_t(k)")
            .unwrap();
        db.execute("INSERT INTO uniq_t VALUES (1, 100, 'seed')")
            .unwrap();
    }

    let (pc_before, trunk_before, fl_before, _) = read_header_counters(&db_path);
    assert!(fl_before > 0);

    {
        let mut db = Database::open(&db_path).unwrap();
        let big = "Q".repeat(5000); // forces overflow allocation from freelist BEFORE index UNIQUE fails
        let err = db
            .execute(&format!("INSERT INTO uniq_t VALUES (2, 100, '{big}')"))
            .unwrap_err();
        assert!(err.to_string().contains("UNIQUE") || err.to_string().contains("unique"));
    }

    let (pc_after, trunk_after, fl_after, _) = read_header_counters(&db_path);
    assert_eq!(pc_before, pc_after);
    assert_eq!(trunk_before, trunk_after);
    assert_eq!(
        fl_before, fl_after,
        "freelist must be restored atomically when INSERT fails on UNIQUE constraint"
    );

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 14. Crash recovery mid-DROP via hot journal restores table & freelist
// ---------------------------------------------------------------------------
#[test]
fn crash_recovery_mid_drop_restores_table_and_freelist() {
    let db_path = temp_db_path("crash_mid_drop");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(512).unwrap()).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        for i in 1..=10_i64 {
            db.execute(&format!("INSERT INTO t VALUES ({i}, 'keep-{i}')"))
                .unwrap();
        }
    }

    let orig_bytes = std::fs::read(&db_path).unwrap();
    let page_count = u32::try_from(orig_bytes.len() / 512).unwrap();
    assert!(page_count >= 2);

    // Simulate a crash midway through flushing a DROP TABLE transaction:
    // Hot journal contains pre-DROP Page 1 (and Page 2), while disk has mutated Page 1 header.
    {
        let nonce = 0xDEAD_BEEF_u32;
        let hdr = sqlite_journal::encode_journal_header(&sqlite_journal::JournalHeader {
            record_count: 2,
            nonce,
            initial_db_pages: page_count,
            sector_size: sqlite_journal::DEFAULT_SECTOR_SIZE,
            page_size: 512,
        })
        .unwrap();

        let mut jrnl = FileJournalStore::for_database(&db_path);
        jrnl.create_with_header(&hdr).unwrap();
        jrnl.append(&sqlite_journal::encode_journal_record(
            PageId::new(1).unwrap(),
            &orig_bytes[0..512],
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

        // Corrupt/partially update DB pages on disk as if DROP crashed mid-flush.
        let mut f = DatabaseFile::open_read_write(&db_path).unwrap();
        let mut mutated_p1 = orig_bytes[0..512].to_vec();
        mutated_p1[32..36].copy_from_slice(&2_u32.to_be_bytes());
        mutated_p1[36..40].copy_from_slice(&(page_count - 1).to_be_bytes());
        f.write_page(PageId::new(1).unwrap(), &mutated_p1).unwrap();
        let zeroed_p2 = vec![0_u8; 512];
        f.write_page(PageId::new(2).unwrap(), &zeroed_p2).unwrap();
        f.sync().unwrap();
    }

    // Reopening via Database::open must recover the hot journal cleanly.
    {
        let mut db = Database::open(&db_path).unwrap();
        let rows = db.query("SELECT id FROM t ORDER BY id").unwrap();
        assert_eq!(
            rows.rows.len(),
            10,
            "hot journal recovery must restore dropped table"
        );
    }

    let (_, first_trunk, fl_after, _) = read_header_counters(&db_path);
    assert_eq!(first_trunk, 0);
    assert_eq!(fl_after, 0);
    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 15. PreparedStatement invalidation after DROP + double-execute DROP IF EXISTS
// ---------------------------------------------------------------------------
#[test]
fn prepared_statement_invalidated_and_re_drop_safe() {
    let db_path = temp_db_path("prep_drop_safe");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        db.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
            .unwrap();

        let mut select_stmt = db.prepare("SELECT id, val FROM t ORDER BY id").unwrap();
        let mut drop_stmt = db.prepare("DROP TABLE IF EXISTS t").unwrap();

        // Execute prepared DROP TABLE IF EXISTS t -> drops `t`.
        db.execute_prepared(&mut drop_stmt).unwrap();

        // Stale SELECT prepared statement must fail re-prepare with TableNotFound.
        let select_res = db.query_prepared(&mut select_stmt);
        assert!(select_res.is_err(), "stale SELECT after DROP must fail");

        // Re-executing the SAME prepared `DROP TABLE IF EXISTS t` must be a safe no-op
        // (must NOT double-free `t`'s previously captured root_page).
        db.execute_prepared(&mut drop_stmt).unwrap();
    }

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 16. Splitting sqlite_schema (Page 1) while popping from the freelist
// ---------------------------------------------------------------------------
#[test]
fn sqlite_schema_split_while_popping_freelist() {
    let db_path = temp_db_path("schema_split_freelist_pop");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(512).unwrap()).unwrap();
        db.execute("CREATE TABLE seed (id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        let pad = "S".repeat(200);
        for i in 0..20_i64 {
            db.execute(&format!("INSERT INTO seed VALUES ({i}, '{pad}')"))
                .unwrap();
        }
        db.execute("DROP TABLE seed").unwrap();

        // Create enough tables on 512-byte pages to force `sqlite_schema` (Page 1) to split
        // WHILE freelist pages are being popped by both `allocate_table_leaf_page` and `allocate_blank`.
        for i in 0..10 {
            db.execute(&format!(
                "CREATE TABLE extra_{i:02} (id INTEGER PRIMARY KEY, col_a TEXT NOT NULL, col_b INTEGER)"
            ))
            .unwrap();
        }

        let tables = db
            .query("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
            .unwrap();
        assert_eq!(tables.rows.len(), 10);
    }

    assert_integrity(&db_path);
    cleanup(&db_path);
}
