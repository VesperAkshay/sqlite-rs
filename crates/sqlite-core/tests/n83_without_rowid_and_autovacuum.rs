//! End-to-end integration, Format 3 interop, `auto_vacuum`, and spill tests for Milestone `N8.3`:
//! 1. Bidirectional Format 3 interop for `WITHOUT ROWID` (`DELETE` & `WAL`)
//! 2. `PRAGMA auto_vacuum = FULL` shrink, Page 1 header offsets 52 & 64, and `integrity_check`
//! 3. `PRAGMA auto_vacuum = INCREMENTAL` & `PRAGMA incremental_vacuum(10)` / `PRAGMA incremental_vacuum`
//! 4. `VACUUM` mode transitions (`NONE -> FULL -> INCREMENTAL -> NONE`) with rowid, `WITHOUT ROWID`, views, and triggers
//! 5. Rollback, `SAVEPOINT`/`ROLLBACK TO`, and tight `max_dirty_pages` spill under `FULL` and `INCREMENTAL`

#![forbid(unsafe_code)]
#![allow(missing_docs)]
#![allow(clippy::cast_possible_wrap, clippy::cast_lossless)]

use std::fmt::Write as _;

mod common;

use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::{Database, EngineError, OpenOptions, QueryResult, Value};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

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
        let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let root =
            std::env::temp_dir().join(format!("sqlite_rs_n83_{label}_{mode}_{pid}_{nanos}_{seq}"));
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

fn query_i64<S, J>(db: &mut Database<S, J>, sql: &str) -> i64
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    let qr = query_result(db, sql);
    assert_eq!(
        qr.rows.len(),
        1,
        "expected 1 row for {sql}, got {:?}",
        qr.rows
    );
    match qr.rows[0][0] {
        Value::Integer(v) => v,
        ref other => panic!("expected Integer for {sql}, got {other:?}"),
    }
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

fn try_run_sqlite3_sql(db_path: &Path, sql: &str) -> Option<String> {
    let bin = common::resolve_sqlite3_bin();
    if !bin.is_file() {
        return None;
    }
    let Ok(out) = Command::new(&bin)
        .arg(db_path)
        .arg("-batch")
        .arg("-noheader")
        .arg(sql)
        .output()
    else {
        // External sqlite3 binary may not be executable in this sandbox (e.g. .exe on Linux).
        return None;
    };
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if stderr.contains("UtilConnectUnix") || stderr.contains("WSL") {
            return None;
        }
        panic!("external sqlite3 command failed: {stderr}");
    }
    Some(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn try_assert_sqlite3_integrity_ok(db_path: &Path) {
    if let Some(stdout) = try_run_sqlite3_sql(db_path, "PRAGMA integrity_check;") {
        assert_eq!(
            stdout, "ok",
            "external sqlite3 integrity_check mismatch: {stdout}"
        );
    }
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

fn read_page1_u32_be(db_path: &Path, offset: usize) -> u32 {
    let mut file = std::fs::File::open(db_path).expect("open db file for header read");
    let mut hdr = [0u8; 100];
    file.read_exact(&mut hdr)
        .expect("read 100-byte sqlite header");
    u32::from_be_bytes([
        hdr[offset],
        hdr[offset + 1],
        hdr[offset + 2],
        hdr[offset + 3],
    ])
}

fn db_file_len(db_path: &Path) -> u64 {
    std::fs::metadata(db_path).expect("db file metadata").len()
}

fn checkpoint_if_wal<S, J>(db: &mut Database<S, J>, mode: &str)
where
    S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
    J: sqlite_core::__internal::JournalStore,
{
    if mode == "WAL" {
        db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .expect("wal_checkpoint(TRUNCATE)");
    }
}

fn make_overflow_payload(id: i64, total_len: usize) -> String {
    let prefix = format!("n83_{id:05}_");
    let pad = total_len.saturating_sub(prefix.len());
    format!("{prefix}{}", "z".repeat(pad))
}

#[test]
#[allow(clippy::too_many_lines)]
fn without_rowid_bidirectional_format3_interop_delete_and_wal() {
    for mode in ["DELETE", "WAL"] {
        // Direction 1: sqlite-rs creates -> external sqlite3 reads & mutates -> sqlite-rs verifies.
        let dir1 = TestDir::new("wr_interop_rs_to_c", mode);
        let db1_path = dir1.db_path();
        {
            let mut db = open_with_mode(&db1_path, mode, None);
            db.execute(
                "CREATE TABLE wr_interop (
                    k1 TEXT,
                    k2 INTEGER,
                    n INTEGER NOT NULL,
                    gen_sum INTEGER GENERATED ALWAYS AS (k2 + n) STORED,
                    payload TEXT,
                    PRIMARY KEY (k1, k2 DESC)
                ) STRICT, WITHOUT ROWID;
                CREATE INDEX idx_wr_n ON wr_interop (n, k1);",
            )
            .expect("create wr_interop");

            db.transaction(|tx| -> Result<(), EngineError> {
                let mut stmt = tx.prepare(
                    "INSERT INTO wr_interop (k1, k2, n, payload) VALUES (?1, ?2, ?3, ?4);",
                )?;
                for i in 1..=20_i64 {
                    let k1 = if i % 2 == 0 { "even" } else { "odd" };
                    let payload = make_overflow_payload(i, 2_500);
                    stmt.bind(1, k1)?;
                    stmt.bind(2, i)?;
                    stmt.bind(3, i * 10)?;
                    stmt.bind(4, payload.as_str())?;
                    tx.execute_prepared(&mut stmt)?;
                }
                Ok(())
            })
            .expect("insert wr_interop");

            assert_integrity_ok(&mut db);
            checkpoint_if_wal(&mut db, mode);
        }

        let mutated_by_sqlite3 = try_run_sqlite3_sql(
            &db1_path,
            "PRAGMA integrity_check;
             SELECT COUNT(*), SUM(gen_sum), SUM(length(payload)) FROM wr_interop;
             INSERT INTO wr_interop (k1, k2, n, payload) VALUES ('c_ext', 99, 1, 'from_sqlite3');
             UPDATE wr_interop SET n = n + 5 WHERE k1 = 'even' AND k2 = 2;
             DELETE FROM wr_interop WHERE k1 = 'odd' AND k2 = 1;
             PRAGMA integrity_check;",
        );
        if let Some(out) = mutated_by_sqlite3 {
            let lines: Vec<&str> = out.lines().collect();
            assert_eq!(lines.first().copied(), Some("ok"));
            assert_eq!(lines.get(1).copied(), Some("20|2310|50000"));
            assert_eq!(lines.last().copied(), Some("ok"));

            let mut db = open_with_mode(&db1_path, mode, None);
            assert_integrity_ok(&mut db);
            assert_eq!(query_i64(&mut db, "SELECT COUNT(*) FROM wr_interop;"), 20);
            let qr = query_result(
                &mut db,
                "SELECT k1, k2, n, gen_sum, payload FROM wr_interop WHERE k1 = 'c_ext';",
            );
            assert_eq!(
                qr.rows[0],
                vec![
                    Value::Text("c_ext".to_owned()),
                    Value::Integer(99),
                    Value::Integer(1),
                    Value::Integer(100),
                    Value::Text("from_sqlite3".to_owned()),
                ]
            );
        }

        // Direction 2: external sqlite3 creates -> sqlite-rs reads & mutates -> external sqlite3 verifies.
        let dir2 = TestDir::new("wr_interop_c_to_rs", mode);
        let db2_path = dir2.db_path();
        let big_payload = make_overflow_payload(42, 2_400);
        let created_by_sqlite3 = try_run_sqlite3_sql(
            &db2_path,
            &format!(
                "PRAGMA journal_mode = {mode};
                 CREATE TABLE wr_c (
                     a TEXT,
                     b INTEGER,
                     v INTEGER NOT NULL,
                     g INTEGER GENERATED ALWAYS AS (b * 2 + v) VIRTUAL,
                     blob_col BLOB,
                     PRIMARY KEY (a, b DESC)
                 ) WITHOUT ROWID, STRICT;
                 CREATE INDEX idx_wr_c_v ON wr_c (v);
                 INSERT INTO wr_c (a, b, v, blob_col) VALUES
                     ('alpha', 10, 5, CAST('{big_payload}' AS BLOB)),
                     ('alpha', 20, 15, X'CAFEBABE'),
                     ('beta', 5, 25, X'010203');
                 PRAGMA integrity_check;"
            ),
        );
        if let Some(out) = created_by_sqlite3 {
            assert!(
                out.ends_with("ok"),
                "sqlite3 setup failed in {mode} mode: {out}"
            );
            let mut db = open_with_mode(&db2_path, mode, None);
            assert_integrity_ok(&mut db);
            assert_eq!(query_i64(&mut db, "SELECT COUNT(*) FROM wr_c;"), 3);
            assert_eq!(
                query_i64(&mut db, "SELECT SUM(g) FROM wr_c WHERE a = 'alpha';"),
                80
            );
            db.execute(
                "INSERT INTO wr_c (a, b, v, blob_col) VALUES ('gamma', 1, 7, X'ABCD');
                 UPDATE wr_c SET v = 50 WHERE a = 'beta' AND b = 5;
                 DELETE FROM wr_c WHERE a = 'alpha' AND b = 20;",
            )
            .expect("sqlite-rs DML on sqlite3-created WITHOUT ROWID db");
            assert_integrity_ok(&mut db);
            checkpoint_if_wal(&mut db, mode);
            drop(db);

            try_assert_sqlite3_integrity_ok(&db2_path);
        }
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn auto_vacuum_full_shrinks_file_and_updates_header_delete_and_wal() {
    const ROW_COUNT: i64 = 350;
    const PAYLOAD_LEN: usize = 3_072;

    for mode in ["DELETE", "WAL"] {
        let dir = TestDir::new("autovac_full", mode);
        let db_path = dir.db_path();
        let mut db = open_with_mode(&db_path, mode, None);
        db.execute("PRAGMA auto_vacuum = FULL;")
            .expect("set auto_vacuum = FULL");

        assert_eq!(query_i64(&mut db, "PRAGMA auto_vacuum;"), 1);

        db.execute(
            "CREATE TABLE av_main (id INTEGER PRIMARY KEY, grp INTEGER, payload TEXT);
             CREATE INDEX idx_av_grp ON av_main (grp);
             CREATE TABLE av_wr (k TEXT PRIMARY KEY, grp INTEGER, payload TEXT) WITHOUT ROWID;
             CREATE INDEX idx_av_wr_grp ON av_wr (grp);",
        )
        .expect("create tables");

        db.transaction(|tx| -> Result<(), EngineError> {
            let mut s1 = tx.prepare("INSERT INTO av_main VALUES (?1, ?2, ?3);")?;
            let mut s2 = tx.prepare("INSERT INTO av_wr VALUES (?1, ?2, ?3);")?;
            for i in 1..=ROW_COUNT {
                let grp = i % 37;
                let payload = make_overflow_payload(i, PAYLOAD_LEN);
                s1.bind(1, i)?;
                s1.bind(2, grp)?;
                s1.bind(3, payload.as_str())?;
                tx.execute_prepared(&mut s1)?;

                let k = format!("k_{i:05}");
                s2.bind(1, k.as_str())?;
                s2.bind(2, grp)?;
                s2.bind(3, payload.as_str())?;
                tx.execute_prepared(&mut s2)?;
            }
            Ok(())
        })
        .expect("populate >200 pages");

        checkpoint_if_wal(&mut db, mode);
        let size_before_delete = db_file_len(&db_path);
        assert!(
            size_before_delete > 200 * 4096,
            "expected >200 pages before delete in {mode}, got {size_before_delete} bytes"
        );

        // Delete 80% of rows.
        let cutoff = (ROW_COUNT * 4) / 5;
        db.execute(&format!(
            "DELETE FROM av_main WHERE id <= {cutoff};
             DELETE FROM av_wr WHERE k <= 'k_{cutoff:05}';"
        ))
        .expect("delete 80% of rows");

        checkpoint_if_wal(&mut db, mode);
        let size_after_delete = db_file_len(&db_path);

        assert!(
            size_after_delete < size_before_delete / 2,
            "expected file to shrink significantly under auto_vacuum=FULL in {mode}: before={size_before_delete}, after={size_after_delete}"
        );
        assert_eq!(query_i64(&mut db, "PRAGMA auto_vacuum;"), 1);
        assert_eq!(query_i64(&mut db, "PRAGMA freelist_count;"), 0);
        assert_integrity_ok(&mut db);

        // Page 1 header offset 52 = largest root btree page (> 0), offset 64 = incremental flag (0 for FULL).
        let largest_root = read_page1_u32_be(&db_path, 52);
        let incr_flag = read_page1_u32_be(&db_path, 64);
        assert!(largest_root > 0, "expected offset 52 > 0 in FULL mode");
        assert_eq!(incr_flag, 0, "expected offset 64 == 0 in FULL mode");

        drop(db);
        try_assert_sqlite3_integrity_ok(&db_path);
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn auto_vacuum_incremental_partial_and_full_shrink_delete_and_wal() {
    const ROW_COUNT: i64 = 350;
    const PAYLOAD_LEN: usize = 3_072;

    for mode in ["DELETE", "WAL"] {
        let dir = TestDir::new("autovac_incr", mode);
        let db_path = dir.db_path();
        let mut db = open_with_mode(&db_path, mode, None);
        db.execute("PRAGMA auto_vacuum = INCREMENTAL;")
            .expect("set auto_vacuum = INCREMENTAL");

        assert_eq!(query_i64(&mut db, "PRAGMA auto_vacuum;"), 2);

        db.execute(
            "CREATE TABLE avi (id INTEGER PRIMARY KEY, tag TEXT, payload TEXT);
             CREATE INDEX idx_avi_tag ON avi (tag);",
        )
        .expect("create avi");

        db.transaction(|tx| -> Result<(), EngineError> {
            let mut stmt = tx.prepare("INSERT INTO avi VALUES (?1, ?2, ?3);")?;
            for i in 1..=ROW_COUNT {
                let tag = format!("tag_{}", i % 29);
                let payload = make_overflow_payload(i, PAYLOAD_LEN);
                stmt.bind(1, i)?;
                stmt.bind(2, tag.as_str())?;
                stmt.bind(3, payload.as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("populate >200 pages");

        checkpoint_if_wal(&mut db, mode);
        let size_full = db_file_len(&db_path);
        assert!(size_full > 200 * 4096);

        let cutoff = (ROW_COUNT * 4) / 5;
        db.execute(&format!("DELETE FROM avi WHERE id <= {cutoff};"))
            .expect("delete 80%");

        let freelist_before = query_i64(&mut db, "PRAGMA freelist_count;");
        assert!(
            freelist_before > 20,
            "expected >20 freelist pages after 80% delete, got {freelist_before}"
        );

        // Partial incremental vacuum of 10 pages.
        db.execute("PRAGMA incremental_vacuum(10);")
            .expect("incremental_vacuum(10)");
        checkpoint_if_wal(&mut db, mode);
        let freelist_mid = query_i64(&mut db, "PRAGMA freelist_count;");
        let size_mid = db_file_len(&db_path);
        assert!(
            freelist_mid < freelist_before && freelist_mid > 0,
            "expected partial freelist drop: before={freelist_before}, mid={freelist_mid}"
        );
        assert!(size_mid < size_full, "expected partial file shrink");

        // Full incremental vacuum of remaining freelist pages.
        db.execute("PRAGMA incremental_vacuum;")
            .expect("incremental_vacuum");
        checkpoint_if_wal(&mut db, mode);
        let freelist_after = query_i64(&mut db, "PRAGMA freelist_count;");
        let size_after = db_file_len(&db_path);
        assert_eq!(freelist_after, 0);
        assert!(size_after < size_mid, "expected full file shrink");
        assert_eq!(query_i64(&mut db, "PRAGMA auto_vacuum;"), 2);
        assert_integrity_ok(&mut db);

        let largest_root = read_page1_u32_be(&db_path, 52);
        let incr_flag = read_page1_u32_be(&db_path, 64);
        assert!(
            largest_root > 0,
            "expected offset 52 > 0 in INCREMENTAL mode"
        );
        assert_eq!(incr_flag, 1, "expected offset 64 == 1 in INCREMENTAL mode");

        drop(db);
        try_assert_sqlite3_integrity_ok(&db_path);
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn vacuum_auto_vacuum_mode_transitions_with_mixed_schema_delete_and_wal() {
    for mode in ["DELETE", "WAL"] {
        let dir = TestDir::new("autovac_transitions", mode);
        let db_path = dir.db_path();
        let mut db = open_with_mode(&db_path, mode, None);

        db.execute(
            "CREATE TABLE t_rowid (id INTEGER PRIMARY KEY, name TEXT);
             CREATE TABLE t_wr (k TEXT PRIMARY KEY, val INTEGER) WITHOUT ROWID;
             CREATE TABLE t_audit (msg TEXT);
             CREATE VIEW v_combined AS
                 SELECT r.id, r.name, w.val
                 FROM t_rowid r
                 JOIN t_wr w ON w.k = r.name;
             CREATE TRIGGER tr_wr_ins AFTER INSERT ON t_wr BEGIN
                 INSERT INTO t_audit VALUES ('ins:' || NEW.k);
             END;
             INSERT INTO t_rowid VALUES (1, 'a'), (2, 'b');
             INSERT INTO t_wr VALUES ('a', 10), ('b', 20);",
        )
        .expect("setup mixed schema");

        assert_eq!(query_i64(&mut db, "PRAGMA auto_vacuum;"), 0);
        checkpoint_if_wal(&mut db, mode);
        assert_eq!(read_page1_u32_be(&db_path, 52), 0);
        assert_eq!(read_page1_u32_be(&db_path, 64), 0);

        // NONE -> FULL
        db.execute("PRAGMA auto_vacuum = FULL; VACUUM;")
            .expect("NONE -> FULL");
        assert_eq!(query_i64(&mut db, "PRAGMA auto_vacuum;"), 1);
        checkpoint_if_wal(&mut db, mode);
        assert!(read_page1_u32_be(&db_path, 52) > 0);
        assert_eq!(read_page1_u32_be(&db_path, 64), 0);
        assert_integrity_ok(&mut db);

        // FULL -> INCREMENTAL
        db.execute("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;")
            .expect("FULL -> INCREMENTAL");
        assert_eq!(query_i64(&mut db, "PRAGMA auto_vacuum;"), 2);
        checkpoint_if_wal(&mut db, mode);
        assert!(read_page1_u32_be(&db_path, 52) > 0);
        assert_eq!(read_page1_u32_be(&db_path, 64), 1);
        assert_integrity_ok(&mut db);

        // INCREMENTAL -> NONE
        db.execute("PRAGMA auto_vacuum = NONE; VACUUM;")
            .expect("INCREMENTAL -> NONE");
        assert_eq!(query_i64(&mut db, "PRAGMA auto_vacuum;"), 0);
        checkpoint_if_wal(&mut db, mode);
        assert_eq!(read_page1_u32_be(&db_path, 52), 0);
        assert_eq!(read_page1_u32_be(&db_path, 64), 0);
        assert_integrity_ok(&mut db);

        // Verify views and triggers still function after all transitions.
        db.execute("INSERT INTO t_rowid VALUES (3, 'c'); INSERT INTO t_wr VALUES ('c', 30);")
            .expect("post-transition inserts");
        assert_eq!(query_i64(&mut db, "SELECT SUM(val) FROM v_combined;"), 60);
        assert_eq!(query_i64(&mut db, "SELECT COUNT(*) FROM t_audit;"), 3);

        drop(db);
        try_assert_sqlite3_integrity_ok(&db_path);
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn rollback_savepoint_and_tight_spill_under_autovacuum_full_and_incremental() {
    for mode in ["DELETE", "WAL"] {
        for (av_name, av_code) in [("FULL", 1_i64), ("INCREMENTAL", 2_i64)] {
            let dir = TestDir::new(&format!("spill_{av_name}"), mode);
            let db_path = dir.db_path();
            let mut db = open_with_mode(&db_path, mode, Some(32));
            db.execute(&format!("PRAGMA auto_vacuum = {av_name};"))
                .expect("set auto_vacuum");
            assert_eq!(query_i64(&mut db, "PRAGMA auto_vacuum;"), av_code);

            db.execute(
                "CREATE TABLE sp_wr (k TEXT PRIMARY KEY, v INTEGER, payload TEXT) WITHOUT ROWID;
                 CREATE INDEX idx_sp_wr_v ON sp_wr (v);",
            )
            .expect("create sp_wr");

            // Seed 120 rows with >2KB payloads so spill is triggered.
            db.transaction(|tx| -> Result<(), EngineError> {
                let mut stmt = tx.prepare("INSERT INTO sp_wr VALUES (?1, ?2, ?3);")?;
                for i in 1..=120_i64 {
                    let k = format!("seed_{i:04}");
                    let payload = make_overflow_payload(i, 2_200);
                    stmt.bind(1, k.as_str())?;
                    stmt.bind(2, i)?;
                    stmt.bind(3, payload.as_str())?;
                    tx.execute_prepared(&mut stmt)?;
                }
                Ok(())
            })
            .expect("commit seed rows");
            assert!(
                db.last_dirty_page_spill_stats().dirty_pages_spilled > 0,
                "expected spill on seed commit ({mode}/{av_name})"
            );

            // Full transaction ROLLBACK across spill.
            let mut rollback_sql = String::from("BEGIN;\n");
            for i in 1..=80_i64 {
                let _ = writeln!(rollback_sql, "DELETE FROM sp_wr WHERE k = 'seed_{i:04}';");
            }
            for i in 200..=280_i64 {
                let payload = make_overflow_payload(i, 2_200);
                let _ = writeln!(
                    rollback_sql,
                    "INSERT INTO sp_wr VALUES ('tmp_{i:04}', {i}, '{payload}');"
                );
            }
            rollback_sql.push_str("ROLLBACK;");
            db.execute(&rollback_sql).expect("rollback");
            assert_eq!(query_i64(&mut db, "SELECT COUNT(*) FROM sp_wr;"), 120);
            assert_integrity_ok(&mut db);

            // SAVEPOINT / ROLLBACK TO across spill.
            let mut sp_sql = String::from(
                "BEGIN;\n\
                 DELETE FROM sp_wr WHERE v <= 40;\n\
                 SAVEPOINT sp1;\n",
            );
            for i in 500..=580_i64 {
                let payload = make_overflow_payload(i, 2_200);
                let _ = writeln!(
                    sp_sql,
                    "INSERT INTO sp_wr VALUES ('sp_{i:04}', {i}, '{payload}');"
                );
            }
            sp_sql.push_str(
                "DELETE FROM sp_wr WHERE v <= 80;\n\
                 ROLLBACK TO sp1;\n\
                 RELEASE sp1;\n\
                 COMMIT;",
            );
            db.execute(&sp_sql).expect("savepoint rollback and commit");

            assert_eq!(query_i64(&mut db, "SELECT COUNT(*) FROM sp_wr;"), 80);
            if av_name == "INCREMENTAL" {
                db.execute("PRAGMA incremental_vacuum;")
                    .expect("incremental_vacuum");
            }
            assert_eq!(query_i64(&mut db, "PRAGMA freelist_count;"), 0);
            assert_integrity_ok(&mut db);

            checkpoint_if_wal(&mut db, mode);
            drop(db);
            try_assert_sqlite3_integrity_ok(&db_path);
        }
    }
}
