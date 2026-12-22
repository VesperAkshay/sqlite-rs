//! Integration, differential SQLite 3.55.0, and corruption-injection tests for `PRAGMA`.

mod common;

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore, JournalStore, PageId};
use sqlite_core::{Database, EngineError, ExecutionResult, PageSize, QueryResult, Value};
use sqlite_storage::PageStore;

fn temp_db_path(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_pragma_{label}_{}_{}.db",
        std::process::id(),
        nanos
    ))
}

fn cleanup(db_path: &Path) {
    let _ = std::fs::remove_file(db_path);
    let journal = sqlite_journal::journal_path_for(db_path);
    let _ = std::fs::remove_file(journal);
}

fn run_sqlite_list(db_path: &Path, sql: &str) -> String {
    let sqlite = common::resolve_sqlite3_bin();
    assert!(
        sqlite.exists(),
        "expected SQLite CLI at {}",
        sqlite.display()
    );
    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    let mut cmd = Command::new(&sqlite);
    cmd.args(["-header", "-list", "-nullvalue", "<NULL>"])
        .arg(db_path)
        .arg(sql);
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

fn format_query_as_sqlite_list(result: &QueryResult) -> String {
    if result.columns.is_empty() && result.rows.is_empty() {
        return String::new();
    }
    let mut lines = Vec::with_capacity(result.rows.len() + 1);
    if !result.columns.is_empty() {
        lines.push(result.columns.join("|"));
    }
    for row in &result.rows {
        let formatted: Vec<String> = row
            .iter()
            .map(|val| match val {
                Value::Null => "<NULL>".to_owned(),
                Value::Integer(i) => i.to_string(),
                Value::Real(f) => f.to_string(),
                Value::Text(s) => s.clone(),
                Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
            })
            .collect();
        lines.push(formatted.join("|"));
    }
    lines.join("\n")
}

fn assert_matches_sqlite(
    db: &mut Database<DatabaseFile, FileJournalStore>,
    db_path: &Path,
    sql: &str,
) {
    let rs = db
        .query(sql)
        .unwrap_or_else(|err| panic!("sqlite-rs failed on `{sql}`: {err}"));
    let rs_text = format_query_as_sqlite_list(&rs);
    let sqlite_text = run_sqlite_list(db_path, sql);
    if rs.rows.is_empty() && !rs.columns.is_empty() {
        // SQLite 3.51+ `-header -list` emits column headers even for 0-row PRAGMA results,
        // whereas older system `sqlite3` binaries (e.g. 3.43/3.45 on Linux/macOS CI) emit "".
        assert!(
            sqlite_text == rs_text || sqlite_text.is_empty(),
            "differential mismatch for empty `{sql}` on {}: sqlite-rs=`{rs_text}` sqlite3=`{sqlite_text}`",
            db_path.display()
        );
    } else {
        assert_eq!(
            rs_text,
            sqlite_text,
            "differential mismatch for `{sql}` on {}",
            db_path.display()
        );
    }
}

#[test]
fn differential_table_info_defaults_composite_pk_and_alter() {
    let db_path = temp_db_path("table_info");
    cleanup(&db_path);

    let ddl = "CREATE TABLE items (
        id INTEGER PRIMARY KEY,
        code TEXT NOT NULL DEFAULT 'a''b',
        qty INTEGER DEFAULT -5,
        ratio REAL DEFAULT -7.5,
        raw BLOB DEFAULT x'cafe',
        opt TEXT DEFAULT NULL,
        expr INT DEFAULT (5)
    );
    CREATE TABLE comp (
        k1 TEXT NOT NULL,
        v INT,
        k2 INTEGER NOT NULL,
        PRIMARY KEY (k2, k1)
    );
    ALTER TABLE items RENAME COLUMN qty TO stock;
    ALTER TABLE items ADD COLUMN tag TEXT DEFAULT 'new';";

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute(ddl).unwrap();

        assert_matches_sqlite(&mut db, &db_path, "PRAGMA table_info(items);");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA table_info('comp');");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA table_info(missing_tbl);");

        let missing = db.query("PRAGMA table_info(missing_tbl);").unwrap();
        assert_eq!(
            missing.columns,
            vec!["cid", "name", "type", "notnull", "dflt_value", "pk"]
        );
        assert_eq!(missing.rows.len(), 0);
    }

    cleanup(&db_path);
}

#[test]
fn differential_index_list_and_index_info_including_autoindex() {
    let db_path = temp_db_path("indexes");
    cleanup(&db_path);

    let sqlite_setup = "
        CREATE TABLE accounts (
            code TEXT PRIMARY KEY,
            email TEXT,
            tier INT
        );
        CREATE UNIQUE INDEX idx_email ON accounts(email COLLATE NOCASE);
        CREATE INDEX idx_tier_code ON accounts(tier DESC, code ASC);
    ";
    let _ = run_sqlite_list(&db_path, sqlite_setup);

    {
        let mut db = Database::open(&db_path).unwrap();
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA index_list(accounts);");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA index_info(idx_email);");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA index_info(idx_tier_code);");
        assert_matches_sqlite(
            &mut db,
            &db_path,
            "PRAGMA index_info('sqlite_autoindex_accounts_1');",
        );
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA index_list(no_such_tbl);");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA index_info(no_such_idx);");
    }

    cleanup(&db_path);
}

#[test]
fn zero_page_db_and_header_getters_and_readonly_schema_version() {
    let db_path = temp_db_path("zero_page");
    cleanup(&db_path);
    std::fs::File::create(&db_path).unwrap().sync_all().unwrap();

    {
        let mut db = Database::open(&db_path).unwrap();
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA page_size;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA page_count;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA freelist_count;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA schema_version;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA user_version;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA application_id;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA integrity_check;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA quick_check;");

        // Mutating user_version on 0-page DB initializes Page 1 cleanly.
        db.execute("PRAGMA user_version = 42;").unwrap();
        assert_eq!(
            db.query("PRAGMA page_count;").unwrap().rows[0][0],
            Value::Integer(1)
        );
        assert_eq!(
            db.query("PRAGMA user_version;").unwrap().rows[0][0],
            Value::Integer(42)
        );
    }

    assert_eq!(
        run_sqlite_list(&db_path, "PRAGMA integrity_check;"),
        "integrity_check\nok"
    );
    assert_eq!(
        run_sqlite_list(&db_path, "PRAGMA user_version;"),
        "user_version\n42"
    );

    // Populated DB with freelist pages matches SQLite getters identically.
    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT);
             CREATE TABLE kill_me (id INTEGER PRIMARY KEY, pad TEXT);",
        )
        .unwrap();
        let big = "x".repeat(500);
        for i in 1..=60 {
            db.execute(&format!("INSERT INTO kill_me VALUES ({i}, '{big}');"))
                .unwrap();
        }
        db.execute("DROP TABLE kill_me;").unwrap();
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA page_size;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA page_count;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA freelist_count;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA schema_version;");

        let err = db.execute("PRAGMA schema_version = 999;").unwrap_err();
        assert!(matches!(err, EngineError::Execution(_)), "err: {err}");
    }

    cleanup(&db_path);
}

#[test]
fn user_version_application_id_bounds_rollback_coherence_and_recovery() {
    let db_path = temp_db_path("versions");
    cleanup(&db_path);

    {
        let mut db1 = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db1.execute("CREATE TABLE t (id INTEGER PRIMARY KEY);")
            .unwrap();

        for (uv, app) in [
            (0, 0),
            (12345, -1),
            (i64::from(i32::MAX), i64::from(i32::MIN)),
        ] {
            db1.execute(&format!(
                "PRAGMA user_version = {uv}; PRAGMA application_id = {app};"
            ))
            .unwrap();
            assert_eq!(
                db1.query("PRAGMA user_version;").unwrap().rows[0][0],
                Value::Integer(uv)
            );
            assert_eq!(
                db1.query("PRAGMA application_id;").unwrap().rows[0][0],
                Value::Integer(app)
            );
        }

        // Strict i32 validation.
        assert!(db1.execute("PRAGMA user_version = 2147483648;").is_err());
        assert!(db1.execute("PRAGMA application_id = -2147483649;").is_err());
        assert!(db1.execute("PRAGMA user_version = 'not_an_int';").is_err());
        assert!(db1.execute("PRAGMA application_id = foo;").is_err());

        // Rollback restores prior values while changes remain visible mid-tx.
        let res = db1
            .execute(
                "PRAGMA user_version = 500;
                 BEGIN;
                 PRAGMA user_version = 999;
                 PRAGMA user_version;
                 ROLLBACK;
                 PRAGMA user_version;",
            )
            .unwrap();
        assert_eq!(
            res[3],
            ExecutionResult::Query(QueryResult {
                columns: vec!["user_version".to_owned()],
                rows: vec![vec![Value::Integer(999)]],
            })
        );
        assert_eq!(
            res[5],
            ExecutionResult::Query(QueryResult {
                columns: vec!["user_version".to_owned()],
                rows: vec![vec![Value::Integer(500)]],
            })
        );
    }

    cleanup(&db_path);
}

#[test]
fn user_version_warm_coherence_interop_and_recovery() {
    let db_path = temp_db_path("versions_coherence");
    cleanup(&db_path);
    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY); PRAGMA user_version = 500;")
            .unwrap();
    }

    // M2.4 warm cache coherence across two concurrent Database handles.
    {
        let mut db1 = Database::open(&db_path).unwrap();
        let mut db2 = Database::open(&db_path).unwrap();
        assert_eq!(
            db2.query("PRAGMA user_version;").unwrap().rows[0][0],
            Value::Integer(500)
        );
        db1.execute("PRAGMA user_version = 777; PRAGMA application_id = -888;")
            .unwrap();
        assert_eq!(
            db2.query("PRAGMA user_version;").unwrap().rows[0][0],
            Value::Integer(777)
        );
        assert_eq!(
            db2.query("PRAGMA application_id;").unwrap().rows[0][0],
            Value::Integer(-888)
        );
    }

    // Interop: SQLite writes user_version/application_id, sqlite-rs reads them.
    let _ = run_sqlite_list(
        &db_path,
        "PRAGMA user_version = 2026; PRAGMA application_id = 9001;",
    );
    {
        let mut db = Database::open(&db_path).unwrap();
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA user_version;");
        assert_matches_sqlite(&mut db, &db_path, "PRAGMA application_id;");
        assert_eq!(
            run_sqlite_list(&db_path, "PRAGMA integrity_check;"),
            "integrity_check\nok"
        );
    }

    // Crash recovery test: hot journal restores Page 1 user_version.
    {
        let page1_before = {
            let store = DatabaseFile::open(&db_path).unwrap();
            let mut buf = vec![0u8; 4096];
            store.read_page(PageId::new(1).unwrap(), &mut buf).unwrap();
            buf
        };
        let mut journal = FileJournalStore::for_database(&db_path);
        let hdr = sqlite_journal::JournalHeader {
            record_count: 1,
            nonce: 0x1234_5678,
            initial_db_pages: 2,
            sector_size: 4096,
            page_size: 4096,
        };
        journal
            .create_with_header(&sqlite_journal::encode_journal_header(&hdr).unwrap())
            .unwrap();
        let rec = sqlite_journal::encode_journal_record(
            PageId::new(1).unwrap(),
            &page1_before,
            0x1234_5678,
        );
        journal.append(&rec).unwrap();
        journal.sync().unwrap();

        // Corrupt user_version directly on disk to simulate uncommitted dirty flush before crash.
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db_path)
            .unwrap();
        f.seek(SeekFrom::Start(60)).unwrap();
        f.write_all(&(-99999_i32).to_be_bytes()).unwrap();
        f.sync_all().unwrap();

        let mut recovered_db = Database::open(&db_path).unwrap();
        assert_eq!(
            recovered_db.query("PRAGMA user_version;").unwrap().rows[0][0],
            Value::Integer(2026)
        );
    }

    cleanup(&db_path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn journal_mode_synchronous_unknown_readonly_and_prepared() {
    let db_path = temp_db_path("modes_readonly");
    cleanup(&db_path);

    // :memory: behavior
    {
        let mut mem = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
        assert_eq!(
            mem.query("PRAGMA journal_mode;").unwrap().rows[0][0],
            Value::Text("memory".to_owned())
        );
        assert_eq!(
            mem.query("PRAGMA journal_mode = MEMORY;").unwrap().rows[0][0],
            Value::Text("memory".to_owned())
        );
        assert!(mem.execute("PRAGMA journal_mode = DELETE;").is_err());
        assert!(mem.execute("PRAGMA journal_mode = WAL;").is_err());
    }

    // Disk behavior + synchronous + unknown + schema qualifier + PreparedStatement
    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE p (id INTEGER PRIMARY KEY);")
            .unwrap();

        assert_eq!(
            db.query("PRAGMA main.journal_mode;").unwrap().rows[0][0],
            Value::Text("delete".to_owned())
        );
        assert_eq!(
            db.query("PRAGMA journal_mode = delete;").unwrap().rows[0][0],
            Value::Text("delete".to_owned())
        );
        assert_eq!(
            db.query("PRAGMA journal_mode = wal;").unwrap().rows[0][0],
            Value::Text("wal".to_owned())
        );
        assert_eq!(
            db.query("PRAGMA journal_mode = DELETE;").unwrap().rows[0][0],
            Value::Text("delete".to_owned())
        );
        assert!(db.execute("PRAGMA journal_mode = memory;").is_err());

        assert_eq!(
            db.query("PRAGMA synchronous;").unwrap().rows[0][0],
            Value::Integer(2)
        );
        assert_eq!(
            db.execute("PRAGMA synchronous = OFF;").unwrap(),
            vec![ExecutionResult::Ok]
        );
        assert_eq!(
            db.query("PRAGMA synchronous;").unwrap().rows[0][0],
            Value::Integer(0)
        );
        assert_eq!(
            db.execute("PRAGMA synchronous = 1;").unwrap(),
            vec![ExecutionResult::Ok]
        );
        assert_eq!(
            db.query("PRAGMA synchronous;").unwrap().rows[0][0],
            Value::Integer(1)
        );
        assert_eq!(
            db.execute("PRAGMA synchronous = FULL;").unwrap(),
            vec![ExecutionResult::Ok]
        );
        assert_eq!(
            db.execute("PRAGMA synchronous = 2;").unwrap(),
            vec![ExecutionResult::Ok]
        );
        assert_eq!(
            db.execute("PRAGMA synchronous = EXTRA;").unwrap(),
            vec![ExecutionResult::Ok]
        );
        assert_eq!(
            db.query("PRAGMA synchronous;").unwrap().rows[0][0],
            Value::Integer(3)
        );
        assert_eq!(
            db.execute("PRAGMA synchronous = 3;").unwrap(),
            vec![ExecutionResult::Ok]
        );
        assert_eq!(
            db.query("PRAGMA synchronous;").unwrap().rows[0][0],
            Value::Integer(3)
        );
        assert!(db.execute("PRAGMA synchronous = 4;").is_err());
        assert!(db.execute("PRAGMA synchronous = -1;").is_err());
        assert!(db.execute("PRAGMA synchronous = BOGUS;").is_err());

        // Unknown PRAGMA returns empty QueryResult; invalid schema returns error.
        let unknown = db.query("PRAGMA nonexistent_pragma;").unwrap();
        assert_eq!(unknown.columns.len(), 0);
        assert_eq!(unknown.rows.len(), 0);
        assert!(db.execute("PRAGMA other_db.user_version;").is_err());

        // Prepared PRAGMA reflects subsequent ALTER TABLE and user_version changes.
        let mut prep_ti = db.prepare("PRAGMA table_info(p);").unwrap();
        let before = db.query_prepared(&mut prep_ti).unwrap();
        assert_eq!(before.rows.len(), 1);
        db.execute("ALTER TABLE p ADD COLUMN label TEXT DEFAULT 'ok';")
            .unwrap();
        let after = db.query_prepared(&mut prep_ti).unwrap();
        assert_eq!(after.rows.len(), 2);
        assert_eq!(after.rows[1][1], Value::Text("label".to_owned()));

        let mut prep_uv = db.prepare("PRAGMA user_version;").unwrap();
        assert_eq!(
            db.query_prepared(&mut prep_uv).unwrap().rows[0][0],
            Value::Integer(0)
        );
        db.execute("PRAGMA user_version = 123;").unwrap();
        assert_eq!(
            db.query_prepared(&mut prep_uv).unwrap().rows[0][0],
            Value::Integer(123)
        );
    }

    // --readonly enforcement
    {
        let mut ro = Database::open_read_only(&db_path).unwrap();
        assert_eq!(
            ro.query("PRAGMA user_version;").unwrap().rows[0][0],
            Value::Integer(123)
        );
        assert_eq!(
            ro.query("PRAGMA integrity_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
        assert_eq!(ro.query("PRAGMA table_info(p);").unwrap().rows.len(), 2);
        assert!(ro.execute("PRAGMA user_version = 456;").is_err());
        assert!(ro.execute("PRAGMA application_id = 456;").is_err());
    }

    cleanup(&db_path);
}

fn overwrite_bytes(path: &Path, offset: u64, data: &[u8]) {
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    f.seek(SeekFrom::Start(offset)).unwrap();
    f.write_all(data).unwrap();
    f.sync_all().unwrap();
}

fn read_page(path: &Path, page_no: u32, page_size: usize) -> Vec<u8> {
    let mut f = OpenOptions::new().read(true).open(path).unwrap();
    f.seek(SeekFrom::Start(u64::from(page_no - 1) * page_size as u64))
        .unwrap();
    let mut buf = vec![0u8; page_size];
    f.read_exact(&mut buf).unwrap();
    buf
}

fn write_page(path: &Path, page_no: u32, page_size: usize, buf: &[u8]) {
    overwrite_bytes(path, u64::from(page_no - 1) * page_size as u64, buf);
}

fn clone_db(src: &Path, label: &str) -> PathBuf {
    let dst = temp_db_path(label);
    cleanup(&dst);
    std::fs::copy(src, &dst).unwrap();
    dst
}

fn find_schema_rootpage(db_path: &Path, name: &str) -> u32 {
    let mut db = Database::open(db_path).unwrap();
    let q = db
        .query(&format!(
            "SELECT rootpage FROM sqlite_schema WHERE name = '{name}';"
        ))
        .unwrap();
    let Value::Integer(r) = q.rows[0][0] else {
        panic!("missing rootpage for {name}");
    };
    u32::try_from(r).unwrap()
}

fn find_docs_first_leaf(db_path: &Path) -> u32 {
    let mut cur = find_schema_rootpage(db_path, "docs");
    let mut bytes = read_page(db_path, cur, 4096);
    while bytes[0] == 0x05 {
        let first_ptr = u16::from_be_bytes([bytes[12], bytes[13]]) as usize;
        cur = u32::from_be_bytes([
            bytes[first_ptr],
            bytes[first_ptr + 1],
            bytes[first_ptr + 2],
            bytes[first_ptr + 3],
        ]);
        bytes = read_page(db_path, cur, 4096);
    }
    cur
}

fn build_corrupt_base(base_path: &Path) {
    let mut db = Database::create(base_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, tag TEXT, body TEXT);
         CREATE INDEX idx_docs_tag ON docs(tag);
         CREATE TABLE junk (id INTEGER PRIMARY KEY, blob_col TEXT);",
    )
    .unwrap();
    let big_body = "B".repeat(10_000);
    for i in 1..=25 {
        db.execute(&format!(
            "INSERT INTO docs VALUES ({i}, 'tag_{:02}', '{}');",
            i % 7,
            if i == 1 { big_body.as_str() } else { "short" }
        ))
        .unwrap();
    }
    let junk_pad = "J".repeat(400);
    for i in 1..=40 {
        db.execute(&format!("INSERT INTO junk VALUES ({i}, '{junk_pad}');"))
            .unwrap();
    }
    db.execute("DROP TABLE junk;").unwrap();

    assert_eq!(
        db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
        Value::Text("ok".to_owned())
    );
    assert_eq!(
        db.query("PRAGMA quick_check;").unwrap().rows[0][0],
        Value::Text("ok".to_owned())
    );
}

#[test]
fn integrity_and_quick_check_corruption_part1() {
    let base_path = temp_db_path("corrupt_base_1");
    cleanup(&base_path);
    build_corrupt_base(&base_path);

    // 1. Freelist count mismatch -> caught by both quick_check and integrity_check.
    {
        let p = clone_db(&base_path, "corrupt_freelist");
        overwrite_bytes(&p, 36, &999_u32.to_be_bytes());
        let mut db = Database::open(&p).unwrap();
        assert_ne!(
            db.query("PRAGMA quick_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
        assert_ne!(
            db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
        cleanup(&p);
    }

    // 2. Unreferenced / orphan page at end of file -> caught by both + capped by integrity_check(1).
    {
        let p = clone_db(&base_path, "corrupt_orphan");
        let p1 = read_page(&p, 1, 4096);
        let old_count = u32::from_be_bytes([p1[28], p1[29], p1[30], p1[31]]);
        let new_count = old_count + 2;
        overwrite_bytes(&p, 28, &new_count.to_be_bytes());
        let mut f = OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(&vec![0u8; 4096 * 2]).unwrap();
        f.sync_all().unwrap();

        let mut db = Database::open(&p).unwrap();
        let errs = db.query("PRAGMA integrity_check;").unwrap();
        assert_eq!(errs.rows.len(), 2);
        let capped = db.query("PRAGMA integrity_check(1);").unwrap();
        assert_eq!(capped.rows.len(), 1);
        cleanup(&p);
    }

    // 3. Index-vs-table content mismatch while index B-tree remains locally well-formed:
    // quick_check reports "ok", integrity_check catches the missing/mismatched index entry!
    {
        let p = clone_db(&base_path, "corrupt_idx_mismatch");
        let idx_root = find_schema_rootpage(&p, "idx_docs_tag");
        let docs_root = find_schema_rootpage(&p, "docs");
        assert!(idx_root >= 2 && docs_root >= 2);
        let mut idx_page = read_page(&p, idx_root, 4096);
        let old_cells = u16::from_be_bytes([idx_page[3], idx_page[4]]);
        assert!(
            old_cells > 1 && idx_page[0] == 0x0A,
            "expected multi-cell leaf index page"
        );
        idx_page[3..5].copy_from_slice(&(old_cells - 1).to_be_bytes());
        write_page(&p, idx_root, 4096, &idx_page);

        let mut db = Database::open(&p).unwrap();
        assert_eq!(
            db.query("PRAGMA quick_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
        assert_ne!(
            db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
        cleanup(&p);
    }

    cleanup(&base_path);
}

#[test]
fn integrity_and_quick_check_corruption_part2() {
    let base_path = temp_db_path("corrupt_base_2");
    cleanup(&base_path);
    build_corrupt_base(&base_path);

    // 4. Truncated overflow chain (row 1 has a 10,000-byte body requiring >= 2 overflow pages).
    {
        let p = clone_db(&base_path, "corrupt_overflow");
        let leaf_pg = find_docs_first_leaf(&p);
        let cur_bytes = read_page(&p, leaf_pg, 4096);
        let view = sqlite_types::BtreePageView::parse(&cur_bytes, leaf_pg).unwrap();
        let (raw, _) =
            sqlite_types::decode_raw_table_leaf_cell(view.cell_slice(0).unwrap(), Some(4096))
                .unwrap();
        let ov = raw
            .first_overflow_page
            .expect("10,000-byte body must spill to overflow page");
        let mut ov_bytes = read_page(&p, ov, 4096);
        let old_next = u32::from_be_bytes([ov_bytes[0], ov_bytes[1], ov_bytes[2], ov_bytes[3]]);
        assert_ne!(
            old_next, 0,
            "10,000-byte payload must span >= 2 overflow pages"
        );
        ov_bytes[0..4].copy_from_slice(&0_u32.to_be_bytes());
        write_page(&p, ov, 4096, &ov_bytes);
        let mut db = Database::open(&p).unwrap();
        assert_ne!(
            db.query("PRAGMA quick_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
        cleanup(&p);
    }

    // 5. Cell byte-interval overlap / duplicate cell pointer on a table leaf page.
    {
        let p = clone_db(&base_path, "corrupt_overlap");
        let leaf_pg = find_docs_first_leaf(&p);
        let mut bytes = read_page(&p, leaf_pg, 4096);
        let cell_count = u16::from_be_bytes([bytes[3], bytes[4]]);
        assert!(cell_count >= 2, "expected multi-cell table leaf");
        let p0_hi = bytes[8];
        let p0_lo = bytes[9];
        bytes[10] = p0_hi;
        bytes[11] = p0_lo;
        write_page(&p, leaf_pg, 4096, &bytes);
        let mut db = Database::open(&p).unwrap();
        assert_ne!(
            db.query("PRAGMA quick_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
        assert_ne!(
            db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
            Value::Text("ok".to_owned())
        );
        cleanup(&p);
    }

    // 6. Out-of-order rowid keys (swapping cell pointers 0 and 1 preserves layout, violates key order).
    {
        let p = clone_db(&base_path, "corrupt_order");
        let leaf_pg = find_docs_first_leaf(&p);
        let mut bytes = read_page(&p, leaf_pg, 4096);
        let p0 = [bytes[8], bytes[9]];
        let p1 = [bytes[10], bytes[11]];
        bytes[8..10].copy_from_slice(&p1);
        bytes[10..12].copy_from_slice(&p0);
        write_page(&p, leaf_pg, 4096, &bytes);
        let mut db = Database::open(&p).unwrap();
        let res = db.query("PRAGMA quick_check;").unwrap();
        assert!(
            res.rows
                .iter()
                .any(|r| matches!(&r[0], Value::Text(s) if s.contains("Out-of-order rowid"))),
            "expected out-of-order rowid error, got {:?}",
            res.rows
        );
        cleanup(&p);
    }

    // 7. Duplicate page reference (freelist leaf pointing to an active table page).
    {
        let p = clone_db(&base_path, "corrupt_dup_page");
        let p1 = read_page(&p, 1, 4096);
        let trunk = u32::from_be_bytes([p1[32], p1[33], p1[34], p1[35]]);
        assert_ne!(trunk, 0, "base DB must have a freelist trunk");
        let active_pg = find_schema_rootpage(&p, "docs");
        let mut trunk_bytes = read_page(&p, trunk, 4096);
        let leaf_count = u32::from_be_bytes([
            trunk_bytes[4],
            trunk_bytes[5],
            trunk_bytes[6],
            trunk_bytes[7],
        ]);
        assert!(leaf_count >= 1);
        trunk_bytes[8..12].copy_from_slice(&active_pg.to_be_bytes());
        write_page(&p, trunk, 4096, &trunk_bytes);
        let mut db = Database::open(&p).unwrap();
        let res = db.query("PRAGMA integrity_check;").unwrap();
        assert!(
            res.rows
                .iter()
                .any(|r| matches!(&r[0], Value::Text(s) if s.contains("used multiple times"))),
            "expected double-use error, got {:?}",
            res.rows
        );
        cleanup(&p);
    }

    cleanup(&base_path);
}
