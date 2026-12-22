//! Integration & differential SQLite 3.55.0 tests for `ALTER TABLE` (`RENAME TABLE`,
//! `RENAME COLUMN`, `ADD COLUMN`) and constant `DEFAULT` / short-record semantics.

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{
    DatabaseFile, FileJournalStore, JournalStore, PageId, WritablePageStore,
};
use sqlite_core::{Database, EngineError, PageSize, Value};

fn temp_db_path(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_alter_{label}_{}_{}.db",
        std::process::id(),
        nanos
    ))
}

fn cleanup(db_path: &Path) {
    let _ = std::fs::remove_file(db_path);
    let journal = sqlite_journal::journal_path_for(db_path);
    let _ = std::fs::remove_file(journal);
}

fn sqlite_cmd(db_path: &Path, args: &[&str], sql: &str) -> Result<String, String> {
    let sqlite = common::resolve_sqlite3_bin();
    assert!(
        sqlite.exists(),
        "expected SQLite CLI at {}",
        sqlite.display()
    );
    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    let mut cmd = Command::new(&sqlite);
    for arg in args {
        cmd.arg(arg);
    }
    cmd.arg(db_path).arg(sql);
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }
    let output = cmd.output().expect("sqlite3 should launch");
    let stdout = String::from_utf8_lossy(&output.stdout)
        .trim()
        .replace("\r\n", "\n");
    let stderr = String::from_utf8_lossy(&output.stderr)
        .trim()
        .replace("\r\n", "\n");
    if output.status.success() {
        Ok(stdout)
    } else {
        Err(if stderr.is_empty() { stdout } else { stderr })
    }
}

fn run_sqlite(db_path: &Path, sql: &str) -> String {
    sqlite_cmd(db_path, &[], sql)
        .unwrap_or_else(|err| panic!("sqlite3 failed on {}: {err}", db_path.display()))
}

fn assert_integrity(db_path: &Path) {
    let res = run_sqlite(db_path, "PRAGMA integrity_check;");
    assert_eq!(
        res,
        "ok",
        "PRAGMA integrity_check failed for {}",
        db_path.display()
    );
}

// ---------------------------------------------------------------------------
// 1. RENAME TABLE basic + reopen with SQLite 3.55.0 + integrity_check
// ---------------------------------------------------------------------------
#[test]
fn rename_table_basic_and_sqlite_integrity() {
    let db_path = temp_db_path("rename_tbl_basic");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
            .unwrap();
        db.execute("INSERT INTO items VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        db.execute("ALTER TABLE items RENAME TO products").unwrap();

        assert!(db.query("SELECT * FROM items").is_err());
        let rows = db
            .query("SELECT id, label FROM products ORDER BY id")
            .unwrap();
        assert_eq!(
            rows.rows,
            vec![
                vec![Value::Integer(1), Value::Text("one".to_owned())],
                vec![Value::Integer(2), Value::Text("two".to_owned())],
            ]
        );
    }

    assert_integrity(&db_path);
    assert_eq!(
        run_sqlite(
            &db_path,
            "SELECT id || ':' || label FROM products ORDER BY id;"
        ),
        "1:one\n2:two"
    );
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 2. RENAME TABLE updates explicit indexes, auto-indexes (sql IS NULL), and sqlite_stat1
// ---------------------------------------------------------------------------
#[test]
fn rename_table_with_indexes_autoindex_and_stat1() {
    let db_path = temp_db_path("rename_tbl_idx_auto_stat1");
    cleanup(&db_path);

    {
        let _db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    }
    run_sqlite(
        &db_path,
        "CREATE TABLE accounts (code TEXT PRIMARY KEY, tier INTEGER NOT NULL); \
         CREATE INDEX idx_tier ON accounts(tier); \
         INSERT INTO accounts VALUES ('a', 1), ('b', 1), ('c', 2);",
    );

    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("ANALYZE").unwrap();
        db.execute("ALTER TABLE accounts RENAME TO ledger_accounts")
            .unwrap();

        let q = db
            .query("SELECT code FROM ledger_accounts WHERE tier = 2")
            .unwrap();
        assert_eq!(q.rows, vec![vec![Value::Text("c".to_owned())]]);

        let schema_rows = db
            .query("SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY name")
            .unwrap();
        let has_renamed_auto = schema_rows.rows.iter().any(|r| {
            r.first() == Some(&Value::Text("index".to_owned()))
                && r.get(1)
                    == Some(&Value::Text(
                        "sqlite_autoindex_ledger_accounts_1".to_owned(),
                    ))
                && r.get(2) == Some(&Value::Text("ledger_accounts".to_owned()))
                && r.get(3) == Some(&Value::Null)
        });
        assert!(
            has_renamed_auto,
            "expected renamed autoindex with NULL sql, got {:?}",
            schema_rows.rows
        );

        let stat_rows = db.query("SELECT tbl FROM sqlite_stat1").unwrap();
        assert!(
            !stat_rows.rows.is_empty()
                && stat_rows
                    .rows
                    .iter()
                    .all(|r| r.first() == Some(&Value::Text("ledger_accounts".to_owned()))),
            "sqlite_stat1.tbl should be updated cleanly: {:?}",
            stat_rows.rows
        );
    }

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 3. RENAME COLUMN: index rewrite, substring protection, DEFAULT literal safety, quoted idents
// ---------------------------------------------------------------------------
#[test]
fn rename_column_index_substring_and_quoted_ident_safety() {
    let db_path = temp_db_path("rename_col_safety");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute(
            "CREATE TABLE events (id INTEGER PRIMARY KEY, user_id TEXT DEFAULT 'id', \"weird col\" TEXT)",
        )
        .unwrap();
        db.execute("CREATE INDEX idx_evt ON events(user_id COLLATE NOCASE DESC, \"weird col\")")
            .unwrap();
        db.execute("INSERT INTO events VALUES (1, 'Alice', 'hello'), (2, 'bob', 'world')")
            .unwrap();

        db.execute("ALTER TABLE events RENAME COLUMN id TO event_pk")
            .unwrap();
        db.execute("ALTER TABLE events RENAME COLUMN \"weird col\" TO clean_col")
            .unwrap();

        // Check `user_id` AND its `DEFAULT 'id'` survived untouched.
        db.execute("INSERT INTO events(event_pk, clean_col) VALUES (3, 'inserted')")
            .unwrap();
        let rows = db
            .query("SELECT event_pk, user_id, clean_col FROM events WHERE user_id = 'Alice'")
            .unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(rows.rows[0][0], Value::Integer(1));
        assert_eq!(rows.rows[0][1], Value::Text("Alice".to_owned()));

        let def_row = db
            .query("SELECT user_id FROM events WHERE event_pk = 3")
            .unwrap();
        assert_eq!(def_row.rows, vec![vec![Value::Text("id".to_owned())]]);
    }

    assert_integrity(&db_path);
    let sqlite_sql = run_sqlite(
        &db_path,
        "SELECT sql FROM sqlite_schema WHERE type='index' AND name='idx_evt';",
    );
    assert!(
        sqlite_sql.contains("user_id")
            && sqlite_sql.contains("NOCASE")
            && sqlite_sql.contains("DESC")
            && sqlite_sql.contains("clean_col"),
        "unexpected rewritten index DDL: {sqlite_sql}"
    );
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 4. RENAME COLUMN with table-level UNIQUE(...) / PRIMARY KEY(...) DDL clauses
// ---------------------------------------------------------------------------
#[test]
fn rename_column_rewrites_table_level_unique_and_pk() {
    let db_path = temp_db_path("rename_col_tbl_constraint");
    cleanup(&db_path);

    {
        let _db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    }
    run_sqlite(
        &db_path,
        "CREATE TABLE tp (id INT, code TEXT, PRIMARY KEY(id), UNIQUE(code)); \
         INSERT INTO tp VALUES (10, 'x1'), (20, 'x2');",
    );

    {
        let mut db = Database::open(&db_path).unwrap();
        db.execute("ALTER TABLE tp RENAME COLUMN id TO item_id")
            .unwrap();
        db.execute("ALTER TABLE tp RENAME COLUMN code TO sku_code")
            .unwrap();

        let rows = db
            .query("SELECT item_id, sku_code FROM tp ORDER BY item_id")
            .unwrap();
        assert_eq!(rows.rows.len(), 2);
        assert_eq!(rows.rows[0][0], Value::Integer(10));
        assert_eq!(rows.rows[1][1], Value::Text("x2".to_owned()));
    }

    assert_integrity(&db_path);
    let ddl = run_sqlite(
        &db_path,
        "SELECT sql FROM sqlite_schema WHERE type='table' AND name='tp';",
    );
    assert!(
        ddl.contains("PRIMARY KEY(item_id)") && ddl.contains("UNIQUE(sku_code)"),
        "expected rewritten table-level constraints in DDL: {ddl}"
    );
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 5. Case-only rename parity against SQLite 3.55.0 CLI
// ---------------------------------------------------------------------------
#[test]
fn case_only_rename_parity_with_sqlite_cli() {
    let rust_path = temp_db_path("case_rename_rust");
    let sql_path = temp_db_path("case_rename_sql");
    cleanup(&rust_path);
    cleanup(&sql_path);

    {
        let _db = Database::create(&sql_path, PageSize::new(4096).unwrap()).unwrap();
    }
    run_sqlite(
        &sql_path,
        "CREATE TABLE t (a INT, b TEXT); INSERT INTO t VALUES (1, 'hi');",
    );
    let mut db = Database::create(&rust_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute("CREATE TABLE t (a INT, b TEXT)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 'hi')").unwrap();

    // Case-only RENAME TO T is rejected as duplicate name in SQLite 3.55.0.
    let sql_tbl_res = sqlite_cmd(&sql_path, &["-bail"], "ALTER TABLE t RENAME TO T;");
    let rust_tbl_res = db.execute("ALTER TABLE t RENAME TO T");
    assert!(
        sql_tbl_res.is_err() && rust_tbl_res.is_err(),
        "case-only table rename must fail identically: sql={sql_tbl_res:?} rust={rust_tbl_res:?}"
    );

    // Case-only RENAME COLUMN a TO A succeeds in SQLite 3.55.0.
    let sql_col_res = sqlite_cmd(&sql_path, &["-bail"], "ALTER TABLE t RENAME COLUMN a TO A;");
    let rust_col_res = db.execute("ALTER TABLE t RENAME COLUMN a TO A");
    assert!(
        sql_col_res.is_ok() && rust_col_res.is_ok(),
        "case-only column rename must succeed identically: sql={sql_col_res:?} rust={rust_col_res:?}"
    );

    let sql_ddl = run_sqlite(&sql_path, "SELECT sql FROM sqlite_schema WHERE name='t';");
    let rust_ddl = db
        .query("SELECT sql FROM sqlite_schema WHERE name='t'")
        .unwrap()
        .rows[0][0]
        .clone();
    assert_eq!(rust_ddl, Value::Text(sql_ddl));

    drop(db);
    assert_integrity(&rust_path);
    cleanup(&rust_path);
    cleanup(&sql_path);
}

// ---------------------------------------------------------------------------
// 6. ADD COLUMN short-record DEFAULT resolution, affinity, M2.5 0-alloc streaming, & SQLite parity
// ---------------------------------------------------------------------------
#[test]
fn add_column_defaults_streaming_owned_and_sqlite_parity() {
    let rust_path = temp_db_path("add_col_rust");
    let sql_path = temp_db_path("add_col_sqlite");
    cleanup(&rust_path);
    cleanup(&sql_path);

    {
        let _db = Database::create(&sql_path, PageSize::new(4096).unwrap()).unwrap();
    }
    let mut db = Database::create(&rust_path, PageSize::new(4096).unwrap()).unwrap();

    let setup_and_alter = "\
        CREATE TABLE metrics (id INTEGER PRIMARY KEY, grp TEXT); \
        INSERT INTO metrics VALUES (1, 'alpha'), (2, 'alpha'); \
        ALTER TABLE metrics ADD COLUMN nullable_note TEXT; \
        ALTER TABLE metrics ADD COLUMN bonus REAL DEFAULT 5; \
        ALTER TABLE metrics ADD COLUMN code_num INTEGER DEFAULT '123'; \
        ALTER TABLE metrics ADD COLUMN code_txt INTEGER DEFAULT 'abc'; \
        ALTER TABLE metrics ADD COLUMN neg_off INTEGER DEFAULT -7; \
        ALTER TABLE metrics ADD COLUMN tag BLOB DEFAULT X'BEEF'; \
        INSERT INTO metrics (id, grp) VALUES (3, 'alpha'); \
        INSERT INTO metrics VALUES (4, 'beta', 'explicit', 2.5, 10, 'z', 3, X'CAFE'); \
        INSERT INTO metrics VALUES (5, 'beta', NULL, NULL, NULL, NULL, NULL, NULL);";

    run_sqlite(&sql_path, setup_and_alter);
    db.execute(setup_and_alter).unwrap();

    assert_add_column_streaming_aggs(&mut db);

    // Streaming GROUP BY on TEXT `grp` (`rows_materialized == 0`; only TEXT group keys allocate).
    let agg_res = db
        .query(
            "SELECT grp, COUNT(bonus), SUM(bonus), SUM(code_num), SUM(neg_off) \
             FROM metrics GROUP BY grp ORDER BY grp",
        )
        .unwrap();
    assert_eq!(db.last_execution_stats().rows_materialized, 0);
    assert_eq!(
        agg_res.rows,
        vec![
            // alpha has ids 1,2 (short) + 3 (omitted): bonus=3*5.0=15.0, code_num=3*123=369, neg_off=3*-7=-21
            vec![
                Value::Text("alpha".to_owned()),
                Value::Integer(3),
                Value::Real(15.0),
                Value::Integer(369),
                Value::Integer(-21),
            ],
            // beta has id 4 (2.5, 10, 3) + id 5 (explicit NULL stays NULL!)
            vec![
                Value::Text("beta".to_owned()),
                Value::Integer(1),
                Value::Real(2.5),
                Value::Integer(10),
                Value::Integer(3),
            ],
        ]
    );

    // Filter WHERE bonus = 5.0 must allocate 0 owned values on count(*).
    let filtered = db
        .query("SELECT COUNT(*) FROM metrics WHERE bonus = 5.0 AND code_num = 123")
        .unwrap();
    assert_eq!(filtered.rows, vec![vec![Value::Integer(3)]]);
    assert_eq!(db.last_execution_stats().owned_values_allocated, 0);

    // Full projection parity check against SQLite 3.55.0 (row 1 short, row 3 omitted, row 5 explicit NULL).
    let dump_sql = "SELECT id, nullable_note, bonus, code_num, code_txt, neg_off, tag FROM metrics ORDER BY id;";
    let rs_rows = db.query(dump_sql).unwrap();
    assert_eq!(rs_rows.rows[0][1], Value::Null);
    assert_eq!(rs_rows.rows[0][2], Value::Real(5.0));
    assert_eq!(rs_rows.rows[0][3], Value::Integer(123));
    assert_eq!(rs_rows.rows[0][4], Value::Text("abc".to_owned()));
    assert_eq!(rs_rows.rows[0][5], Value::Integer(-7));
    assert_eq!(rs_rows.rows[0][6], Value::Blob(vec![0xBE, 0xEF]));
    // Explicit NULL on row 5 stays NULL despite DEFAULT clauses!
    assert_eq!(rs_rows.rows[4][2], Value::Null);
    assert_eq!(rs_rows.rows[4][3], Value::Null);
    assert_eq!(rs_rows.rows[4][6], Value::Null);

    let sqlite_check = run_sqlite(
        &sql_path,
        "SELECT grp || '|' || COUNT(bonus) || '|' || SUM(bonus) || '|' || SUM(code_num) || '|' || SUM(neg_off) \
         FROM metrics GROUP BY grp ORDER BY grp;",
    );
    assert_eq!(sqlite_check, "alpha|3|15.0|369|-21\nbeta|1|2.5|10|3");

    // Owned UPDATE path on a short row preserves defaults on untouched columns.
    db.execute("UPDATE metrics SET nullable_note = 'patched' WHERE id = 1")
        .unwrap();
    let row1 = db
        .query("SELECT nullable_note, bonus, neg_off FROM metrics WHERE id = 1")
        .unwrap();
    assert_eq!(
        row1.rows,
        vec![vec![
            Value::Text("patched".to_owned()),
            Value::Real(5.0),
            Value::Integer(-7),
        ]]
    );

    drop(db);
    assert_integrity(&rust_path);
    cleanup(&rust_path);
    cleanup(&sql_path);
}

fn assert_add_column_streaming_aggs(db: &mut Database<DatabaseFile, FileJournalStore>) {
    let zero_alloc_agg = db
        .query("SELECT COUNT(bonus), SUM(bonus), SUM(code_num), SUM(neg_off) FROM metrics")
        .unwrap();
    let zero_stats = db.last_execution_stats();
    assert_eq!(
        zero_stats.owned_values_allocated, 0,
        "agg stats: {zero_stats:?}"
    );
    assert_eq!(zero_stats.rows_materialized, 0);
    assert_eq!(
        zero_alloc_agg.rows,
        vec![vec![
            Value::Integer(4),
            Value::Real(17.5),
            Value::Integer(379),
            Value::Integer(-18),
        ]]
    );

    let grp_num_agg = db
        .query(
            "SELECT code_num, COUNT(bonus), SUM(bonus), SUM(neg_off) \
             FROM metrics GROUP BY code_num ORDER BY code_num",
        )
        .unwrap();
    let grp_num_stats = db.last_execution_stats();
    assert_eq!(grp_num_stats.owned_values_allocated, 0);
    assert_eq!(grp_num_stats.rows_materialized, 0);
    assert_eq!(grp_num_agg.rows.len(), 3);
}

// ---------------------------------------------------------------------------
// 7. CREATE INDEX (and UNIQUE) backfill after ADD COLUMN DEFAULT
// ---------------------------------------------------------------------------
#[test]
fn create_index_backfill_after_add_column_default() {
    let db_path = temp_db_path("create_idx_after_add");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        db.execute("INSERT INTO users VALUES (1, 'a'), (2, 'b')")
            .unwrap();
        db.execute("ALTER TABLE users ADD COLUMN role TEXT NOT NULL DEFAULT 'member'")
            .unwrap();

        // Creating a non-unique index must backfill 'member' for pre-existing short rows!
        db.execute("CREATE INDEX idx_role ON users(role)").unwrap();
        let res = db
            .query("SELECT id FROM users WHERE role = 'member' ORDER BY id")
            .unwrap();
        assert_eq!(
            res.rows,
            vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
        );

        // Creating a UNIQUE index on `role` when 2 existing rows share default 'member' must fail!
        let uniq_err = db
            .execute("CREATE UNIQUE INDEX idx_role_uniq ON users(role)")
            .unwrap_err();
        assert!(uniq_err.to_string().contains("UNIQUE"));
    }

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 8. ALTER error guards, SQLite 3.55.0 parity on constraints, and hex blob validation
// ---------------------------------------------------------------------------
#[test]
fn alter_error_guards_and_blob_validation() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT)")
        .unwrap();

    // Missing table / column.
    assert!(db.execute("ALTER TABLE no_such RENAME TO x").is_err());
    assert!(
        db.execute("ALTER TABLE t RENAME COLUMN missing TO b")
            .is_err()
    );

    // System tables & reserved names.
    assert!(
        db.execute("ALTER TABLE sqlite_schema RENAME TO foo")
            .is_err()
    );
    assert!(
        db.execute("ALTER TABLE sqlite_schema ADD COLUMN x INT")
            .is_err()
    );
    assert!(db.execute("ALTER TABLE t RENAME TO sqlite_user").is_err());

    // Collisions.
    db.execute("CREATE TABLE other (x INT)").unwrap();
    db.execute("CREATE INDEX idx_t_a ON t(a)").unwrap();
    assert!(db.execute("ALTER TABLE t RENAME TO other").is_err());
    assert!(db.execute("ALTER TABLE t RENAME TO idx_t_a").is_err());
    assert!(db.execute("ALTER TABLE t RENAME COLUMN id TO a").is_err());
    assert!(db.execute("ALTER TABLE t ADD COLUMN a TEXT").is_err());

    // ADD COLUMN restrictions.
    assert!(
        db.execute("ALTER TABLE t ADD COLUMN c1 INT PRIMARY KEY")
            .is_err()
    );
    assert!(
        db.execute("ALTER TABLE t ADD COLUMN c2 INT UNIQUE")
            .is_err()
    );
    assert!(db.execute("ALTER TABLE t ADD COLUMN rowid INT").is_err());
    // SQLite allows these defaults only while the table is empty.
    db.execute("INSERT INTO other VALUES (1); INSERT INTO t(a) VALUES ('existing');")
        .unwrap();
    assert!(
        db.execute("ALTER TABLE other ADD COLUMN req INT NOT NULL")
            .is_err()
    );
    assert!(
        db.execute("ALTER TABLE other ADD COLUMN req2 INT NOT NULL DEFAULT NULL")
            .is_err()
    );
    assert!(
        db.execute("ALTER TABLE t ADD COLUMN bad INT DEFAULT CURRENT_TIMESTAMP")
            .is_err()
    );

    // Invalid hex blob literals rejected cleanly.
    assert!(
        db.execute("ALTER TABLE t ADD COLUMN b1 BLOB DEFAULT X'ABC'")
            .is_err()
    );
    assert!(
        db.execute("ALTER TABLE t ADD COLUMN b2 BLOB DEFAULT X'ZZZZ'")
            .is_err()
    );

    // Parameterized ALTER TABLE rejected in prepare().
    assert!(
        db.prepare("ALTER TABLE t ADD COLUMN p INT DEFAULT ?")
            .is_err()
    );

    // Verify populated table NOT NULL rejection matches SQLite 3.55.0 oracle.
    let sql_path = temp_db_path("alter_not_null_oracle");
    cleanup(&sql_path);
    {
        let _d = Database::create(&sql_path, PageSize::new(4096).unwrap()).unwrap();
    }
    run_sqlite(
        &sql_path,
        "CREATE TABLE t (id INT); INSERT INTO t VALUES (1);",
    );
    let oracle_err = sqlite_cmd(
        &sql_path,
        &["-bail"],
        "ALTER TABLE t ADD COLUMN req INT NOT NULL;",
    );
    assert!(oracle_err.is_err());
    assert!(
        oracle_err
            .unwrap_err()
            .contains("Cannot add a NOT NULL column")
    );
    cleanup(&sql_path);
}

// ---------------------------------------------------------------------------
// 9. Newly added keywords usable as identifiers without breaking queries or ALTER
// ---------------------------------------------------------------------------
#[test]
fn new_keywords_work_as_identifiers() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    db.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, \"to\" TEXT, \"default\" INTEGER)")
        .unwrap();
    db.execute("INSERT INTO item VALUES (1, 'dest', 42)")
        .unwrap();
    db.execute("ALTER TABLE item ADD COLUMN rename INTEGER DEFAULT 7")
        .unwrap();
    db.execute("ALTER TABLE item RENAME COLUMN \"to\" TO \"add\"")
        .unwrap();

    let rows = db
        .query("SELECT \"add\", \"default\", rename FROM item WHERE rename = 7")
        .unwrap();
    assert_eq!(
        rows.rows,
        vec![vec![
            Value::Text("dest".to_owned()),
            Value::Integer(42),
            Value::Integer(7),
        ]]
    );
}

// ---------------------------------------------------------------------------
// 10. Transactional ROLLBACK & hot-journal crash recovery mid-ALTER
// ---------------------------------------------------------------------------
#[test]
fn alter_table_rollback_and_crash_recovery() {
    let db_path = temp_db_path("alter_rollback_crash");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(512).unwrap()).unwrap();
        db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT)")
            .unwrap();
        db.execute("INSERT INTO docs VALUES (1, 'v1'), (2, 'v2')")
            .unwrap();

        // SQL rollback.
        db.execute("BEGIN; ALTER TABLE docs ADD COLUMN extra INT DEFAULT 99; ROLLBACK;")
            .unwrap();
        assert!(db.query("SELECT extra FROM docs").is_err());

        // with_transaction abort after RENAME TABLE.
        let aborted: Result<(), EngineError> = db.with_transaction(|session| {
            session.execute("ALTER TABLE docs RENAME TO docs_tmp")?;
            Err(EngineError::Execution("force abort".to_owned()))
        });
        assert!(aborted.is_err());
        let rows = db.query("SELECT id FROM docs ORDER BY id").unwrap();
        assert_eq!(rows.rows.len(), 2);
    }

    // Hot-journal crash recovery mid-ALTER restoring Page 1 sqlite_schema.
    let orig_bytes = std::fs::read(&db_path).unwrap();
    let page_count = u32::try_from(orig_bytes.len() / 512).unwrap();
    {
        let nonce = 0x1234_ABCD_u32;
        let hdr = sqlite_journal::encode_journal_header(&sqlite_journal::JournalHeader {
            record_count: 1,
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
        jrnl.sync().unwrap();

        let mut f = DatabaseFile::open_read_write(&db_path).unwrap();
        let mut corrupt_p1 = orig_bytes[0..512].to_vec();
        corrupt_p1[40..44].copy_from_slice(&999_u32.to_be_bytes());
        corrupt_p1[100..512].fill(0);
        f.write_page(PageId::new(1).unwrap(), &corrupt_p1).unwrap();
        f.sync().unwrap();
    }

    {
        let mut db = Database::open(&db_path).unwrap();
        let rows = db.query("SELECT id, title FROM docs ORDER BY id").unwrap();
        assert_eq!(rows.rows.len(), 2);
    }

    assert_integrity(&db_path);
    cleanup(&db_path);
}

// ---------------------------------------------------------------------------
// 11. PreparedStatement coherence & external SQLite 3.55.0 ALTER TABLE detection
// ---------------------------------------------------------------------------
#[test]
fn prepared_statement_coherence_and_external_sqlite_alter() {
    let db_path = temp_db_path("alter_prep_external");
    cleanup(&db_path);

    let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute("CREATE TABLE log (id INTEGER PRIMARY KEY, msg TEXT)")
        .unwrap();
    db.execute("INSERT INTO log VALUES (1, 'boot')").unwrap();

    let mut star_stmt = db.prepare("SELECT * FROM log ORDER BY id").unwrap();
    let mut col_stmt = db.prepare("SELECT msg FROM log ORDER BY id").unwrap();

    // Local ALTER TABLE ADD COLUMN: `SELECT *` auto-reprepares and yields new default column.
    db.execute("ALTER TABLE log ADD COLUMN lvl INTEGER DEFAULT 3")
        .unwrap();
    let res1 = db.query_prepared(&mut star_stmt).unwrap();
    assert_eq!(res1.columns, vec!["id", "msg", "lvl"]);
    assert_eq!(
        res1.rows,
        vec![vec![
            Value::Integer(1),
            Value::Text("boot".to_owned()),
            Value::Integer(3),
        ]]
    );

    // Local RENAME COLUMN: `SELECT msg` auto-reprepares and fails cleanly with UnknownColumn.
    db.execute("ALTER TABLE log RENAME COLUMN msg TO message")
        .unwrap();
    assert!(db.query_prepared(&mut col_stmt).is_err());

    // External SQLite 3.55.0 executes ALTER TABLE ADD COLUMN while `db` is warm!
    run_sqlite(
        &db_path,
        "ALTER TABLE log ADD COLUMN src TEXT DEFAULT 'ext';",
    );
    let res2 = db.query_prepared(&mut star_stmt).unwrap();
    assert_eq!(res2.columns, vec!["id", "message", "lvl", "src"]);
    assert_eq!(
        res2.rows,
        vec![vec![
            Value::Integer(1),
            Value::Text("boot".to_owned()),
            Value::Integer(3),
            Value::Text("ext".to_owned()),
        ]]
    );

    // External SQLite RENAME TABLE invalidates `star_stmt`.
    run_sqlite(&db_path, "ALTER TABLE log RENAME TO audit_log;");
    assert!(db.query_prepared(&mut star_stmt).is_err());

    drop(db);
    assert_integrity(&db_path);
    cleanup(&db_path);
}
