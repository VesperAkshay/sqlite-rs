//! Milestone N7.2 differential verification suite:
//! `CREATE TRIGGER` / `DROP TRIGGER`, `OLD.*`/`NEW.*`, `WHEN`, `RAISE(...)`,
//! and `PRAGMA recursive_triggers` against external `sqlite3` (Format 3 `.db` + `-wal`).

#![allow(missing_docs)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use sqlite_core::{Database, ExecutionResult, QueryResult, Value};
use sqlite_journal::FileJournalStore;
use sqlite_storage::{DatabaseFile, PageSize};

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy)]
enum Mode {
    Delete,
    Wal,
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("sqlite_rs_{prefix}_{}_{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run_sqlite3_tsv(db_path: &Path, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let bin = common::resolve_sqlite3_bin();
    let output = Command::new(&bin)
        .arg("-batch")
        .arg("-noheader")
        .arg("-separator")
        .arg("\t")
        .arg("-nullvalue")
        .arg("<NULL>")
        .arg(db_path)
        .arg(sql)
        .output()
        .map_err(|e| format!("failed to spawn sqlite3: {e}"))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let rows = stdout
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| l.split('\t').map(str::to_owned).collect())
        .collect();
    Ok(rows)
}

fn open_db(path: &Path, mode: Mode) -> Database<DatabaseFile, FileJournalStore> {
    let mut db =
        Database::open_or_create(path, PageSize::new(4096).expect("page size")).expect("open db");
    let pragma = match mode {
        Mode::Delete => "PRAGMA journal_mode = DELETE;",
        Mode::Wal => "PRAGMA journal_mode = WAL;",
    };
    db.execute(pragma).expect("set journal_mode");
    db
}

fn fmt_val(v: &Value) -> String {
    match v {
        Value::Null => "<NULL>".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => format!("{f}"),
        Value::Text(s) => s.clone(),
        Value::Blob(b) => {
            use std::fmt::Write;
            let mut hex = String::with_capacity(b.len() * 2);
            for x in b {
                let _ = write!(hex, "{x:02X}");
            }
            format!("X'{hex}'")
        }
    }
}

fn exec_query_tsv(
    db: &mut Database<DatabaseFile, FileJournalStore>,
    sql: &str,
) -> Vec<Vec<String>> {
    let results = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("sql failed: {sql}\n{e}"));
    for res in results.into_iter().rev() {
        if let ExecutionResult::Query(QueryResult { rows, .. }) = res {
            return rows
                .into_iter()
                .map(|r| r.iter().map(fmt_val).collect())
                .collect();
        }
    }
    Vec::new()
}

fn assert_integrity_ok_both(db_path: &Path, mode: Mode) {
    {
        let mut db = open_db(db_path, mode);
        let rows = exec_query_tsv(&mut db, "PRAGMA integrity_check;");
        assert_eq!(
            rows,
            vec![vec!["ok".to_owned()]],
            "sqlite-rs integrity_check"
        );
    }
    let rows = run_sqlite3_tsv(db_path, "PRAGMA integrity_check;").expect("sqlite3 integrity");
    assert_eq!(rows, vec![vec!["ok".to_owned()]], "sqlite3 integrity_check");
}

fn diff_compare_query(label: &str, mode: Mode, setup_sql: &str, query_sql: &str) {
    let dir = TempDir::new(label);
    let rs_path = dir.path("rs.db");
    let ref_path = dir.path("ref.db");

    let mut db = open_db(&rs_path, mode);
    db.execute(setup_sql)
        .unwrap_or_else(|e| panic!("[{label}] sqlite-rs setup failed: {e}"));
    let rs_rows = exec_query_tsv(&mut db, query_sql);
    drop(db);

    let mode_sql = match mode {
        Mode::Delete => "PRAGMA journal_mode=DELETE;\n",
        Mode::Wal => "PRAGMA journal_mode=WAL;\n",
    };
    let full_setup = format!("{mode_sql}{setup_sql}");
    run_sqlite3_tsv(&ref_path, &full_setup)
        .unwrap_or_else(|e| panic!("[{label}] sqlite3 setup failed: {e}"));
    let ref_rows = run_sqlite3_tsv(&ref_path, query_sql)
        .unwrap_or_else(|e| panic!("[{label}] sqlite3 query failed: {e}"));
    assert_eq!(
        rs_rows, ref_rows,
        "[{label} {mode:?}] query mismatch:\n{query_sql}"
    );

    assert_integrity_ok_both(&rs_path, mode);
}

#[test]
fn triggers_before_after_lifo_when_and_update_of() {
    for mode in [Mode::Delete, Mode::Wal] {
        let setup = "
            CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, price INT, dbl INT GENERATED ALWAYS AS (price * 2) VIRTUAL);
            CREATE TABLE audit(seq INTEGER PRIMARY KEY, tag TEXT, old_id INT, new_id INT, old_v TEXT, new_v TEXT);

            CREATE TRIGGER tr_ins_b1 BEFORE INSERT ON items
            BEGIN
                INSERT INTO audit(tag, old_id, new_id, old_v, new_v) VALUES ('bi1', NULL, NEW.rowid, NULL, NEW.name);
            END;
            CREATE TRIGGER tr_ins_b2 BEFORE INSERT ON items
            BEGIN
                INSERT INTO audit(tag, old_id, new_id, old_v, new_v) VALUES ('bi2', NULL, NEW.rowid, NULL, NEW.name);
            END;
            CREATE TRIGGER tr_ins_a1 AFTER INSERT ON items
            BEGIN
                INSERT INTO audit(tag, old_id, new_id, old_v, new_v) VALUES ('ai1', NULL, NEW.rowid, NULL, NEW.name);
            END;
            CREATE TRIGGER tr_ins_a2 AFTER INSERT ON items WHEN NEW.price >= 10
            BEGIN
                INSERT INTO audit(tag, old_id, new_id, old_v, new_v) VALUES ('ai2', NULL, NEW.rowid, NULL, NEW.name);
            END;

            CREATE TRIGGER tr_upd_price AFTER UPDATE OF price ON items
            BEGIN
                INSERT INTO audit(tag, old_id, new_id, old_v, new_v)
                VALUES ('up', OLD.id, NEW.id, CAST(OLD.dbl AS TEXT), CAST(NEW.dbl AS TEXT));
            END;

            CREATE TRIGGER tr_del AFTER DELETE ON items
            BEGIN
                INSERT INTO audit(tag, old_id, new_id, old_v, new_v) VALUES ('del', OLD.id, NULL, OLD.name, NULL);
            END;

            INSERT INTO items(name, price) VALUES ('pen', 5);
            INSERT INTO items(id, name, price) VALUES (10, 'book', 20);
            UPDATE items SET name = 'blue pen' WHERE id = 1;
            UPDATE items SET price = 7 WHERE id = 1;
            DELETE FROM items WHERE id = 10;
        ";
        diff_compare_query(
            "n72_lifo_when",
            mode,
            setup,
            "SELECT tag, old_id, new_id, old_v, new_v FROM audit ORDER BY seq;",
        );
    }
}

#[test]
fn triggers_raise_actions_and_savepoints() {
    for mode in [Mode::Delete, Mode::Wal] {
        let dir = TempDir::new("n72_raise");
        let rs_path = dir.path("rs.db");
        let mut db = open_db(&rs_path, mode);
        db.execute(
            "
            CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
            CREATE TABLE log(msg TEXT);
            CREATE TRIGGER tr_bi BEFORE INSERT ON t WHEN NEW.v < 0
            BEGIN
                INSERT INTO log VALUES (NEW.v);
                SELECT RAISE(IGNORE);
                INSERT INTO log VALUES (999999);
            END;
            CREATE TRIGGER tr_abort BEFORE INSERT ON t WHEN NEW.v = 99
            BEGIN
                INSERT INTO log VALUES ('abort_write');
                SELECT RAISE(ABORT, 'bad 99');
            END;
            CREATE TRIGGER tr_fail BEFORE INSERT ON t WHEN NEW.v = 77
            BEGIN
                SELECT RAISE(FAIL, 'bad 77');
            END;
            CREATE TRIGGER tr_rb BEFORE INSERT ON t WHEN NEW.v = 88
            BEGIN
                SELECT RAISE(ROLLBACK, 'bad 88');
            END;
            ",
        )
        .expect("setup");

        // RAISE(IGNORE) keeps earlier trigger write, skips row & unreachable stmt, no error.
        db.execute("INSERT INTO t VALUES (1, -5), (2, 10);")
            .expect("ignore");
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT id, v FROM t ORDER BY id;"),
            vec![vec!["2", "10"]]
        );
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT msg FROM log;"),
            vec![vec!["-5"]]
        );

        // RAISE(ABORT) rolls back entire triggering statement including prior row and trigger write.
        let err = db
            .execute("INSERT INTO t VALUES (3, 1), (4, 99);")
            .unwrap_err();
        assert!(err.to_string().contains("bad 99"), "unexpected err: {err}");
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT id, v FROM t ORDER BY id;"),
            vec![vec!["2", "10"]]
        );
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT msg FROM log;"),
            vec![vec!["-5"]]
        );

        // RAISE(FAIL) keeps prior rows written before the failing row.
        let err = db
            .execute("INSERT INTO t VALUES (5, 2), (6, 77);")
            .unwrap_err();
        assert!(err.to_string().contains("bad 77"), "unexpected err: {err}");
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT id, v FROM t ORDER BY id;"),
            vec![vec!["2", "10"], vec!["5", "2"]]
        );

        // RAISE(ROLLBACK) rolls back the entire active transaction.
        let err = db
            .execute("BEGIN; INSERT INTO t VALUES (7, 3); INSERT INTO t VALUES (8, 88); COMMIT;")
            .unwrap_err();
        assert!(err.to_string().contains("bad 88"), "unexpected err: {err}");
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT id, v FROM t ORDER BY id;"),
            vec![vec!["2", "10"], vec!["5", "2"]]
        );

        // SAVEPOINT rollback restores state after trigger writes.
        db.execute("SAVEPOINT sp1; INSERT INTO t VALUES (9, -1); ROLLBACK TO sp1; RELEASE sp1;")
            .expect("savepoint");
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT msg FROM log;"),
            vec![vec!["-5"]]
        );

        drop(db);
        assert_integrity_ok_both(&rs_path, mode);
    }
}

#[test]
fn triggers_recursive_pragma_and_or_replace_and_counters() {
    for mode in [Mode::Delete, Mode::Wal] {
        // Default recursive_triggers is OFF: OR REPLACE does not fire DELETE trigger.
        let setup_off = "
            CREATE TABLE kv(k INTEGER PRIMARY KEY, v TEXT);
            CREATE TABLE dels(k INT, v TEXT);
            CREATE TRIGGER tr_del AFTER DELETE ON kv BEGIN INSERT INTO dels VALUES (OLD.k, OLD.v); END;
            INSERT INTO kv VALUES (1, 'a');
            INSERT OR REPLACE INTO kv VALUES (1, 'b');
        ";
        diff_compare_query(
            "n72_or_replace_off",
            mode,
            setup_off,
            "SELECT k, v FROM dels ORDER BY k;",
        );

        // recursive_triggers = ON: OR REPLACE fires DELETE trigger.
        let setup_on = "
            PRAGMA recursive_triggers = ON;
            CREATE TABLE kv(k INTEGER PRIMARY KEY, v TEXT);
            CREATE TABLE dels(k INT, v TEXT);
            CREATE TRIGGER tr_del AFTER DELETE ON kv BEGIN INSERT INTO dels VALUES (OLD.k, OLD.v); END;
            INSERT INTO kv VALUES (1, 'a');
            INSERT OR REPLACE INTO kv VALUES (1, 'b');
        ";
        diff_compare_query(
            "n72_or_replace_on",
            mode,
            setup_on,
            "SELECT k, v FROM dels ORDER BY k;",
        );

        // Self-recursive trigger stops cleanly with recursion limit error.
        let dir = TempDir::new("n72_rec_limit");
        let rs_path = dir.path("rs.db");
        let mut db = open_db(&rs_path, mode);
        db.execute(
            "
            PRAGMA recursive_triggers = ON;
            CREATE TABLE r(n INT);
            CREATE TRIGGER tr_rec AFTER INSERT ON r BEGIN INSERT INTO r VALUES (NEW.n + 1); END;
            ",
        )
        .expect("setup");
        let err = db.execute("INSERT INTO r VALUES (1);").unwrap_err();
        assert!(
            err.to_string()
                .contains("too many levels of trigger recursion"),
            "unexpected err: {err}"
        );
        // Trigger body DML must not overwrite outer changes() / last_insert_rowid().
        db.execute(
            "
            PRAGMA recursive_triggers = OFF;
            CREATE TABLE main_t(id INTEGER PRIMARY KEY, v INT);
            CREATE TABLE log_t(id INTEGER PRIMARY KEY, x INT);
            CREATE TRIGGER tr_log AFTER INSERT ON main_t
            BEGIN
                INSERT INTO log_t VALUES (100, NEW.v);
                INSERT INTO log_t VALUES (101, NEW.v);
            END;
            INSERT INTO main_t VALUES (42, 7);
            ",
        )
        .expect("setup counters");
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT changes(), last_insert_rowid();"),
            vec![vec!["1", "42"]]
        );
        drop(db);
        assert_integrity_ok_both(&rs_path, mode);
    }
}

#[test]
fn triggers_upsert_update_from_lifecycle_errors_and_interop() {
    for mode in [Mode::Delete, Mode::Wal] {
        let dir = TempDir::new("n72_lifecycle");
        let rs_path = dir.path("rs.db");
        let mut db = open_db(&rs_path, mode);
        db.execute(
            "
            CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
            CREATE TABLE src(id INT, v INT);
            CREATE TABLE log(old_v INT, new_v INT);
            CREATE TRIGGER tr_upd AFTER UPDATE ON t
            BEGIN
                INSERT INTO log VALUES (OLD.v, NEW.v);
            END;
            INSERT INTO t VALUES (1, 10), (2, 20);
            INSERT INTO src VALUES (1, 15);
            INSERT INTO t VALUES (1, 99) ON CONFLICT(id) DO UPDATE SET v = excluded.v;
            INSERT INTO t VALUES (2, 99) ON CONFLICT(id) DO NOTHING;
            UPDATE t SET v = src.v FROM src WHERE t.id = src.id;
            ",
        )
        .expect("setup");

        assert_eq!(
            exec_query_tsv(&mut db, "SELECT old_v, new_v FROM log;"),
            vec![vec!["10", "99"], vec!["99", "15"]]
        );

        // RAISE outside trigger rejected.
        assert!(db.execute("SELECT RAISE(IGNORE);").is_err());

        // Invalid OLD/NEW usage rejected at DDL time.
        assert!(
            db.execute("CREATE TRIGGER bad_ins BEFORE INSERT ON t BEGIN INSERT INTO log VALUES (OLD.v); END;")
                .is_err()
        );
        assert!(
            db.execute("CREATE TRIGGER bad_del BEFORE DELETE ON t BEGIN INSERT INTO log VALUES (NEW.v); END;")
                .is_err()
        );

        // VACUUM preserves triggers in sqlite_schema.
        db.execute("VACUUM;").expect("vacuum");
        assert_eq!(
            exec_query_tsv(
                &mut db,
                "SELECT type, name, tbl_name FROM sqlite_schema WHERE type = 'trigger';",
            ),
            vec![vec!["trigger", "tr_upd", "t"]]
        );

        // ALTER TABLE RENAME updates trigger tbl_name.
        db.execute("ALTER TABLE t RENAME TO t2;").expect("rename");
        assert_eq!(
            exec_query_tsv(
                &mut db,
                "SELECT type, name, tbl_name FROM sqlite_schema WHERE type = 'trigger';",
            ),
            vec![vec!["trigger", "tr_upd", "t2"]]
        );
        drop(db);

        // Verify external sqlite3 reads trigger schema & integrity.
        assert_integrity_ok_both(&rs_path, mode);
        let tr_rows = run_sqlite3_tsv(
            &rs_path,
            "SELECT type, name, tbl_name FROM sqlite_schema WHERE type = 'trigger';",
        )
        .expect("sqlite3 schema");
        assert_eq!(tr_rows, vec![vec!["trigger", "tr_upd", "t2"]]);

        // DROP TABLE automatically drops attached triggers.
        let mut db = open_db(&rs_path, mode);
        db.execute("DROP TABLE t2;").expect("drop table");
        assert_eq!(
            exec_query_tsv(
                &mut db,
                "SELECT name FROM sqlite_schema WHERE type = 'trigger';",
            ),
            Vec::<Vec<String>>::new()
        );
        drop(db);
        assert_integrity_ok_both(&rs_path, mode);
    }
}
