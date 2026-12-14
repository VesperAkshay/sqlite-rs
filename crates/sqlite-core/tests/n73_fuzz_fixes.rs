//! Milestone N7.3 regression tests (pre-fuzzing Format 3 fixes & fuzz-discovered issues).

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

fn open_db(path: &Path, mode: Mode) -> Database<DatabaseFile, FileJournalStore> {
    let mut db =
        Database::open_or_create(path, PageSize::new(4096).expect("page size")).expect("open db");
    let pragma = match mode {
        Mode::Delete => "PRAGMA journal_mode = DELETE;",
        Mode::Wal => "PRAGMA journal_mode = WAL;",
    };
    db.execute(pragma).expect("set journal mode");
    db
}

fn run_sqlite3_tsv(db_path: &Path, sql: &str) -> Vec<Vec<String>> {
    let bin = common::resolve_sqlite3_bin();
    let out = Command::new(&bin)
        .arg("-batch")
        .arg("-noheader")
        .arg("-separator")
        .arg("\t")
        .arg("-nullvalue")
        .arg("<NULL>")
        .arg(db_path)
        .arg(sql)
        .output()
        .expect("run sqlite3");
    assert!(
        out.status.success(),
        "sqlite3 failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| l.split('\t').map(str::to_owned).collect())
        .collect()
}

fn exec_query_tsv(
    db: &mut Database<DatabaseFile, FileJournalStore>,
    sql: &str,
) -> Vec<Vec<String>> {
    let results = db.execute(sql).expect("execute sql");
    for res in results.into_iter().rev() {
        if let ExecutionResult::Query(QueryResult { rows, .. }) = res {
            return rows
                .into_iter()
                .map(|r| {
                    r.iter()
                        .map(|v| match v {
                            Value::Null => "<NULL>".to_owned(),
                            Value::Integer(i) => i.to_string(),
                            Value::Real(f) => format!("{f}"),
                            Value::Text(s) => s.clone(),
                            Value::Blob(b) => format!("BLOB({})", b.len()),
                        })
                        .collect()
                })
                .collect();
        }
    }
    Vec::new()
}

#[test]
fn integer_primary_key_autoincrement_creates_no_autoindex_format3_interop() {
    for mode in [Mode::Delete, Mode::Wal] {
        let dir = TempDir::new("n73_autoinc");
        let db_path = dir.path("autoinc.db");
        let mut db = open_db(&db_path, mode);
        db.execute(
            "
            CREATE TABLE items(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT);
            CREATE TABLE audit(seq INTEGER PRIMARY KEY AUTOINCREMENT, tag TEXT, item_id INT);
            CREATE TRIGGER tr_items_ai AFTER INSERT ON items
            BEGIN
                INSERT INTO audit(tag, item_id) VALUES ('ins', NEW.id);
            END;
            INSERT INTO items(name) VALUES ('a'), ('b');
            ",
        )
        .expect("setup autoincrement");

        // Must NOT emit sqlite_autoindex_* for INTEGER PRIMARY KEY AUTOINCREMENT.
        assert_eq!(
            exec_query_tsv(
                &mut db,
                "SELECT name FROM sqlite_schema WHERE type = 'index' AND name LIKE 'sqlite_autoindex_%';",
            ),
            Vec::<Vec<String>>::new()
        );
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT id, name FROM items ORDER BY id;"),
            vec![vec!["1", "a"], vec!["2", "b"]]
        );
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT seq, tag, item_id FROM audit ORDER BY seq;"),
            vec![vec!["1", "ins", "1"], vec!["2", "ins", "2"]]
        );
        assert_eq!(
            exec_query_tsv(&mut db, "PRAGMA integrity_check;"),
            vec![vec!["ok"]]
        );
        drop(db);

        // External sqlite3.exe must read the file cleanly with zero orphan autoindex errors.
        assert_eq!(
            run_sqlite3_tsv(&db_path, "PRAGMA integrity_check;"),
            vec![vec!["ok"]]
        );
        assert_eq!(
            run_sqlite3_tsv(
                &db_path,
                "SELECT name FROM sqlite_schema WHERE type = 'index' AND name LIKE 'sqlite_autoindex_%';",
            ),
            Vec::<Vec<String>>::new()
        );
        assert_eq!(
            run_sqlite3_tsv(
                &db_path,
                "SELECT seq, tag, item_id FROM audit ORDER BY seq;"
            ),
            vec![vec!["1", "ins", "1"], vec!["2", "ins", "2"]]
        );
    }
}

#[test]
fn alter_rename_column_rewrites_generated_expr_and_trigger_sql() {
    for mode in [Mode::Delete, Mode::Wal] {
        let dir = TempDir::new("n73_rename_gen_trig");
        let db_path = dir.path("rename.db");
        let mut db = open_db(&db_path, mode);
        db.execute(
            "
            CREATE TABLE t_1 (
                id INTEGER PRIMARY KEY,
                code INT NOT NULL DEFAULT -7,
                label TEXT DEFAULT 'init',
                code_dbl INT GENERATED ALWAYS AS (COALESCE(code, 0) * 2) VIRTUAL,
                CHECK (code IS NULL OR code >= -1000000)
            );
            CREATE TRIGGER tr_3 BEFORE UPDATE OF code ON t_1
            WHEN NEW.code = -54321
            BEGIN
                SELECT RAISE(ABORT, 'sim trigger abort');
            END;
            ALTER TABLE t_1 RENAME TO t_4;
            ALTER TABLE t_4 RENAME COLUMN code TO c_5;
            INSERT INTO t_4 (id, c_5, label) VALUES (5, 11, 'ok');
            VACUUM;
            ",
        )
        .expect("rename + insert + vacuum");

        assert_eq!(
            exec_query_tsv(&mut db, "SELECT id, c_5, code_dbl FROM t_4;"),
            vec![vec!["5", "11", "22"]]
        );
        // Trigger must still fire after RENAME TABLE + RENAME COLUMN.
        let err = db
            .execute("UPDATE t_4 SET c_5 = -54321 WHERE id = 5;")
            .unwrap_err();
        assert!(
            err.to_string().contains("sim trigger abort"),
            "unexpected err: {err}"
        );
        assert_eq!(
            exec_query_tsv(&mut db, "PRAGMA integrity_check;"),
            vec![vec!["ok"]]
        );
        drop(db);
        assert_eq!(
            run_sqlite3_tsv(&db_path, "PRAGMA integrity_check;"),
            vec![vec!["ok"]]
        );
        assert_eq!(
            run_sqlite3_tsv(&db_path, "SELECT id, c_5, code_dbl FROM t_4;"),
            vec![vec!["5", "11", "22"]]
        );
    }
}

#[test]
fn window_order_by_ordinal_and_limit_sort_virtual_generated() {
    for mode in [Mode::Delete, Mode::Wal] {
        let dir = TempDir::new("n73_win_ord_vgen");
        let db_path = dir.path("win.db");
        let mut db = open_db(&db_path, mode);
        db.execute(
            "
            CREATE TABLE t(
                id INTEGER PRIMARY KEY,
                code INT NOT NULL DEFAULT 42,
                label TEXT DEFAULT 'init',
                score REAL DEFAULT 1.5,
                code_dbl INT GENERATED ALWAYS AS (COALESCE(code, 0) * 2) VIRTUAL
            );
            INSERT INTO t(id, code, label) VALUES (1, 42, 'init'), (2, 100, 'b'), (3, 200, 'a');
            ",
        )
        .expect("setup");

        // Regression: LIMIT + Sort fast path must materialize VIRTUAL generated columns.
        assert_eq!(
            exec_query_tsv(
                &mut db,
                "SELECT id, LOWER(label), code, code_dbl FROM t WHERE LOWER(label) = 'init' ORDER BY LOWER(label) ASC NULLS LAST, id ASC LIMIT 10;",
            ),
            vec![vec!["1", "init", "42", "84"]]
        );
        // Regression: LIMIT + Projection fast path must materialize VIRTUAL generated columns.
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT id, code_dbl FROM t WHERE id = 1 LIMIT 1;",),
            vec![vec!["1", "84"]]
        );
        // Regression: Window + GROUP BY ORDER BY ordinal (`3 ASC`) must sort by projected RANK().
        assert_eq!(
            exec_query_tsv(
                &mut db,
                "SELECT label, SUM(code), RANK() OVER (ORDER BY SUM(code) DESC NULLS LAST, label ASC) FROM t GROUP BY label ORDER BY 3 ASC, label ASC LIMIT 10;",
            ),
            vec![
                vec!["a", "200", "1"],
                vec!["b", "100", "2"],
                vec!["init", "42", "3"],
            ]
        );
        drop(db);
        assert_eq!(
            run_sqlite3_tsv(&db_path, "PRAGMA integrity_check;"),
            vec![vec!["ok"]]
        );
    }
}

#[test]
fn upsert_do_update_preserves_columns_after_virtual_generated() {
    for mode in [Mode::Delete, Mode::Wal] {
        let dir = TempDir::new("n73_upsert_vgen");
        let db_path = dir.path("upsert.db");
        let mut db = open_db(&db_path, mode);
        db.execute(
            "
            CREATE TABLE t(
                id INTEGER PRIMARY KEY,
                code INT,
                label TEXT,
                code_dbl INT GENERATED ALWAYS AS (COALESCE(code, 0) * 2) VIRTUAL
            );
            ALTER TABLE t ADD COLUMN c_after_1 INT DEFAULT -99;
            ALTER TABLE t ADD COLUMN c_after_2 REAL DEFAULT 3.25;
            INSERT INTO t(id, code, label, c_after_1, c_after_2) VALUES (1, 10, 'init', 2330, -943.75);
            INSERT INTO t(id, code, label) VALUES (1, 20, 'upd')
                ON CONFLICT(id) DO UPDATE SET label = UPPER(excluded.label);
            ",
        )
        .expect("upsert with virtual col + added cols");
        assert_eq!(
            exec_query_tsv(
                &mut db,
                "SELECT id, code, label, code_dbl, c_after_1, c_after_2 FROM t;",
            ),
            vec![vec!["1", "10", "UPD", "20", "2330", "-943.75"]]
        );
        drop(db);
        assert_eq!(
            run_sqlite3_tsv(&db_path, "PRAGMA integrity_check;"),
            vec![vec!["ok"]]
        );
    }
}

#[test]
fn alter_rename_column_rewrites_expression_index() {
    for mode in [Mode::Delete, Mode::Wal] {
        let dir = TempDir::new("n73_rename_expr_idx");
        let db_path = dir.path("expr.db");
        let mut db = open_db(&db_path, mode);
        db.execute(
            "
            CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT, code INT);
            CREATE INDEX idx_lower_lbl ON t(LOWER(label));
            INSERT INTO t VALUES (1, 'Alice', 10), (2, 'BOB', 20);
            ALTER TABLE t RENAME COLUMN label TO full_name;
            INSERT INTO t VALUES (3, 'Cara', 30);
            VACUUM;
            ",
        )
        .expect("rename col with expr index");
        assert_eq!(
            exec_query_tsv(
                &mut db,
                "SELECT id, full_name FROM t WHERE LOWER(full_name) = 'cara';",
            ),
            vec![vec!["3", "Cara"]]
        );
        assert_eq!(
            exec_query_tsv(&mut db, "PRAGMA integrity_check;"),
            vec![vec!["ok"]]
        );
        drop(db);
        assert_eq!(
            run_sqlite3_tsv(&db_path, "PRAGMA integrity_check;"),
            vec![vec!["ok"]]
        );
    }
}

#[test]
fn savepoint_rollback_ddl_aba_invalidates_prepared_and_multiway_overflow_split() {
    for mode in [Mode::Delete, Mode::Wal] {
        let dir = TempDir::new("n73_aba_overflow");
        let db_path = dir.path("aba.db");
        let mut db = open_db(&db_path, mode);

        // Regression: ROLLBACK TO SAVEPOINT must bump catalog_generation monotonically so
        // subsequent DDL cannot ABA-collide with a PreparedStatement's compiled_generation.
        db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, code INT);")
            .expect("create");
        let mut ps = db
            .prepare("SELECT id, code FROM t ORDER BY id;")
            .expect("prepare");
        db.execute(
            "
            BEGIN;
            SAVEPOINT sp1;
            ALTER TABLE t RENAME COLUMN code TO c2;
            ROLLBACK TO SAVEPOINT sp1;
            ALTER TABLE t RENAME TO t2;
            COMMIT;
            ",
        )
        .expect("savepoint rollback + rename");
        assert!(
            db.query_prepared(&mut ps).is_err(),
            "stale prepared statement on renamed table must fail after savepoint rollback ABA"
        );

        // Regression: lazy trigger column validation matches SQLite 3.54.1.
        db.execute(
            "CREATE TRIGGER tr_lazy BEFORE INSERT ON t2 WHEN NEW.no_such_col = 1 BEGIN SELECT RAISE(IGNORE); END;",
        )
        .expect("lazy trigger DDL matches sqlite3");

        // Regression: 3+ large overflow-head cells split multiway cleanly instead of PageFull.
        let big_a = "a".repeat(6658);
        let big_b = "b".repeat(6658);
        let big_c = "c".repeat(6658);
        db.execute(&format!(
            "
            CREATE TABLE ov(id INTEGER PRIMARY KEY, txt TEXT);
            INSERT INTO ov VALUES (1, '{big_a}'), (2, '{big_b}'), (3, '{big_c}');
            "
        ))
        .expect("multiway overflow split");
        assert_eq!(
            exec_query_tsv(&mut db, "SELECT id, LENGTH(txt) FROM ov ORDER BY id;"),
            vec![vec!["1", "6658"], vec!["2", "6658"], vec!["3", "6658"],]
        );
        assert_eq!(
            exec_query_tsv(&mut db, "PRAGMA integrity_check;"),
            vec![vec!["ok"]]
        );
        drop(db);
        assert_eq!(
            run_sqlite3_tsv(&db_path, "PRAGMA integrity_check;"),
            vec![vec!["ok"]]
        );
    }
}
