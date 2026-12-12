//! Differential regression tests for real engine bugs caught by the N6.3-B 50k fuzzing campaign.
#![forbid(unsafe_code)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::{ConstraintKind, Database, EngineError, ExecutionResult, Value};

fn temp_db_path(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_n63b_{label}_{}_{}.db",
        std::process::id(),
        nanos
    ))
}

fn cleanup_db(path: &Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(format!("{}-journal", path.display()));
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    let _ = std::fs::remove_file(format!("{}-wal-lck", path.display()));
}

fn sqlite3_query(db_path: &Path, sql: &str) -> Result<String, String> {
    let sqlite = common::resolve_sqlite3_bin();
    let out = Command::new(&sqlite)
        .arg(db_path)
        .arg("-batch")
        .arg("-noheader")
        .arg(sql)
        .output()
        .expect("run sqlite3");
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout)
            .replace("\r\n", "\n")
            .trim()
            .to_owned())
    } else {
        Err(String::from_utf8_lossy(&out.stderr)
            .replace("\r\n", "\n")
            .trim()
            .to_owned())
    }
}

#[test]
fn reclaim_free_span_gap_le_3_coalescing_integrity() {
    let path = temp_db_path("free_space_coalesce");
    cleanup_db(&path);

    {
        let mut db = Database::open_or_create(&path, sqlite_core::PageSize::new(4096).unwrap())
            .expect("open db");
        // Seed 0x7 repro: ADD COLUMN (grow) + RENAME COLUMN (2-byte shrink -> frag=2) + ADD COLUMN (grow)
        db.execute(
            "CREATE TABLE t_1 (id INTEGER PRIMARY KEY, code INT NOT NULL UNIQUE DEFAULT -7, label TEXT DEFAULT 'init', score REAL DEFAULT 1.5, payload BLOB DEFAULT X'CAFE', CHECK (code IS NULL OR code >= -1000000));
             ALTER TABLE t_1 ADD COLUMN c_2 TEXT DEFAULT 'added';
             ALTER TABLE t_1 ADD COLUMN c_3 INT DEFAULT -99;
             ALTER TABLE t_1 RENAME COLUMN label TO c_8;
             ALTER TABLE t_1 ADD COLUMN c_10 INT NOT NULL DEFAULT -99;",
        )
        .expect("alter sequence succeeds");

        // Seed 0xc repro: unequal UPDATE shrink + DELETE adjacent to freeblock
        db.execute(
            "CREATE TABLE t_5 (id INTEGER PRIMARY KEY, code INT NOT NULL DEFAULT -7, label TEXT DEFAULT 'init', score REAL DEFAULT 1.5, payload BLOB DEFAULT X'CAFE');
             ALTER TABLE t_5 ADD COLUMN c_6 REAL NOT NULL DEFAULT 3.25;
             INSERT INTO t_5 VALUES (22, 72, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', -1.5, X'23EDBE2200', -856.75);
             INSERT INTO t_5 VALUES (23, 1976, 'short', -78.625, X'931CB318778366CDD9E17037B4', 660.5);
             UPDATE t_5 SET payload = X'DE4A15A2EE347947768DEDE5' WHERE id = 23;
             DELETE FROM t_5 WHERE id = 23;",
        )
        .expect("update+delete sequence succeeds");
    }

    assert_eq!(
        sqlite3_query(&path, "PRAGMA integrity_check;").expect("sqlite3 integrity_check"),
        "ok"
    );
    cleanup_db(&path);
}

#[test]
fn partial_index_rename_column_and_index_list_partial_flag() {
    let path = temp_db_path("partial_idx_rename");
    let c_path = temp_db_path("partial_idx_rename_c");
    cleanup_db(&path);
    cleanup_db(&c_path);

    let setup = "
        CREATE TABLE t_1 (id INTEGER PRIMARY KEY, code INT, label TEXT);
        CREATE INDEX idx_full ON t_1(code);
        CREATE INDEX idx_part ON t_1(code ASC) WHERE label IS NOT NULL;
        ALTER TABLE t_1 RENAME COLUMN label TO c_11;
        INSERT INTO t_1 VALUES (1, 10, 'ok'), (2, 20, NULL);
        VACUUM;
    ";

    let mut db = Database::open_or_create(&path, sqlite_core::PageSize::new(4096).unwrap())
        .expect("open db");
    db.execute(setup).expect("setup + vacuum");
    let rs_list = match db
        .execute("PRAGMA index_list(t_1);")
        .unwrap()
        .pop()
        .unwrap()
    {
        ExecutionResult::Query(q) => q.rows,
        other => panic!("expected query, got {other:?}"),
    };
    assert_eq!(rs_list.len(), 2);
    assert_eq!(rs_list[0][1], Value::Text("idx_part".to_owned()));
    assert_eq!(rs_list[0][4], Value::Integer(1));
    assert_eq!(rs_list[1][1], Value::Text("idx_full".to_owned()));
    assert_eq!(rs_list[1][4], Value::Integer(0));
    drop(db);

    sqlite3_query(&c_path, setup).expect("sqlite3 setup");
    let c_out = sqlite3_query(&c_path, "PRAGMA index_list(t_1);").expect("sqlite3 index_list");
    assert_eq!(c_out, "0|idx_part|0|c|1\n1|idx_full|0|c|0");
    assert_eq!(
        sqlite3_query(&path, "PRAGMA integrity_check;").unwrap(),
        "ok"
    );

    cleanup_db(&path);
    cleanup_db(&c_path);
}

#[test]
fn alter_table_rename_table_and_column_with_views() {
    let mut db = Database::open_in_memory().expect("open mem");
    db.execute(
        "CREATE TABLE t_1 (id INTEGER PRIMARY KEY, code INT, label TEXT);
         INSERT INTO t_1 VALUES (1, 10, 'a');
         CREATE VIEW v_1 AS SELECT id, code, label FROM t_1 WHERE code IS NOT NULL;
         ALTER TABLE t_1 RENAME COLUMN label TO lbl;
         ALTER TABLE t_1 RENAME TO t_2;",
    )
    .expect("rename table and column rewrite views");

    let lbl: String = db
        .query_row("SELECT lbl FROM v_1 WHERE id = 1;", (), |r| r.get(0))
        .expect("query rewritten view");
    assert_eq!(lbl, "a");

    // Broken view blocks ALTER TABLE RENAME TO / RENAME COLUMN cleanly.
    db.execute(
        "CREATE TABLE t_bad (id INTEGER PRIMARY KEY, x INT);
         CREATE VIEW v_bad AS SELECT id, missing_col FROM t_bad;",
    )
    .expect("create view with deferred column check");
    assert!(db.execute("ALTER TABLE t_bad RENAME TO t_bad2;").is_err());
    assert!(
        db.execute("ALTER TABLE t_bad RENAME COLUMN x TO y;")
            .is_err()
    );
}

#[test]
fn foreign_key_or_ignore_delete_update_and_cached_insert() {
    let mut db = Database::open_in_memory().expect("open mem");
    db.execute(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE p (id INTEGER PRIMARY KEY);
         CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id), note TEXT);
         INSERT INTO p VALUES (1);
         INSERT INTO c VALUES (10, 1, 'ok');",
    )
    .expect("setup");

    // INSERT OR IGNORE must NOT ignore FOREIGN KEY violations.
    let err = db
        .execute("INSERT OR IGNORE INTO c VALUES (11, 999, 'bad');")
        .expect_err("FK error must not be ignored");
    assert!(matches!(
        err,
        EngineError::Constraint {
            kind: ConstraintKind::ForeignKey,
            ..
        }
    ));

    // Cached insert inside TransactionSession must still enforce foreign_keys = ON.
    db.transaction(|tx| -> Result<(), EngineError> {
        let tx_err = tx
            .execute("INSERT INTO c (id, pid, note) VALUES (12, 999, 'cached_bad');")
            .expect_err("cached insert must enforce FK");
        assert!(matches!(
            tx_err,
            EngineError::Constraint {
                kind: ConstraintKind::ForeignKey,
                ..
            }
        ));
        Ok(())
    })
    .expect("tx");

    // Drop parent while child has no referencing rows (via foreign_keys = OFF), then re-enable.
    db.execute(
        "PRAGMA foreign_keys = OFF;
         DROP TABLE p;
         PRAGMA foreign_keys = ON;",
    )
    .expect("drop parent with FK off");

    // UPDATE touching non-FK column succeeds; UPDATE touching FK column or DELETE fails.
    db.execute("UPDATE c SET note = 'updated' WHERE id = 10;")
        .expect("non-FK UPDATE succeeds without parent");
    assert!(
        db.execute("UPDATE c SET pid = 2 WHERE id = 999;").is_err(),
        "0-row FK-column UPDATE still checks parent existence"
    );
    assert!(
        db.execute("DELETE FROM c WHERE id = 999;").is_err(),
        "0-row DELETE still checks parent existence"
    );

    // ALTER TABLE RENAME COLUMN on an FK child column must refresh in-memory foreign_keys.
    db.execute(
        "CREATE TABLE p2 (id INTEGER PRIMARY KEY);
         CREATE TABLE c2 (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p2(id));
         INSERT INTO p2 VALUES (1);
         INSERT INTO c2 VALUES (1, 1);
         ALTER TABLE c2 RENAME COLUMN pid TO p_ref;
         UPDATE p2 SET id = 1 WHERE id = 1;",
    )
    .expect("renamed FK child column keeps parent updates working");
}

#[test]
fn changes_preserved_on_compile_error_and_last_insert_rowid_on_abort() {
    let path = temp_db_path("counters_parity");
    cleanup_db(&path);

    let mut db = Database::open_or_create(&path, sqlite_core::PageSize::new(4096).unwrap())
        .expect("open db");
    db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, code INT UNIQUE);
         INSERT INTO t VALUES (1, 100);",
    )
    .expect("init");

    // Compile-time error in TransactionSession must preserve changes() == 1.
    db.transaction(|tx| -> Result<(), EngineError> {
        assert!(tx.execute("INSERT INTO no_such_tbl VALUES (1);").is_err());
        let (rid, chg): (i64, i64) = tx
            .query_row("SELECT last_insert_rowid(), changes();", (), |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .expect("counters after compile err");
        assert_eq!((rid, chg), (1, 1));
        Ok(())
    })
    .expect("commit");

    // Multi-row INSERT ... RETURNING * failing UNIQUE on row 2 updates last_insert_rowid() to row 1.
    assert!(
        db.execute("INSERT INTO t VALUES (21, 200), (22, 100) RETURNING *;")
            .is_err()
    );
    let (rid2, chg2): (i64, i64) = db
        .query_row("SELECT last_insert_rowid(), changes();", (), |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .expect("counters after row-2 abort");
    assert_eq!((rid2, chg2), (21, 0));

    cleanup_db(&path);
}

#[test]
fn wal_ddl_rollback_then_vacuum() {
    let path = temp_db_path("wal_ddl_rb_vacuum");
    cleanup_db(&path);

    let mut db = Database::open_or_create(&path, sqlite_core::PageSize::new(4096).unwrap())
        .expect("open db");
    db.execute(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE base (id INTEGER PRIMARY KEY, x INT);
         CREATE INDEX idx_base_x ON base(x);
         INSERT INTO base VALUES (1, 10);",
    )
    .expect("wal init");

    // DDL inside TransactionSession followed by explicit ROLLBACK must not leave stale catalog on VACUUM.
    let _ = db.transaction(|tx| -> Result<(), EngineError> {
        tx.execute("CREATE TABLE temp_ddl (id INTEGER PRIMARY KEY, y TEXT);")?;
        tx.execute("ROLLBACK;")?;
        Ok(())
    });

    db.execute("VACUUM main;")
        .expect("vacuum after ddl rollback");
    assert_eq!(
        db.query_row("PRAGMA integrity_check;", (), |r| r.get::<String>(0))
            .unwrap(),
        "ok"
    );
    cleanup_db(&path);
}

#[test]
fn wal_restart_checkpoint_then_vacuum_and_dml() {
    let path = temp_db_path("wal_restart_vacuum_dml");
    cleanup_db(&path);

    let mut db = Database::open_or_create(&path, sqlite_core::PageSize::new(4096).unwrap())
        .expect("open db");
    db.execute(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE t1 (id INTEGER PRIMARY KEY, code INT UNIQUE, label TEXT);
         INSERT INTO t1 VALUES (1, 10, 'a');
         DROP TABLE t1;
         CREATE TABLE t2 (id INTEGER PRIMARY KEY, code INT UNIQUE, label TEXT);
         PRAGMA wal_checkpoint(RESTART);
         VACUUM main;
         REPLACE INTO t2 VALUES (1, 42, 'ok');
         VACUUM main;",
    )
    .expect("restart checkpoint + vacuum + dml + vacuum");
    assert_eq!(
        db.query_row("PRAGMA integrity_check;", (), |r| r.get::<String>(0))
            .unwrap(),
        "ok"
    );
    cleanup_db(&path);
}
