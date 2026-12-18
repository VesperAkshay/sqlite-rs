//! Regression tests for Pass 1 (B3, #8, #9).

mod common;

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use sqlite_core::{Database, PageSize, Value};

fn temp_db_path(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_pass1_{label}_{}_{}.db",
        std::process::id(),
        nanos
    ))
}

fn cleanup(db_path: &Path) {
    let _ = std::fs::remove_file(db_path);
    let _ = std::fs::remove_file(sqlite_journal::journal_path_for(db_path));
    let mut wal = db_path.as_os_str().to_os_string();
    wal.push("-wal");
    let _ = std::fs::remove_file(wal);
}

#[test]
fn b3_rejects_utf16_databases_without_modifying_disk_and_pragma_encoding() {
    let db_path = temp_db_path("b3_encoding");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        let enc = db.query("PRAGMA encoding;").unwrap().rows;
        assert_eq!(enc, vec![vec![Value::Text("UTF-8".to_owned())]]);
        db.execute("PRAGMA encoding = 'UTF-8';").unwrap();
        assert!(db.execute("PRAGMA encoding = 'UTF-16';").is_err());
        assert!(db.execute("PRAGMA encoding = 'UTF-16le';").is_err());
        assert!(db.execute("PRAGMA encoding = 'UTF-16be';").is_err());
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
        db.execute("INSERT INTO t VALUES (1, 'hello');").unwrap();
    }

    let original_bytes = std::fs::read(&db_path).unwrap();
    for (enc_code, label) in [(2_u32, "UTF-16le"), (3_u32, "UTF-16be")] {
        let mut bad_bytes = original_bytes.clone();
        bad_bytes[56..60].copy_from_slice(&enc_code.to_be_bytes());
        std::fs::write(&db_path, &bad_bytes).unwrap();

        let Err(err_rw) = Database::open(&db_path) else {
            panic!("expected rw open to fail for {label}");
        };
        assert!(
            err_rw.to_string().contains(label) || err_rw.to_string().contains("UTF-8"),
            "unexpected error for {label} rw open: {err_rw}"
        );
        let Err(read_only_err) = Database::open_read_only(&db_path) else {
            panic!("expected ro open to fail for {label}");
        };
        assert!(
            read_only_err.to_string().contains(label)
                || read_only_err.to_string().contains("UTF-8"),
            "unexpected error for {label} ro open: {read_only_err}"
        );

        let after_bytes = std::fs::read(&db_path).unwrap();
        assert_eq!(
            after_bytes, bad_bytes,
            "rejected {label} database must not be modified on disk"
        );
    }

    cleanup(&db_path);
}

#[test]
fn issue8_single_statement_dirty_spill_exceeding_2x_max_dirty_pages_delete_and_wal() {
    for mode in ["DELETE", "WAL"] {
        let db_path = temp_db_path(&format!("issue8_{mode}"));
        cleanup(&db_path);

        let max_dirty = 64_usize;
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.set_max_dirty_pages(max_dirty);
        db.execute(&format!("PRAGMA journal_mode = {mode};"))
            .unwrap();
        db.execute("CREATE TABLE src (id INTEGER PRIMARY KEY, payload TEXT);")
            .unwrap();
        db.execute("CREATE TABLE dst (id INTEGER PRIMARY KEY, payload TEXT);")
            .unwrap();
        db.execute("CREATE INDEX idx_dst_payload ON dst(payload);")
            .unwrap();

        let pad_a = "A".repeat(3000);
        let pad_b = "B".repeat(3000);
        let mut seed_sql = String::from("BEGIN;\n");
        for i in 1..=520_i64 {
            let _ = writeln!(seed_sql, "INSERT INTO src VALUES ({i}, '{i:04}_{pad_a}');");
        }
        seed_sql.push_str("COMMIT;");
        db.execute(&seed_sql).unwrap();

        // Single statement INSERT ... SELECT dirtying > 2x max_dirty_pages.
        db.execute("INSERT INTO dst SELECT id, payload FROM src;")
            .unwrap();
        let insert_spilled = db.last_dirty_page_spill_stats().dirty_pages_spilled;
        assert!(
            insert_spilled > 0,
            "{mode}: expected dirty spill on bulk INSERT ... SELECT, got 0"
        );

        // Single statement UPDATE dirtying > 2x max_dirty_pages.
        db.execute(&format!(
            "UPDATE dst SET payload = '{pad_b}' || CAST(id AS TEXT);"
        ))
        .unwrap();
        let update_spilled = db.last_dirty_page_spill_stats().dirty_pages_spilled;
        assert!(
            update_spilled > 0,
            "{mode}: expected dirty spill on bulk UPDATE, got 0"
        );

        let count = db.query("SELECT COUNT(*) FROM dst;").unwrap().rows;
        assert_eq!(count, vec![vec![Value::Integer(520)]]);
        let integrity = db.query("PRAGMA integrity_check;").unwrap().rows;
        assert_eq!(integrity, vec![vec![Value::Text("ok".to_owned())]]);

        drop(db);
        cleanup(&db_path);
    }
}

fn assert_external_integrity_ok(db_path: &Path) {
    let sqlite_bin = common::resolve_sqlite3_bin();
    if Command::new(&sqlite_bin)
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        let out = Command::new(&sqlite_bin)
            .arg(db_path)
            .arg("PRAGMA integrity_check;")
            .output()
            .unwrap();
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "ok");
    } else if Command::new("python3")
        .args(["-c", "import sqlite3"])
        .output()
        .is_ok_and(|o| o.status.success())
    {
        let out = Command::new("python3")
            .args([
                "-c",
                "import sqlite3, sys; c = sqlite3.connect(sys.argv[1]); print(c.execute('PRAGMA integrity_check;').fetchone()[0])",
            ])
            .arg(db_path)
            .output()
            .unwrap();
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "ok");
    }
}

#[test]
fn issue9_auto_vacuum_drop_index_and_table_shrinks_largest_root_btree_page() {
    for mode in ["FULL", "INCREMENTAL"] {
        let db_path = temp_db_path(&format!("issue9_{mode}"));
        cleanup(&db_path);

        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute(&format!("PRAGMA auto_vacuum = {mode};"))
            .unwrap();
        db.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, val TEXT);")
            .unwrap();
        db.execute("CREATE TABLE t2 (id INTEGER PRIMARY KEY, tag TEXT, val TEXT);")
            .unwrap();
        for i in 1..=30_i64 {
            db.execute(&format!(
                "INSERT INTO t2 VALUES ({i}, 'tag_{i}', '{}');",
                "x".repeat(200)
            ))
            .unwrap();
        }
        db.execute("CREATE INDEX idx_t2_tag ON t2(tag);").unwrap();

        let root_t2 = match db
            .query("SELECT rootpage FROM sqlite_schema WHERE name = 't2';")
            .unwrap()
            .rows[0][0]
        {
            Value::Integer(v) => u32::try_from(v).unwrap(),
            _ => unreachable!(),
        };
        let root_idx = match db
            .query("SELECT rootpage FROM sqlite_schema WHERE name = 'idx_t2_tag';")
            .unwrap()
            .rows[0][0]
        {
            Value::Integer(v) => u32::try_from(v).unwrap(),
            _ => unreachable!(),
        };
        assert!(root_idx > root_t2);

        drop(db);
        let before_bytes = std::fs::read(&db_path).unwrap();
        let largest_before = u32::from_be_bytes([
            before_bytes[52],
            before_bytes[53],
            before_bytes[54],
            before_bytes[55],
        ]);
        assert_eq!(largest_before, root_idx);

        let mut db = Database::open(&db_path).unwrap();
        db.execute("DROP INDEX idx_t2_tag;").unwrap();
        if mode == "INCREMENTAL" {
            db.execute("PRAGMA incremental_vacuum;").unwrap();
        }
        let integrity = db.query("PRAGMA integrity_check;").unwrap().rows;
        assert_eq!(integrity, vec![vec![Value::Text("ok".to_owned())]]);
        drop(db);

        let after_drop_idx = std::fs::read(&db_path).unwrap();
        let largest_after_idx = u32::from_be_bytes([
            after_drop_idx[52],
            after_drop_idx[53],
            after_drop_idx[54],
            after_drop_idx[55],
        ]);
        assert_eq!(largest_after_idx, root_t2);

        assert_external_integrity_ok(&db_path);

        // Dropping all remaining tables keeps largest_root_btree_page == 1 (auto_vacuum stays enabled).
        let mut db = Database::open(&db_path).unwrap();
        db.execute("DROP TABLE t2;").unwrap();
        db.execute("DROP TABLE t1;").unwrap();
        let integrity = db.query("PRAGMA integrity_check;").unwrap().rows;
        assert_eq!(integrity, vec![vec![Value::Text("ok".to_owned())]]);
        drop(db);

        let after_drop_all = std::fs::read(&db_path).unwrap();
        let largest_after_all = u32::from_be_bytes([
            after_drop_all[52],
            after_drop_all[53],
            after_drop_all[54],
            after_drop_all[55],
        ]);
        assert_eq!(largest_after_all, 1);

        cleanup(&db_path);
    }
}
