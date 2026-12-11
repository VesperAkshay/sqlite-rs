//! Differential and regression tests for `N6.1-B` (`PatchRanges` promotion,
//! unequal-length in-place `UPDATE`, `O(1)` LRU, and large-transaction `> 64` dirty pages).

#![allow(missing_docs)]

mod common;

use std::process::Command;

use sqlite_core::{Database, EngineError, ExecutionResult, Value};
use sqlite_storage::PageSize;

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("sqlite_rs_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn assert_sqlite3_integrity_ok(db_path: &std::path::Path) {
    let bin = common::resolve_sqlite3_bin();
    let out = Command::new(&bin)
        .arg(db_path)
        .arg("-batch")
        .arg("-noheader")
        .arg("PRAGMA integrity_check;")
        .output()
        .expect("sqlite3 binary should run");
    assert!(
        out.status.success(),
        "sqlite3 integrity_check failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    assert_eq!(stdout, "ok", "integrity_check mismatch: {stdout}");
}

#[test]
fn patch_ranges_unequal_update_and_delete_statement_undo_in_both_modes() {
    for mode in ["DELETE", "WAL"] {
        let dir = temp_dir(&format!("n61b_patch_{mode}"));
        let db_path = dir.join("test.db");
        let ps = PageSize::new(4096).expect("ps");
        let mut db = Database::open_or_create(&db_path, ps).expect("open");
        db.execute(&format!("PRAGMA journal_mode = {mode};"))
            .expect("journal_mode");
        db.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, s TEXT, v INTEGER CHECK(v > 0));",
        )
        .expect("create");

        // Seed rows across clean pages (committed before the test transaction).
        db.transaction(|tx| -> Result<(), EngineError> {
            for i in 1..=40_i64 {
                tx.execute(&format!(
                    "INSERT INTO t VALUES ({i}, {i}, '{}', {i});",
                    "a".repeat(20)
                ))?;
            }
            Ok(())
        })
        .expect("seed");

        // Reopen so all pages start clean in PageCache.
        drop(db);
        let mut db = Database::open_or_create(&db_path, ps).expect("reopen");

        db.transaction(|tx| -> Result<(), EngineError> {
            // 1. Shrinking UPDATE with diff < 4 (1-3 bytes -> fragmented free bytes, repeated to exercise cap)
            for i in 1..=25_i64 {
                tx.execute(&format!(
                    "UPDATE t SET s = '{}' WHERE id = {i};",
                    "b".repeat(18)
                ))?;
            }
            // 2. Shrinking UPDATE with diff >= 4 (freeblock creation + coalescing)
            tx.execute("UPDATE t SET s = 'tiny' WHERE id = 26;")?;
            tx.execute("UPDATE t SET s = 'z' WHERE id = 27;")?;
            // 3. Growing UPDATE into contiguous unallocated space
            tx.execute(&format!(
                "UPDATE t SET s = '{}' WHERE id = 28;",
                "g".repeat(120)
            ))?;
            // 4. Delete
            tx.execute("DELETE FROM t WHERE id = 29;")?;

            // 5. Rolled-back UPSERT failing on CHECK after mutating clean/dirty pages
            let err = tx.execute(
                "INSERT INTO t VALUES (100, 100, 'ok', 1), (101, 1, 'bad', -5)
                 ON CONFLICT(u) DO UPDATE SET v = excluded.v, s = excluded.s;",
            );
            assert!(err.is_err(), "CHECK failure must trigger statement_undo");
            Ok(())
        })
        .expect("tx commit");

        let count: i64 = db
            .query_row("SELECT COUNT(*) FROM t;", (), |r| r.get(0))
            .expect("count");
        assert_eq!(count, 39);

        let s1: String = db
            .query_row("SELECT s FROM t WHERE id = 1;", (), |r| r.get(0))
            .expect("s1");
        assert_eq!(s1, "b".repeat(18));

        let s28: String = db
            .query_row("SELECT s FROM t WHERE id = 28;", (), |r| r.get(0))
            .expect("s28");
        assert_eq!(s28, "g".repeat(120));

        // Verify UPSERT rollback left row 1 intact and row 100 absent.
        let r100: i64 = db
            .query_row("SELECT COUNT(*) FROM t WHERE id = 100;", (), |r| r.get(0))
            .expect("r100");
        assert_eq!(r100, 0);

        if mode == "WAL" {
            db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("checkpoint");
        }
        drop(db);
        assert_sqlite3_integrity_ok(&db_path);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn large_transaction_over_200_dirty_pages_commit_and_rollback() {
    for mode in ["DELETE", "WAL"] {
        let dir = temp_dir(&format!("n61b_large_{mode}"));
        let db_path = dir.join("large.db");
        let ps = PageSize::new(4096).expect("ps");
        // Default cache_capacity is 64; 300 rows * ~3500 bytes ~= 1.05 MB (> 250 distinct pages).
        let mut db = Database::open_or_create(&db_path, ps).expect("open");
        db.execute(&format!("PRAGMA journal_mode = {mode};"))
            .expect("journal_mode");
        db.execute("CREATE TABLE big(id INTEGER PRIMARY KEY, payload TEXT);")
            .expect("create");
        db.execute("INSERT INTO big VALUES (0, 'seed');")
            .expect("seed");

        // 1. Roll back a > 200-page transaction and verify zero leaked rows.
        let payload = "x".repeat(3500);
        let rb: Result<(), EngineError> = db.transaction(|tx| {
            let mut stmt = tx.prepare("INSERT INTO big VALUES (?1, ?2);")?;
            for i in 1..=260_i64 {
                stmt.bind(1, i)?;
                stmt.bind(2, payload.as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Err(EngineError::Execution("intentional rollback".to_owned()))
        });
        assert!(rb.is_err());

        let count_after_rb: i64 = db
            .query_row("SELECT COUNT(*) FROM big;", (), |r| r.get(0))
            .expect("count after rb");
        assert_eq!(count_after_rb, 1, "rollback must leave only seed row");

        // 2. Commit a > 200-page transaction and verify integrity & contents.
        db.transaction(|tx| -> Result<(), EngineError> {
            let mut stmt = tx.prepare("INSERT INTO big VALUES (?1, ?2);")?;
            for i in 1..=260_i64 {
                stmt.bind(1, i)?;
                stmt.bind(2, payload.as_str())?;
                tx.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .expect("large tx commit");

        let ExecutionResult::Query(q) = db
            .execute("SELECT COUNT(*), SUM(length(payload)) FROM big WHERE id >= 1;")
            .expect("verify")
            .remove(0)
        else {
            panic!("expected query");
        };
        assert_eq!(
            q.rows[0],
            vec![Value::Integer(260), Value::Integer(260 * 3500)]
        );

        if mode == "WAL" {
            db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("checkpoint");
        }
        drop(db);
        assert_sqlite3_integrity_ok(&db_path);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
