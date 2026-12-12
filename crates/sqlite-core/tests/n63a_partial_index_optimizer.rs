#![allow(missing_docs)]

mod common;

use std::process::Command;

use sqlite_core::{Database, EngineError, ExecutionResult, OpenOptions, Value};
use sqlite_storage::PageSize;
use sqlite_types::ErrorCode;

fn temp_db_path(name: &str) -> std::path::PathBuf {
    let mut path = std::env::temp_dir();
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    path.push(format!("sqlite_rs_n63a_{name}_{pid}_{nanos}.db"));
    path
}

fn cleanup_db(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db-journal"));
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
    let _ = std::fs::remove_file(path.with_extension("db-wal-lck"));
}

fn format_rs_value(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => {
            if f.fract() == 0.0 && f.is_finite() {
                format!("{f:.1}")
            } else {
                format!("{f}")
            }
        }
        Value::Text(s) => s.clone(),
        Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
    }
}

fn run_sqlite3_script(db_path: &std::path::Path, stmts: &[&str]) -> Result<String, String> {
    let bin = common::resolve_sqlite3_bin();
    let mut cmd = Command::new(&bin);
    cmd.arg(db_path);
    for s in stmts {
        cmd.arg(s);
    }
    let output = cmd.output().expect("spawn sqlite3");
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout)
            .replace("\r\n", "\n")
            .trim()
            .to_owned())
    } else {
        Err(String::from_utf8_lossy(&output.stderr)
            .replace("\r\n", "\n")
            .trim()
            .to_owned())
    }
}

fn run_rs_last_query<
    S: sqlite_storage::LockableStore + sqlite_storage::WritablePageStore,
    J: sqlite_journal::JournalStore,
>(
    db: &mut Database<S, J>,
    sql: &str,
) -> Result<String, String> {
    let results = db.execute(sql).map_err(|e| e.to_string())?;
    for res in results.into_iter().rev() {
        if let ExecutionResult::Query(q) = res {
            let lines: Vec<String> = q
                .rows
                .into_iter()
                .map(|r| r.iter().map(format_rs_value).collect::<Vec<_>>().join("|"))
                .collect();
            return Ok(lines.join("\n"));
        }
    }
    Ok(String::new())
}

fn explain_text<
    S: sqlite_storage::LockableStore + sqlite_storage::WritablePageStore,
    J: sqlite_journal::JournalStore,
>(
    db: &mut Database<S, J>,
    sql: &str,
) -> String {
    run_rs_last_query(db, &format!("EXPLAIN QUERY PLAN {sql}")).unwrap()
}

#[test]
fn partial_indexes_dml_upsert_vacuum_and_interop_delete_and_wal() {
    for journal_mode in ["DELETE", "WAL"] {
        let rs_path = temp_db_path(&format!("partial_{journal_mode}_rs"));
        let c_path = temp_db_path(&format!("partial_{journal_mode}_c"));
        cleanup_db(&rs_path);
        cleanup_db(&c_path);

        let mut rs_db = Database::create(&rs_path, PageSize::new(4096).unwrap()).unwrap();
        let setup = [
            &format!("PRAGMA journal_mode = {journal_mode};"),
            "CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT, active INT, val INT);",
            "INSERT INTO items VALUES (1, 'dup', 0, 10), (2, 'dup', 0, 20), (3, 'a', 1, 30);",
            "CREATE UNIQUE INDEX idx_active_code ON items(code) WHERE active = 1;",
            "CREATE INDEX idx_val_notnull ON items(val) WHERE val IS NOT NULL;",
            // Duplicate code allowed when active = 0
            "INSERT INTO items VALUES (4, 'dup', 0, NULL);",
            // Update transitions: false->false, false->true, true->true, true->false
            "UPDATE items SET val = 25 WHERE id = 2;",
            "UPDATE items SET active = 1, code = 'b' WHERE id = 2;",
            "UPDATE items SET code = 'b2' WHERE id = 2;",
            "UPDATE items SET active = 0 WHERE id = 3;",
            // Now 'a' is free for active = 1
            "INSERT INTO items VALUES (5, 'a', 1, 50);",
            // ON CONFLICT (code) WHERE active = 1 targets partial UNIQUE index
            "INSERT INTO items VALUES (6, 'a', 1, 99) ON CONFLICT(code) WHERE active = 1 DO UPDATE SET val = excluded.val + items.val;",
            "DELETE FROM items WHERE id = 4;",
        ];

        for s in setup {
            rs_db.execute(s).unwrap();
        }
        let _ = run_sqlite3_script(&c_path, &setup).unwrap();

        // Duplicate active = 1 must fail
        assert!(
            rs_db
                .execute("INSERT INTO items VALUES (7, 'a', 1, 1);")
                .is_err()
        );
        // ON CONFLICT (code) without WHERE must NOT match partial index
        assert!(
            rs_db
                .execute("INSERT INTO items VALUES (7, 'a', 1, 1) ON CONFLICT(code) DO NOTHING;")
                .is_err()
        );
        // Parameter/subquery in partial index WHERE must fail
        assert!(
            rs_db
                .execute("CREATE INDEX bad_p1 ON items(code) WHERE active = ?1;")
                .is_err()
        );

        let verify_q = "SELECT id, code, active, val FROM items ORDER BY id;";
        let rs_out = run_rs_last_query(&mut rs_db, verify_q).unwrap();
        let c_out = run_sqlite3_script(&c_path, &[verify_q]).unwrap();
        assert_eq!(rs_out, c_out, "mode={journal_mode} partial index mismatch");

        // Planner implication checks
        let eqp_implied = explain_text(
            &mut rs_db,
            "SELECT id FROM items WHERE active = 1 AND code = 'a';",
        );
        assert!(
            eqp_implied.contains("idx_active_code"),
            "expected partial index idx_active_code, got: {eqp_implied}"
        );

        let eqp_is_notnull_implied =
            explain_text(&mut rs_db, "SELECT id FROM items WHERE val = 25;");
        assert!(
            eqp_is_notnull_implied.contains("idx_val_notnull"),
            "expected IS NOT NULL implication to use idx_val_notnull, got: {eqp_is_notnull_implied}"
        );

        let eqp_not_implied = explain_text(&mut rs_db, "SELECT id FROM items WHERE code = 'a';");
        assert!(
            !eqp_not_implied.contains("idx_active_code"),
            "partial index must NOT be used when WHERE does not imply predicate: {eqp_not_implied}"
        );

        let eqp_count = explain_text(&mut rs_db, "SELECT COUNT(*) FROM items;");
        assert!(
            !eqp_count.contains("idx_active_code") && !eqp_count.contains("idx_val_notnull"),
            "partial index must NOT be used for unfiltered COUNT(*): {eqp_count}"
        );

        // VACUUM and ALTER TABLE RENAME TO preserve partial indexes
        rs_db.execute("VACUUM;").unwrap();
        rs_db
            .execute("ALTER TABLE items RENAME TO items_v2;")
            .unwrap();
        assert_eq!(
            run_rs_last_query(&mut rs_db, "PRAGMA integrity_check;").unwrap(),
            "ok"
        );
        drop(rs_db);

        let c_integrity = run_sqlite3_script(
            &rs_path,
            &["PRAGMA integrity_check; SELECT id, code FROM items_v2 WHERE active = 1 AND code = 'a';"],
        )
        .unwrap();
        assert_eq!(c_integrity, "ok\n5|a");

        cleanup_db(&rs_path);
        cleanup_db(&c_path);
    }
}

#[test]
fn optimizer_rowid_scan_analyze_dp_joins_and_hash_vs_index_crossover() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE t_small(id INTEGER PRIMARY KEY, k INT);
         CREATE TABLE t_med(id INTEGER PRIMARY KEY, k INT, m INT);
         CREATE TABLE t_big(id INTEGER PRIMARY KEY, m INT, b INT);
         CREATE TABLE t_left(id INTEGER PRIMARY KEY, b INT);
         CREATE INDEX idx_med_k ON t_med(k);
         CREATE INDEX idx_med_m ON t_med(m);
         CREATE INDEX idx_big_m ON t_big(m);",
    )
    .unwrap();

    for i in 1..=5 {
        db.execute(&format!("INSERT INTO t_small VALUES ({i}, {i});"))
            .unwrap();
    }
    for i in 1..=200 {
        db.execute(&format!(
            "INSERT INTO t_med VALUES ({i}, {}, {i});",
            (i % 5) + 1
        ))
        .unwrap();
    }
    for i in 1..=600 {
        db.execute(&format!(
            "INSERT INTO t_big VALUES ({i}, {}, {});",
            (i % 200) + 1,
            i
        ))
        .unwrap();
    }
    for i in 1..=10 {
        db.execute(&format!("INSERT INTO t_left VALUES ({i}, {i});"))
            .unwrap();
    }
    db.execute("ANALYZE;").unwrap();

    // 1. RowidScan enabled even when ORDER BY is empty.
    let eqp_rowid = explain_text(&mut db, "SELECT b FROM t_big WHERE id BETWEEN 10 AND 20;");
    assert!(
        eqp_rowid.contains("USING INTEGER PRIMARY KEY"),
        "expected RowidScan without ORDER BY, got: {eqp_rowid}"
    );

    // 2. Bounded DP join ordering on 3 INNER tables + LEFT JOIN barrier:
    // t_small (5 rows) should lead before t_med (200) and t_big (600), and t_left stays last.
    let eqp_dp = explain_text(
        &mut db,
        "SELECT t_small.id, t_left.id \
         FROM t_big \
         JOIN t_med ON t_big.m = t_med.m \
         JOIN t_small ON t_med.k = t_small.k \
         LEFT JOIN t_left ON t_big.b = t_left.b;",
    );
    let pos_small = eqp_dp.find("t_small").unwrap();
    let pos_big = eqp_dp.find("t_big").unwrap();
    let pos_left = eqp_dp.find("t_left").unwrap();
    assert!(
        pos_small < pos_big && pos_big < pos_left,
        "expected DP join to lead with t_small and keep LEFT JOIN t_left last: {eqp_dp}"
    );

    // 3. Cost-based HashJoin vs IndexNestedLoopJoin crossover:
    // Selective small outer (1 row) probing selective t_med(m) (1 row/key) -> IndexNestedLoopJoin
    // Unselective large outer (600 rows) probing unselective t_med(k) (avg 40 rows/key) -> HashJoin
    let eqp_selective = explain_text(
        &mut db,
        "SELECT t_small.id, t_med.id FROM t_small JOIN t_med ON t_small.k = t_med.m WHERE t_small.id = 1;",
    );
    let eqp_unselective = explain_text(
        &mut db,
        "SELECT t_big.id, t_med.id FROM t_big JOIN t_med ON t_big.m = t_med.k;",
    );
    assert!(
        eqp_selective.contains("USING COVERING INDEX idx_med_m"),
        "expected IndexNestedLoopJoin for small outer: {eqp_selective}"
    );
    assert!(
        eqp_unselective.contains("HASH JOIN"),
        "expected HashJoin for large outer + unselective index: {eqp_unselective}"
    );
}

#[test]
fn execution_memory_budgets_enforce_limit_cleanly() {
    let dir_path = temp_db_path("mem_budget");
    cleanup_db(&dir_path);

    {
        let mut db = OpenOptions::new()
            .max_operator_memory(4096)
            .open(&dir_path)
            .unwrap();
        db.execute(
            "CREATE TABLE a(id INT, pad TEXT);
             CREATE TABLE b(id INT, pad TEXT);",
        )
        .unwrap();
        db.transaction(|tx| {
            let pad = "x".repeat(128);
            for i in 1..=80 {
                tx.execute(&format!("INSERT INTO a VALUES ({i}, '{pad}');"))?;
                tx.execute(&format!("INSERT INTO b VALUES ({i}, '{pad}');"))?;
            }
            Ok::<_, EngineError>(())
        })
        .unwrap();

        for sql in [
            "SELECT a.id, b.id FROM a JOIN b ON a.id = b.id;",
            "SELECT id, pad FROM a ORDER BY pad, id DESC;",
            "SELECT id, COUNT(*) FROM a GROUP BY id, pad;",
            "SELECT DISTINCT id, pad FROM a;",
        ] {
            let err = db.execute(sql).unwrap_err();
            assert!(
                matches!(err, EngineError::MemoryLimitExceeded { .. }),
                "expected MemoryLimitExceeded for `{sql}`, got: {err:?}"
            );
            assert_eq!(err.code(), ErrorCode::NoMem);
        }

        // Database remains healthy and succeeds once memory budget is raised.
        db.set_max_operator_memory(1024 * 1024);
        assert_eq!(
            db.query_row("SELECT COUNT(*) FROM a;", (), |r| r.get::<i64>(0))
                .unwrap(),
            80
        );
    }

    cleanup_db(&dir_path);
}
