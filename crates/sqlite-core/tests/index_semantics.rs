//! Milestone N3.4-A end-to-end index B-tree semantics & SQLite 3.55.0 differential test suite.

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, ExecutionResult, PageSize, Value};

type DiskDb = Database<DatabaseFile, FileJournalStore>;

struct TempDirGuard {
    dir: PathBuf,
    db_path: PathBuf,
    oracle_path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_n34a_{label}_{}_{}",
            std::process::id(),
            nanos
        ));
        let _ = std::fs::create_dir_all(&dir);
        Self {
            db_path: dir.join("rs.db"),
            oracle_path: dir.join("oracle.db"),
            dir,
        }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn run_sqlite_cli(db_path: &Path, sql: &str) -> String {
    let sqlite = common::resolve_sqlite3_bin();
    assert!(
        sqlite.is_file(),
        "missing sqlite3 binary at {}",
        sqlite.display()
    );

    let mut cmd = Command::new(&sqlite);
    cmd.arg(db_path).arg(sql);

    #[cfg(windows)]
    {
        let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
        if ucrt64_bin.exists() {
            let current_path = std::env::var_os("PATH").unwrap_or_default();
            let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
            new_path.push(";");
            new_path.push(current_path);
            cmd.env("PATH", new_path);
        }
    }

    let output = cmd.output().expect("sqlite3 binary executes");
    assert!(
        output.status.success(),
        "sqlite3 failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("utf-8 output")
        .replace("\r\n", "\n")
}

fn assert_integrity_ok_both(db: &mut DiskDb, db_path: &Path) {
    let res = db
        .query("PRAGMA integrity_check;")
        .expect("rs integrity_check");
    assert_eq!(res.rows, vec![vec![Value::Text("ok".to_owned())]]);
    let cli_out = run_sqlite_cli(db_path, "PRAGMA integrity_check;");
    assert_eq!(
        cli_out.trim(),
        "ok",
        "external sqlite3 integrity_check failed"
    );
}

fn query_rows(db: &mut DiskDb, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql).expect("query succeeds").rows
}

#[test]
fn int_real_boundary_and_unique_index_parity() {
    let tmp = TempDirGuard::new("int_real");
    let mut db = Database::create(&tmp.db_path, PageSize::new(512).unwrap()).unwrap();

    let setup = "
        CREATE TABLE nums (id INTEGER PRIMARY KEY, v);
        CREATE UNIQUE INDEX idx_nums_v_desc ON nums(v DESC);
        INSERT INTO nums VALUES (1, 9007199254740992);
        INSERT INTO nums VALUES (2, 9007199254740993);
        INSERT INTO nums VALUES (3, -5);
        INSERT INTO nums VALUES (4, -4.5);
        INSERT INTO nums VALUES (5, 0);
        INSERT INTO nums VALUES (6, 1);
        INSERT INTO nums VALUES (7, 1.5);
    ";
    db.execute(setup).unwrap();
    run_sqlite_cli(&tmp.oracle_path, setup);

    // 9007199254740992.0 equals 9007199254740992 -> UNIQUE must reject.
    assert!(
        db.execute("INSERT INTO nums VALUES (8, 9007199254740992.0);")
            .is_err()
    );
    // -0.0 equals 0 -> UNIQUE must reject.
    assert!(db.execute("INSERT INTO nums VALUES (9, -0.0);").is_err());
    // 1.0 equals 1 -> UNIQUE must reject.
    assert!(db.execute("INSERT INTO nums VALUES (10, 1.0);").is_err());

    // Delete 9007199254740992 and re-insert as REAL; update -5 -> -5.5.
    let mut_sql = "
        DELETE FROM nums WHERE id = 1;
        INSERT INTO nums VALUES (11, 9007199254740992.0);
        UPDATE nums SET v = -5.5 WHERE id = 3;
    ";
    db.execute(mut_sql).unwrap();
    run_sqlite_cli(&tmp.oracle_path, mut_sql);

    let rs_ids = query_rows(&mut db, "SELECT id FROM nums ORDER BY v DESC, id ASC;");
    let cli_ids = run_sqlite_cli(
        &tmp.oracle_path,
        "SELECT id FROM nums ORDER BY v DESC, id ASC;",
    );
    let expected: Vec<Vec<Value>> = cli_ids
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| vec![Value::Integer(l.parse::<i64>().unwrap())])
        .collect();
    assert_eq!(rs_ids, expected);
    assert_integrity_ok_both(&mut db, &tmp.db_path);
}

#[test]
fn null_unique_collations_blob_composite_desc_and_rowid_tiebreaker() {
    let tmp = TempDirGuard::new("collations_blob_null");
    let mut db = Database::create(&tmp.db_path, PageSize::new(512).unwrap()).unwrap();

    let ddl = "
        CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            a TEXT COLLATE BINARY,
            b TEXT COLLATE RTRIM,
            c BLOB
        );
        CREATE UNIQUE INDEX idx_u_ab ON items(a COLLATE NOCASE, b COLLATE RTRIM);
        CREATE INDEX idx_bin_desc ON items(a COLLATE BINARY DESC, b COLLATE RTRIM ASC);
        CREATE INDEX idx_blob ON items(c DESC);
    ";
    db.execute(ddl).unwrap();
    run_sqlite_cli(&tmp.oracle_path, ddl);

    // Distinct NULLs allowed in UNIQUE composite index; ASCII vs non-ASCII UTF-8 NOCASE checked.
    let valid_seed = "
        INSERT INTO items VALUES (10, NULL, 'x  ', X'');
        INSERT INTO items VALUES (2,  NULL, 'x  ', X'00');
        INSERT INTO items VALUES (7,  'alpha', NULL, X'0000');
        INSERT INTO items VALUES (3,  'ALPHA', NULL, X'01');
        INSERT INTO items VALUES (5,  'é', 'pad   ', X'FF');
        INSERT INTO items VALUES (6,  'É', 'pad', X'00FF');
        INSERT INTO items VALUES (8,  'beta', 'k', 'plain_text');
        INSERT INTO items VALUES (9,  'gamma', 't  ', NULL);
    ";
    db.execute(valid_seed).unwrap();
    run_sqlite_cli(&tmp.oracle_path, valid_seed);

    // Must fail UNIQUE(NOCASE, RTRIM) on case+trailing-space equivalent key:
    assert!(
        db.execute("INSERT INTO items VALUES (99, 'BETA', 'k  ', NULL);")
            .is_err()
    );
    // Must fail UNIQUE(NOCASE, RTRIM) on identical non-ASCII UTF-8 string + RTRIM spaces:
    assert!(
        db.execute("INSERT INTO items VALUES (100, 'é', 'pad', NULL);")
            .is_err()
    );

    // Delete one NULL-containing UNIQUE entry and confirm sibling remains cleanly.
    let del_sql = "DELETE FROM items WHERE id = 2;";
    db.execute(del_sql).unwrap();
    run_sqlite_cli(&tmp.oracle_path, del_sql);

    let rs_bin = query_rows(
        &mut db,
        "SELECT id FROM items ORDER BY a DESC, b ASC, id ASC;",
    );
    let cli_bin = run_sqlite_cli(
        &tmp.oracle_path,
        "SELECT id FROM items ORDER BY a COLLATE BINARY DESC, b COLLATE RTRIM ASC, id ASC;",
    );
    let expected_bin: Vec<Vec<Value>> = cli_bin
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| vec![Value::Integer(l.parse::<i64>().unwrap())])
        .collect();
    assert_eq!(rs_bin, expected_bin);

    let rs_blob = query_rows(&mut db, "SELECT id FROM items ORDER BY c DESC, id ASC;");
    let cli_blob = run_sqlite_cli(
        &tmp.oracle_path,
        "SELECT id FROM items ORDER BY c DESC, id ASC;",
    );
    let expected_blob: Vec<Vec<Value>> = cli_blob
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| vec![Value::Integer(l.parse::<i64>().unwrap())])
        .collect();
    assert_eq!(rs_blob, expected_blob);

    // Duplicate non-unique DESC key with rowid tie-breaker must sort ascending by rowid.
    let dup_sql = "
        INSERT INTO items VALUES (20, 'dup', 'z', X'10');
        INSERT INTO items VALUES (12, 'dup', 'z', X'10');
        INSERT INTO items VALUES (15, 'dup', 'z', X'10');
        DELETE FROM items WHERE id = 15;
    ";
    // Use non-unique index only? Drop unique index first to test pure duplicate keys:
    let _ = dup_sql;
    let non_unique_test = "
        DROP INDEX idx_u_ab;
        INSERT INTO items VALUES (20, 'dup', 'z', X'10');
        INSERT INTO items VALUES (12, 'dup', 'z', X'10');
        INSERT INTO items VALUES (15, 'dup', 'z', X'10');
        DELETE FROM items WHERE id = 15;
    ";
    db.execute(non_unique_test).unwrap();
    run_sqlite_cli(&tmp.oracle_path, non_unique_test);
    let dup_rows = query_rows(
        &mut db,
        "SELECT id FROM items WHERE a = 'dup' ORDER BY a DESC, id ASC;",
    );
    assert_eq!(
        dup_rows,
        vec![vec![Value::Integer(12)], vec![Value::Integer(20)]]
    );

    assert_integrity_ok_both(&mut db, &tmp.db_path);
}

#[test]
fn overflow_index_cells_defrag_splits_and_collapse_512_and_4096() {
    for (page_size, long_len) in [(512_u32, 260_usize), (4096_u32, 1800_usize)] {
        let tmp = TempDirGuard::new(&format!("ov_{page_size}"));
        let mut db = Database::create(&tmp.db_path, PageSize::new(page_size).unwrap()).unwrap();
        db.execute(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, tag TEXT, big TEXT NOT NULL);
             CREATE UNIQUE INDEX idx_docs_big ON docs(big COLLATE NOCASE DESC);
             CREATE INDEX idx_docs_tag ON docs(tag COLLATE RTRIM, big);",
        )
        .unwrap();

        let prefix = "OV_PREFIX_".to_owned() + &"x".repeat(long_len);
        let mut stmt = db
            .prepare("INSERT INTO docs (id, tag, big) VALUES (?1, ?2, ?3);")
            .unwrap();
        // Flush in bounded batches so 512-byte overflow chains stay within default cache capacity.
        for chunk_start in (1_i64..=120).step_by(30) {
            db.with_transaction(|tx| {
                for i in chunk_start..(chunk_start + 30).min(121) {
                    let tag = format!("t_{:02}{}", i % 10, if i % 2 == 0 { "  " } else { "" });
                    let big = if i % 4 == 0 {
                        format!("{prefix}_{i:04}")
                    } else {
                        format!("short_{i:04}")
                    };
                    stmt.bind(1, i)?;
                    stmt.bind(2, tag.as_str())?;
                    stmt.bind(3, big.as_str())?;
                    stmt.reset();
                    let res = tx.execute_prepared(&mut stmt)?;
                    assert!(matches!(res, ExecutionResult::RowsAffected(1)));
                }
                Ok(())
            })
            .unwrap();
        }

        // Overflow UNIQUE NOCASE collision must fail cleanly.
        let dup = format!("{}_{:04}", prefix.to_ascii_lowercase(), 8);
        assert!(
            db.execute(&format!("INSERT INTO docs VALUES (999, 't_01', '{dup}');"))
                .is_err()
        );

        assert_integrity_ok_both(&mut db, &tmp.db_path);

        // Alternating delete wave (freeblocks + overflow page frees) + re-insert wave (defrag + split).
        let mut del_one = db.prepare("DELETE FROM docs WHERE id = ?1;").unwrap();
        db.with_transaction(|tx| {
            for i in (2_i64..=60).step_by(2) {
                del_one.bind(1, i)?;
                del_one.reset();
                tx.execute_prepared(&mut del_one)?;
            }
            Ok(())
        })
        .unwrap();
        assert_integrity_ok_both(&mut db, &tmp.db_path);

        let freelist_mid = db.query("PRAGMA freelist_count;").unwrap();
        let Value::Integer(freelist_val) = freelist_mid.rows[0][0] else {
            panic!("expected integer freelist_count");
        };
        assert!(
            freelist_val > 0,
            "expected freed overflow/leaf pages on freelist"
        );

        for chunk_start in (201_i64..=260).step_by(25) {
            db.with_transaction(|tx| {
                for i in chunk_start..(chunk_start + 25).min(261) {
                    let tag = format!("t_{:02}", i % 10);
                    let big = if i % 3 == 0 {
                        format!("{prefix}_re_{i:04}")
                    } else {
                        format!("re_{i:04}")
                    };
                    stmt.bind(1, i)?;
                    stmt.bind(2, tag.as_str())?;
                    stmt.bind(3, big.as_str())?;
                    stmt.reset();
                    tx.execute_prepared(&mut stmt)?;
                }
                Ok(())
            })
            .unwrap();
        }
        assert_integrity_ok_both(&mut db, &tmp.db_path);

        // Delete remaining rows across bounded transactions and confirm clean empty table & root index pages.
        db.execute("DELETE FROM docs WHERE id <= 80;").unwrap();
        db.execute("DELETE FROM docs WHERE id <= 215;").unwrap();
        assert_integrity_ok_both(&mut db, &tmp.db_path);
        db.execute("DELETE FROM docs;").unwrap();
        let cnt = query_rows(&mut db, "SELECT COUNT(*) FROM docs;");
        assert_eq!(cnt, vec![vec![Value::Integer(0)]]);
        assert_integrity_ok_both(&mut db, &tmp.db_path);
    }
}

#[cfg(feature = "write-profile")]
#[test]
fn zero_decode_allocations_across_index_insert_update_delete() {
    let tmp = TempDirGuard::new("zero_decode");
    let mut db = Database::create(&tmp.db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, cat INTEGER NOT NULL, name TEXT NOT NULL);
         CREATE INDEX idx_t_cat ON t (cat, name);
         CREATE UNIQUE INDEX idx_t_name ON t (name COLLATE NOCASE);",
    )
    .unwrap();

    let mut ins = db
        .prepare("INSERT INTO t (id, cat, name) VALUES (?1, ?2, ?3);")
        .unwrap();
    let mut upd = db
        .prepare("UPDATE t SET cat = cat + 100, name = ?1 WHERE id = ?2;")
        .unwrap();
    let mut del = db.prepare("DELETE FROM t WHERE id <= ?1;").unwrap();

    sqlite_core::__internal::write_profile::reset_write_profile();

    db.with_transaction(|tx| {
        for i in 1_i64..=500 {
            let name = if i % 25 == 0 {
                format!("n_{i:04}_{}", "z".repeat(600))
            } else {
                format!("n_{i:04}")
            };
            ins.bind(1, i)?;
            ins.bind(2, i % 17)?;
            ins.bind(3, name.as_str())?;
            ins.reset();
            tx.execute_prepared(&mut ins)?;
        }
        for i in 1_i64..=150 {
            let name = format!("u_{i:04}");
            upd.bind(1, name.as_str())?;
            upd.bind(2, i)?;
            upd.reset();
            tx.execute_prepared(&mut upd)?;
        }
        del.bind(1, 200_i64)?;
        del.reset();
        tx.execute_prepared(&mut del)?;
        Ok(())
    })
    .unwrap();

    let prof = sqlite_core::__internal::write_profile::snapshot_write_profile();
    assert_eq!(
        prof.index_decode_alloc_calls, 0,
        "N3.4-A expects zero decode_record allocations in index mutations, observed {}",
        prof.index_decode_alloc_calls
    );
    assert!(prof.index_compare_calls > 0);
    assert_integrity_ok_both(&mut db, &tmp.db_path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn statement_atomicity_with_already_dirty_pages_and_full_rollback() {
    let tmp = TempDirGuard::new("stmt_atomicity_dirty");
    let mut db = Database::create(&tmp.db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute(
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            u1 TEXT NOT NULL,
            u2 TEXT NOT NULL,
            pad TEXT NOT NULL
        );
        CREATE UNIQUE INDEX idx_items_u1 ON items (u1);
        CREATE UNIQUE INDEX idx_items_u2 ON items (u2);",
    )
    .unwrap();

    // Seed baseline committed rows (already persisted before transaction starts).
    db.execute(
        "INSERT INTO items VALUES
         (1, 'u1_001', 'u2_001', 'seed'),
         (2, 'u1_002', 'u2_002', 'seed');",
    )
    .unwrap();

    let count_rows_db = |db: &mut Database<_, _>, sql: &str| -> i64 {
        let res = db.query(sql).unwrap();
        let Value::Integer(n) = res.rows[0][0] else {
            panic!("expected integer count");
        };
        n
    };

    // Active `TransactionSession` with already-dirty table and both index pages.
    db.with_transaction(|tx| {
        let count_tx = |tx: &mut sqlite_core::TransactionSession<'_, _, _>, sql: &str| -> i64 {
            let mut results = tx.execute(sql).unwrap();
            let ExecutionResult::Query(res) = results.remove(0) else {
                panic!("expected query result");
            };
            let Value::Integer(n) = res.rows[0][0] else {
                panic!("expected integer count");
            };
            n
        };

        tx.execute("INSERT INTO items VALUES (10, 'u1_010', 'u2_010', 'dirty_seed');")?;

        // Case 1: Fail at Index #1 UNIQUE after mutating Table B-tree.
        assert!(
            tx.execute("INSERT INTO items VALUES (100, 'u1_010', 'u2_100', 'fail_idx1');")
                .is_err()
        );
        assert_eq!(
            count_tx(tx, "SELECT COUNT(*) FROM items WHERE id = 100;"),
            0
        );
        assert_eq!(
            count_tx(tx, "SELECT COUNT(*) FROM items WHERE u2 = 'u2_100';"),
            0
        );

        // Case 2: Fail at Index #2 UNIQUE after mutating Table B-tree AND Index #1.
        assert!(
            tx.execute("INSERT INTO items VALUES (101, 'u1_101_orphan', 'u2_010', 'fail_idx2');")
                .is_err()
        );
        assert_eq!(
            count_tx(tx, "SELECT COUNT(*) FROM items WHERE id = 101;"),
            0
        );
        assert_eq!(
            count_tx(tx, "SELECT COUNT(*) FROM items WHERE u1 = 'u1_101_orphan';"),
            0
        );

        // Case 3: Fill dirty table leaf near capacity, then run ONE statement that splits the
        // table leaf (allocating new page(s)), mutates Index #1, and fails on Index #2 UNIQUE.
        let pad_180 = "p".repeat(180);
        for i in 20_i64..42 {
            tx.execute(&format!(
                "INSERT INTO items VALUES ({i}, 'u1_{i:03}', 'u2_{i:03}', '{pad_180}');"
            ))?;
        }
        let pages_before_split_fail = count_tx(tx, "PRAGMA page_count;");
        let pad_1500 = "S".repeat(1500);
        assert!(
            tx.execute(&format!(
                "INSERT INTO items VALUES (500, 'u1_split_orphan', 'u2_001', '{pad_1500}');"
            ))
            .is_err()
        );
        assert_eq!(
            count_tx(tx, "PRAGMA page_count;"),
            pages_before_split_fail,
            "failed statement split allocation must roll back logical_page_count"
        );
        assert_eq!(
            count_tx(tx, "SELECT COUNT(*) FROM items WHERE id = 500;"),
            0
        );
        assert_eq!(
            count_tx(
                tx,
                "SELECT COUNT(*) FROM items WHERE u1 = 'u1_split_orphan';"
            ),
            0
        );
        assert_eq!(count_tx(tx, "SELECT COUNT(*) FROM items;"), 25);

        // Subsequent valid statement in same transaction commits cleanly.
        tx.execute("INSERT INTO items VALUES (600, 'u1_600', 'u2_600', 'after_abort');")?;
        Ok(())
    })
    .unwrap();

    assert_eq!(count_rows_db(&mut db, "SELECT COUNT(*) FROM items;"), 26);
    assert_integrity_ok_both(&mut db, &tmp.db_path);

    // Case 4: Statement abort inside active transaction followed by full transaction ROLLBACK
    // must restore exact pre-transaction state via Layer B pre_images.
    let rb_res: Result<(), sqlite_core::EngineError> = db.with_transaction(|tx| {
        tx.execute("INSERT INTO items VALUES (700, 'u1_700', 'u2_700', 'rolled_back_tx');")?;
        assert!(
            tx.execute(
                "INSERT INTO items VALUES (701, 'u1_701', 'u2_600', 'stmt_abort_then_tx_rb');"
            )
            .is_err()
        );
        Err(sqlite_core::EngineError::Execution(
            "explicit full rollback verification".to_owned(),
        ))
    });
    assert!(rb_res.is_err());

    assert_eq!(count_rows_db(&mut db, "SELECT COUNT(*) FROM items;"), 26);
    assert_eq!(
        count_rows_db(&mut db, "SELECT COUNT(*) FROM items WHERE id = 700;"),
        0
    );
    assert_eq!(
        count_rows_db(&mut db, "SELECT COUNT(*) FROM items WHERE u1 = 'u1_701';"),
        0
    );
    assert_integrity_ok_both(&mut db, &tmp.db_path);
}

#[cfg(feature = "write-profile")]
#[test]
fn bounded_undo_copies_on_2000_2idx_prepared_inserts() {
    let tmp = TempDirGuard::new("undo_bound_2k");
    let mut db = Database::create(&tmp.db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute(
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            category_id INTEGER NOT NULL,
            score INTEGER NOT NULL,
            name TEXT NOT NULL
        );
        CREATE INDEX idx_items_cat_score ON items (category_id, score);
        CREATE INDEX idx_items_name ON items (name);",
    )
    .unwrap();

    let mut stmt = db
        .prepare("INSERT INTO items (id, category_id, score, name) VALUES (?1, ?2, ?3, ?4);")
        .unwrap();

    sqlite_core::__internal::write_profile::reset_write_profile();
    db.with_transaction(|tx| {
        for i in 1_i64..=2_000 {
            let cat = (i % 20) + 1;
            let score = (i * 37) % 1000;
            let name = format!("item_{i:04}");
            stmt.bind(1, i)?;
            stmt.bind(2, cat)?;
            stmt.bind(3, score)?;
            stmt.bind(4, name.as_str())?;
            stmt.reset();
            let res = tx.execute_prepared(&mut stmt)?;
            assert!(matches!(res, ExecutionResult::RowsAffected(1)));
        }
        Ok(())
    })
    .unwrap();

    let prof = sqlite_core::__internal::write_profile::snapshot_write_profile();
    assert!(
        prof.undo_copy_count < 250,
        "N3.4-B expects full 4KB undo_copy_count << 250 (was 6,081 in N3.3/N3.4-A), observed {}",
        prof.undo_copy_count
    );
    assert!(
        prof.undo_patch_ops >= 5_000,
        "expected >= 5,000 compact PatchRanges ops, observed {}",
        prof.undo_patch_ops
    );
    assert!(
        prof.undo_patch_bytes < 500_000,
        "expected compact undo_patch_bytes < 500 KB, observed {} B",
        prof.undo_patch_bytes
    );
    assert_eq!(prof.index_decode_alloc_calls, 0);
    assert_integrity_ok_both(&mut db, &tmp.db_path);
}

#[test]
fn n35a_append_balance_quick_and_overflow_integrity() {
    for (label, page_size, count, overflow_every) in [
        ("n35a_512", 512_u32, 420_i64, 37_i64),
        ("n35a_4096", 4096_u32, 2_500_i64, 251_i64),
    ] {
        let tmp = TempDirGuard::new(label);
        let mut db = Database::create(&tmp.db_path, PageSize::new(page_size).unwrap()).unwrap();
        db.execute(
            "CREATE TABLE items (
                id INTEGER PRIMARY KEY,
                score INTEGER NOT NULL,
                payload TEXT NOT NULL
            );
            CREATE INDEX idx_items_score ON items (score);",
        )
        .unwrap();

        let mut stmt = db
            .prepare("INSERT INTO items (id, score, payload) VALUES (?1, ?2, ?3);")
            .unwrap();

        #[cfg(feature = "write-profile")]
        sqlite_core::__internal::write_profile::reset_write_profile();

        let batch_size = if page_size <= 512 { 50_i64 } else { 500_i64 };
        let mut start = 1_i64;
        while start <= count {
            let end = (start + batch_size - 1).min(count);
            db.with_transaction(|tx| {
                for i in start..=end {
                    let body = if i % overflow_every == 0 {
                        format!("ovf_{i:04}_{}", "Z".repeat(1_500))
                    } else {
                        format!("row_{i:04}_{}", "a".repeat(28))
                    };
                    stmt.bind(1, i)?;
                    stmt.bind(2, (i * 19) % 500)?;
                    stmt.bind(3, body.as_str())?;
                    stmt.reset();
                    let res = tx.execute_prepared(&mut stmt)?;
                    assert!(matches!(res, ExecutionResult::RowsAffected(1)));
                }
                Ok(())
            })
            .unwrap();
            start = end + 1;
        }

        #[cfg(feature = "write-profile")]
        {
            let prof = sqlite_core::__internal::write_profile::snapshot_write_profile();
            assert!(
                prof.table_append_fast_hits > count.cast_unsigned() / 2,
                "{label}: expected rightmost fast-append hits, got {prof:?}"
            );
            assert!(
                prof.table_quick_splits > 0,
                "{label}: expected balance_quick splits > 0, got {prof:?}"
            );
        }

        assert_integrity_ok_both(&mut db, &tmp.db_path);
        assert_eq!(
            query_rows(&mut db, "SELECT COUNT(*) FROM items;"),
            vec![vec![Value::Integer(count)]]
        );
        // Delete every 11th row (creating freeblocks), then append more ascending rows.
        db.execute("DELETE FROM items WHERE score = 0;").unwrap();
        let mut max_id = count;
        db.with_transaction(|tx| {
            for _ in 0..25 {
                max_id += 1;
                stmt.bind(1, max_id)?;
                stmt.bind(2, 42_i64)?;
                stmt.bind(3, "tail_after_freeblock")?;
                stmt.reset();
                tx.execute_prepared(&mut stmt)?;
            }
            Ok(())
        })
        .unwrap();
        assert_integrity_ok_both(&mut db, &tmp.db_path);
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn n35a_dml_access_paths_halloween_and_unchanged_index_skips() {
    let tmp = TempDirGuard::new("n35a_dml");
    let mut db = Database::create(&tmp.db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute(
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            score INTEGER NOT NULL,
            name TEXT NOT NULL,
            nocase_lbl TEXT NOT NULL COLLATE NOCASE,
            raw_val
        );
        CREATE INDEX idx_items_score ON items (score);
        CREATE INDEX idx_items_name ON items (name);
        CREATE INDEX idx_items_nocase ON items (nocase_lbl);
        CREATE INDEX idx_items_raw ON items (raw_val);",
    )
    .unwrap();

    db.with_transaction(|tx| {
        let mut ins = tx.prepare(
            "INSERT INTO items (id, score, name, nocase_lbl, raw_val) VALUES (?1, ?2, ?3, ?4, ?5);",
        )?;
        for i in 1_i64..=100 {
            ins.bind(1, i)?;
            ins.bind(2, i * 10)?;
            ins.bind(3, format!("n_{i:03}").as_str())?;
            ins.bind(4, if i == 1 { "alice" } else { "bob" })?;
            if i == 2 {
                ins.bind(5, 1_i64)?;
            } else {
                ins.bind(5, i)?;
            }
            ins.reset();
            tx.execute_prepared(&mut ins)?;
        }
        Ok(())
    })
    .unwrap();

    // Verify planner picks RowidEq, RowidRange, IndexSeek, and TableScan on UPDATE/DELETE.
    assert!(
        query_rows(
            &mut db,
            "EXPLAIN QUERY PLAN UPDATE items SET name = 'x' WHERE id = 5;"
        )
        .iter()
        .any(|r| matches!(&r[0], Value::Text(s) if s.contains("INTEGER PRIMARY KEY (rowid=?)")))
    );
    assert!(
        query_rows(&mut db, "EXPLAIN QUERY PLAN DELETE FROM items WHERE id <= 10;")
            .iter()
            .any(|r| matches!(&r[0], Value::Text(s) if s.contains("INTEGER PRIMARY KEY (rowid_lower=false, rowid_upper=true)")))
    );
    assert!(
        query_rows(
            &mut db,
            "EXPLAIN QUERY PLAN UPDATE items SET name = 'y' WHERE score >= 950;"
        )
        .iter()
        .any(|r| matches!(&r[0], Value::Text(s) if s.contains("USING INDEX idx_items_score")))
    );
    assert!(
        query_rows(&mut db, "EXPLAIN QUERY PLAN UPDATE items SET name = 'z';")
            .iter()
            .any(|r| matches!(&r[0], Value::Text(s) if s.contains("SCAN TABLE items")))
    );

    // RowidRange SQLite edge semantics: NULL, Text, and fractional floats never mis-prune.
    assert!(matches!(
        db.execute("UPDATE items SET score = score + 1 WHERE id <= NULL;")
            .unwrap()
            .as_slice(),
        [ExecutionResult::RowsAffected(0)]
    ));
    assert!(matches!(
        db.execute("UPDATE items SET score = score + 1 WHERE id >= 'abc';")
            .unwrap()
            .as_slice(),
        [ExecutionResult::RowsAffected(0)]
    ));
    assert!(matches!(
        db.execute("UPDATE items SET score = score WHERE id <= 'abc';")
            .unwrap()
            .as_slice(),
        [ExecutionResult::RowsAffected(100)]
    ));
    assert!(matches!(
        db.execute("DELETE FROM items WHERE id <= 3.5 AND id < 3.0;")
            .unwrap()
            .as_slice(),
        [ExecutionResult::RowsAffected(2)]
    ));
    assert_eq!(
        query_rows(&mut db, "SELECT MIN(id) FROM items;"),
        vec![vec![Value::Integer(3)]]
    );

    // COLLATEnocase & INTEGER->REAL non-skip checks: structural bytes differ even if collation/numeric eq!
    // NOTE: COLLATE NOCASE index lookup uses NOCASE comparison, wait: sqlite-core planner only
    // seeks Binary indexes (`col_is_index_compatible`), while `sqlite3` integrity_check verifies
    // exact index entry storage class & bytes!
    db.execute("UPDATE items SET nocase_lbl = 'ALICE' WHERE id = 3;")
        .unwrap();
    db.execute("UPDATE items SET raw_val = 1.0 WHERE id = 4;")
        .unwrap();
    assert_integrity_ok_both(&mut db, &tmp.db_path);

    // Test static untouched-index skip & equal-length in-place overwrite + delete telemetry.
    #[cfg(feature = "write-profile")]
    sqlite_core::__internal::write_profile::reset_write_profile();

    // Update fixed-length column `name` on ids 10..=20: idx_items_score / idx_items_nocase / idx_items_raw are skipped!
    db.execute("UPDATE items SET name = 'n_fix' WHERE id >= 10 AND id <= 20;")
        .unwrap();
    // Next update same width in-place:
    db.execute("UPDATE items SET name = 'n_fiy' WHERE id >= 10 AND id <= 20;")
        .unwrap();
    db.execute("DELETE FROM items WHERE id >= 10 AND id <= 15;")
        .unwrap();

    #[cfg(feature = "write-profile")]
    {
        let prof = sqlite_core::__internal::write_profile::snapshot_write_profile();
        assert!(
            prof.update_skipped_indexes >= 60,
            "expected static index skips, got {prof:?}"
        );
        assert!(
            prof.table_inplace_updates > 0,
            "expected equal-length table inplace updates, got {prof:?}"
        );
        assert!(
            prof.table_inplace_deletes > 0,
            "expected table inplace deletes, got {prof:?}"
        );
    }

    // Halloween problem checks:
    // 1. Overlapping secondary-index range update (`score = score + 10 WHERE score >= 500`):
    let count_ge_500 =
        query_rows(&mut db, "SELECT COUNT(*) FROM items WHERE score >= 500;")[0][0].clone();
    assert!(matches!(
        db.execute("UPDATE items SET score = score + 10 WHERE score >= 500;")
            .unwrap()
            .as_slice(),
        [ExecutionResult::RowsAffected(n)] if Value::Integer(i64::try_from(*n).unwrap()) == count_ge_500
    ));
    // 2. Colliding PK shift fails atomically:
    assert!(
        db.execute("UPDATE items SET id = id + 1 WHERE id <= 25;")
            .is_err()
    );
    // 3. Disjoint PK shift succeeds and updates all indexes consistently:
    db.execute("UPDATE items SET id = id + 1000 WHERE id <= 25;")
        .unwrap();
    assert_integrity_ok_both(&mut db, &tmp.db_path);
}

#[test]
fn n35a_hint_invalidation_across_ddl_vacuum_and_external_reload() {
    let tmp = TempDirGuard::new("n35a_invalid");
    let mut db = Database::create(&tmp.db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT);")
        .unwrap();

    let mut ins = db
        .prepare("INSERT INTO items (id, val) VALUES (?1, ?2);")
        .unwrap();
    for i in 1_i64..=20 {
        ins.bind(1, i).unwrap();
        ins.bind(2, "seed").unwrap();
        ins.reset();
        db.execute_prepared(&mut ins).unwrap();
    }

    // Explicit BEGIN .. ROLLBACK must invalidate/restore hint so re-inserting 21 succeeds.
    db.execute("BEGIN; INSERT INTO items VALUES (21, 'uncommitted'); ROLLBACK;")
        .unwrap();
    db.execute("INSERT INTO items VALUES (21, 'after_rollback');")
        .unwrap();

    // External SQLite 3.55.0 inserts rowid 9999 -> db must invalidate cached pages & rightmost hint.
    run_sqlite_cli(&tmp.db_path, "INSERT INTO items VALUES (9999, 'ext');");
    assert_eq!(
        query_rows(&mut db, "SELECT val FROM items WHERE id = 9999;"),
        vec![vec![Value::Text("ext".to_owned())]]
    );
    db.execute("INSERT INTO items VALUES (10000, 'after_ext');")
        .unwrap();

    // ALTER TABLE, VACUUM, and DROP TABLE must leave tree and hints consistent.
    db.execute("ALTER TABLE items ADD COLUMN tag TEXT DEFAULT 'v1';")
        .unwrap();
    db.execute("INSERT INTO items VALUES (10001, 'post_alter', 'v2');")
        .unwrap();
    db.execute("VACUUM;").unwrap();
    db.execute("INSERT INTO items VALUES (10002, 'post_vacuum', 'v3');")
        .unwrap();
    assert_integrity_ok_both(&mut db, &tmp.db_path);

    db.execute("CREATE TABLE temp_drop (id INTEGER PRIMARY KEY, x INT);")
        .unwrap();
    db.execute("INSERT INTO temp_drop VALUES (1, 10), (2, 20);")
        .unwrap();
    db.execute("DROP TABLE temp_drop;").unwrap();
    assert_integrity_ok_both(&mut db, &tmp.db_path);
}

#[test]
fn n35b_contiguous_and_non_contiguous_growth_and_buffered_journal_integrity() {
    let tmp = TempDirGuard::new("n35b_coalesce");
    drop(Database::create(&tmp.db_path, PageSize::new(4096).unwrap()).unwrap());
    let mut db = Database::from_parts(
        DatabaseFile::open_read_write(&tmp.db_path).unwrap(),
        FileJournalStore::for_database(&tmp.db_path),
        256,
    )
    .unwrap();
    db.execute(
        "CREATE TABLE bulk (
            id INTEGER PRIMARY KEY,
            grp INTEGER NOT NULL,
            body TEXT NOT NULL
        );
        CREATE INDEX idx_bulk_grp ON bulk (grp);",
    )
    .unwrap();

    // 1. Contiguous growth commit (~70+ 4KB pages -> > 256 KiB rollback journal pre-images too!).
    let pad = "M".repeat(900);
    let mut ins = db
        .prepare("INSERT INTO bulk (id, grp, body) VALUES (?1, ?2, ?3);")
        .unwrap();
    #[cfg(feature = "write-profile")]
    sqlite_core::__internal::write_profile::reset_write_profile();
    db.with_transaction(|tx| {
        for i in 1_i64..=320 {
            ins.bind(1, i)?;
            ins.bind(2, i % 10)?;
            ins.bind(3, pad.as_str())?;
            ins.reset();
            tx.execute_prepared(&mut ins)?;
        }
        Ok(())
    })
    .unwrap();

    #[cfg(feature = "write-profile")]
    {
        let prof = sqlite_core::__internal::write_profile::snapshot_write_profile();
        assert!(
            prof.dirty_pages_total >= 40,
            "expected substantial page growth, got {prof:?}"
        );
        assert!(
            prof.commit_write_calls < prof.dirty_pages_total,
            "contiguous coalescing should issue fewer write calls than dirty pages: {prof:?}"
        );
        assert!(prof.commit_contiguous_runs > 0);
        assert!(prof.journal_append_calls > 0);
    }

    // 2. Second transaction updating EVERY existing row (>70 pre-images => >256 KiB journal => >= 2 chunk appends)
    // AND adding non-contiguous scattered updates/inserts + growth.
    #[cfg(feature = "write-profile")]
    sqlite_core::__internal::write_profile::reset_write_profile();
    db.execute("UPDATE bulk SET grp = grp + 10 WHERE grp >= 0;")
        .unwrap();
    db.with_transaction(|tx| {
        for i in 321_i64..=360 {
            ins.bind(1, i)?;
            ins.bind(2, 99_i64)?;
            ins.bind(3, pad.as_str())?;
            ins.reset();
            tx.execute_prepared(&mut ins)?;
        }
        Ok(())
    })
    .unwrap();

    #[cfg(feature = "write-profile")]
    {
        let prof = sqlite_core::__internal::write_profile::snapshot_write_profile();
        assert!(
            prof.journal_append_calls >= 2,
            "expected multi-chunk / batched journal appends across commits, got {prof:?}"
        );
        assert!(
            prof.commit_write_calls < prof.dirty_pages_total,
            "expected coalesced DB write calls, got {prof:?}"
        );
    }

    assert_eq!(
        query_rows(&mut db, "SELECT COUNT(*) FROM bulk;"),
        vec![vec![Value::Integer(360)]]
    );
    assert_integrity_ok_both(&mut db, &tmp.db_path);
}

#[test]
fn n45_index_collation_inheritance_overrides_and_bidirectional_interop() {
    let big1 = "A".repeat(5_006);
    let big2 = "B".repeat(5_006);

    // 1. Minimal reproducer in both DELETE and WAL modes + reopen + planner/executor checks.
    for mode in ["DELETE", "WAL"] {
        let tmp = TempDirGuard::new(&format!("n45_collate_{mode}"));
        let mut db = Database::create(&tmp.db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute(&format!("PRAGMA journal_mode = {mode};"))
            .unwrap();
        db.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, b INT, payload TEXT);
             CREATE INDEX idx_t_ab ON t (a ASC, b DESC);
             CREATE INDEX idx_t_bin ON t (a COLLATE BINARY);",
        )
        .unwrap();
        db.execute(&format!(
            "INSERT INTO t (id, a, b, payload) VALUES (9223372036854775807, 'Alpha', 10, '{big1}');
             INSERT INTO t (id, a, b, payload) VALUES (NULL, 'alpha', 20, 'short');
             INSERT INTO t (id, a, b, payload) VALUES (1, 'Beta', 5, '{big2}');"
        ))
        .unwrap();

        // Inherited NOCASE index is used for `WHERE a = 'alpha'`.
        let eqp = query_rows(
            &mut db,
            "EXPLAIN QUERY PLAN SELECT b FROM t WHERE a = 'alpha';",
        );
        let eqp_str = format!("{eqp:?}");
        assert!(
            eqp_str.contains("idx_t_ab"),
            "{mode}: expected idx_t_ab in EQP, got {eqp_str}"
        );
        let nocase_rows = query_rows(
            &mut db,
            "SELECT b FROM t WHERE a = 'alpha' ORDER BY b DESC;",
        );
        assert_eq!(
            nocase_rows,
            vec![vec![Value::Integer(20)], vec![Value::Integer(10)]]
        );

        // Explicit `COLLATE BINARY` in WHERE overrides column collation.
        let bin_rows = query_rows(&mut db, "SELECT b FROM t WHERE a = 'alpha' COLLATE BINARY;");
        assert_eq!(bin_rows, vec![vec![Value::Integer(20)]]);

        // Reopen from sqlite_schema must preserve inherited and overridden collations.
        drop(db);
        let mut reopened = Database::open(&tmp.db_path).unwrap();
        let reopened_rows = query_rows(
            &mut reopened,
            "SELECT b FROM t WHERE a = 'ALPHA' ORDER BY b DESC;",
        );
        assert_eq!(
            reopened_rows,
            vec![vec![Value::Integer(20)], vec![Value::Integer(10)]]
        );
        assert_integrity_ok_both(&mut reopened, &tmp.db_path);
    }

    // 2. sqlite3.exe -> sqlite-rs direction (DELETE mode).
    let tmp_c = TempDirGuard::new("n45_collate_c_to_rust");
    drop(Database::create(&tmp_c.db_path, PageSize::new(4096).unwrap()).unwrap());
    run_sqlite_cli(
        &tmp_c.db_path,
        &format!(
            "PRAGMA journal_mode = DELETE;
             CREATE TABLE t2 (id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, b INT, payload TEXT);
             CREATE INDEX idx_t2_ab ON t2 (a ASC, b DESC);
             INSERT INTO t2 (id, a, b, payload) VALUES (9223372036854775807, 'Gamma', 100, '{big1}');
             INSERT INTO t2 (id, a, b, payload) VALUES (NULL, 'gamma', 200, 'mid');"
        ),
    );
    let mut db_c = Database::open(&tmp_c.db_path).unwrap();
    assert_eq!(
        query_rows(
            &mut db_c,
            "SELECT b FROM t2 WHERE a = 'GAMMA' ORDER BY b DESC;"
        ),
        vec![vec![Value::Integer(200)], vec![Value::Integer(100)]]
    );
    assert_integrity_ok_both(&mut db_c, &tmp_c.db_path);

    // 3. RTRIM inheritance + UNIQUE INDEX collation inheritance.
    let tmp_r = TempDirGuard::new("n45_collate_rtrim_unique");
    let mut db_r = Database::create(&tmp_r.db_path, PageSize::new(4096).unwrap()).unwrap();
    db_r.execute(
        "CREATE TABLE r (id INTEGER PRIMARY KEY, k TEXT COLLATE RTRIM);
         CREATE UNIQUE INDEX idx_r_k ON r (k);
         INSERT INTO r VALUES (1, 'abc  ');",
    )
    .unwrap();
    assert!(
        db_r.execute("INSERT INTO r VALUES (2, 'abc');").is_err(),
        "UNIQUE index inheriting RTRIM must reject 'abc' when 'abc  ' exists"
    );
    assert_eq!(
        query_rows(&mut db_r, "SELECT id FROM r WHERE k = 'abc';"),
        vec![vec![Value::Integer(1)]]
    );
    assert_integrity_ok_both(&mut db_r, &tmp_r.db_path);
}
