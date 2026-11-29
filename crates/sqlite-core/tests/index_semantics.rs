//! Milestone N3.4-A end-to-end index B-tree semantics & SQLite 3.55.0 differential test suite.

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::{Database, DatabaseFile, ExecutionResult, FileJournalStore, PageSize, Value};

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

    sqlite_core::write_profile::reset_write_profile();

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

    let prof = sqlite_core::write_profile::snapshot_write_profile();
    assert_eq!(
        prof.index_decode_alloc_calls, 0,
        "N3.4-A expects zero decode_record allocations in index mutations, observed {}",
        prof.index_decode_alloc_calls
    );
    assert!(prof.index_compare_calls > 0);
    assert_integrity_ok_both(&mut db, &tmp.db_path);
}
