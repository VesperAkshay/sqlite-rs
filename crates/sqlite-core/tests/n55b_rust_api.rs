//! N5.5-B ergonomic Rust library API tests:
//! - `OpenOptions`, `Database::open_in_memory`
//! - `ToSql`, `Params`, `params![]`, `FromSql`, `Row` (`get`, `get_by_name`, overflow rejection)
//! - `query_row`, `query_optional`, `query_map`, `query_rows`, `MappedRows`
//! - Early-drop `Rows` lock/WAL-snapshot release in both `DELETE` and `WAL`
//! - `db.transaction` (commit, `Err` rollback, panic unwind rollback) & `db.read_transaction`
//! - Structured `EngineError` (`ConstraintKind`, `ErrorCode`, predicates, `Error::source()`)

#![forbid(unsafe_code)]

use std::error::Error as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlite_core::{
    ConstraintKind, Database, EngineError, ErrorCode, OpenOptions, PageSize, Value, params,
};

fn temp_db(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let pid = std::process::id();
    std::env::temp_dir().join(format!("sqlite_rs_n55b_{label}_{pid}_{nanos}.db"))
}

fn cleanup(path: &Path) {
    for suffix in ["", "-journal", "-wal", "-shm", "-wal-lck"] {
        let mut os = path.as_os_str().to_os_string();
        os.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(os));
    }
}

#[test]
fn to_sql_from_sql_round_trips_and_strict_overflow_rejection() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE types (
            i64_col INTEGER,
            i32_col INTEGER,
            f64_col REAL,
            bool_col INTEGER,
            txt_col TEXT,
            blob_col BLOB,
            opt_col TEXT,
            big_col INTEGER
        );",
    )
    .unwrap();

    let payload = vec![0xDE_u8, 0xAD, 0xBE, 0xEF];
    let affected = db
        .execute_params(
            "INSERT INTO types VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8);",
            params![
                123_456_789_012_i64,
                42_i32,
                3.25_f64,
                true,
                "hello",
                payload.as_slice(),
                Option::<String>::None,
                i64::from(i32::MAX) + 1
            ],
        )
        .unwrap();
    assert_eq!(affected, 1);

    // Tuple Params + case-insensitive get_by_name + Option<T> + Value
    db.query_row(
        "SELECT i64_col, i32_col, f64_col, bool_col, txt_col, blob_col, opt_col, big_col FROM types WHERE i32_col = ?1;",
        (42_i32,),
        |row| {
            assert_eq!(row.len(), 8);
            assert!(!row.is_empty());
            assert_eq!(row.get::<i64>(0)?, 123_456_789_012_i64);
            assert_eq!(row.get_by_name::<i32>("I32_COL")?, 42);
            assert!((row.get::<f64>(2)? - 3.25).abs() < 1e-12);
            assert!(row.get::<bool>(3)?);
            assert_eq!(row.get::<String>(4)?, "hello");
            assert_eq!(row.get::<Vec<u8>>(5)?, payload);
            assert_eq!(row.get::<Option<String>>(6)?, None);
            assert_eq!(row.get::<Value>(6)?, Value::Null);

            // Strict numeric overflow checks (never silently truncate)
            let ov_i32 = row.get::<i32>(7).unwrap_err();
            assert!(matches!(ov_i32, EngineError::TypeMismatch { .. }));
            assert_eq!(ov_i32.code(), ErrorCode::Mismatch);

            let unsigned_err = row.get::<u32>(0).unwrap_err();
            assert!(matches!(unsigned_err, EngineError::TypeMismatch { .. }));

            let ov_i8 = row.get::<i8>(1).ok();
            assert_eq!(ov_i8, Some(42_i8));
            assert!(matches!(
                row.get::<i8>(0).unwrap_err(),
                EngineError::TypeMismatch { .. }
            ));

            // Wrong type for bool / String
            assert!(matches!(
                row.get::<bool>(4).unwrap_err(),
                EngineError::TypeMismatch { .. }
            ));
            assert!(matches!(
                row.get::<String>(1).unwrap_err(),
                EngineError::TypeMismatch { .. }
            ));

            // Out-of-bounds & missing column name
            assert!(matches!(
                row.get::<i64>(99).unwrap_err(),
                EngineError::ColumnOutOfBounds { index: 99, len: 8 }
            ));
            assert!(matches!(
                row.get_by_name::<i64>("nonexistent").unwrap_err(),
                EngineError::ColumnNotFound(_)
            ));
            Ok(())
        },
    )
    .unwrap();
}

#[test]
fn query_row_and_query_optional_cardinality_and_early_stop() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, val INTEGER);")
        .unwrap();
    db.transaction(|tx| -> Result<(), EngineError> {
        let mut stmt = tx.prepare("INSERT INTO items VALUES (?1, ?2);")?;
        for i in 1..=2000_i64 {
            tx.execute_prepared_params(&mut stmt, (i, i * 10))?;
        }
        Ok(())
    })
    .unwrap();

    // 0 rows
    assert!(matches!(
        db.query_row("SELECT val FROM items WHERE id = ?1;", (-1_i64,), |r| {
            r.get::<i64>(0)
        })
        .unwrap_err(),
        EngineError::QueryReturnedNoRows
    ));
    assert_eq!(
        db.query_optional("SELECT val FROM items WHERE id = ?1;", (-1_i64,), |r| {
            r.get::<i64>(0)
        })
        .unwrap(),
        None
    );

    // 1 row
    assert_eq!(
        db.query_row("SELECT val FROM items WHERE id = ?1;", (50_i64,), |r| {
            r.get::<i64>(0)
        })
        .unwrap(),
        500
    );
    assert_eq!(
        db.query_optional("SELECT val FROM items WHERE id = ?1;", (50_i64,), |r| {
            r.get::<i64>(0)
        })
        .unwrap(),
        Some(500)
    );

    // >1 rows on a 2,000-row table must stop after 2 rows (never scan all 2,000)
    let err_row = db
        .query_row("SELECT val FROM items;", (), |r| r.get::<i64>(0))
        .unwrap_err();
    assert!(matches!(err_row, EngineError::QueryReturnedMoreThanOneRow));
    assert!(
        db.last_execution_stats().rows_examined <= 2,
        "query_row should stop after 2 rows, examined={}",
        db.last_execution_stats().rows_examined
    );

    let err_opt = db
        .query_optional("SELECT val FROM items;", (), |r| r.get::<i64>(0))
        .unwrap_err();
    assert!(matches!(err_opt, EngineError::QueryReturnedMoreThanOneRow));
    assert!(
        db.last_execution_stats().rows_examined <= 2,
        "query_optional should stop after 2 rows, examined={}",
        db.last_execution_stats().rows_examined
    );

    // query_map
    let mapped = db
        .query_map(
            "SELECT id, val FROM items WHERE id <= ?1 ORDER BY id;",
            (3_i64,),
            |r| Ok((r.get::<i64>(0)?, r.get::<i64>(1)?)),
        )
        .unwrap();
    assert_eq!(mapped, vec![(1, 10), (2, 20), (3, 30)]);
}

#[test]
fn early_drop_rows_releases_read_lock_and_wal_snapshot_in_delete_and_wal() {
    for mode in ["DELETE", "WAL"] {
        let path = temp_db(&format!("early_drop_{mode}"));
        cleanup(&path);

        {
            let mut db1 = OpenOptions::new()
                .create(true)
                .page_size(PageSize::new(4096).unwrap())
                .busy_timeout(Duration::from_millis(50))
                .open(&path)
                .unwrap();
            db1.execute(&format!("PRAGMA journal_mode={mode};"))
                .unwrap();
            db1.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);")
                .unwrap();
            db1.transaction(|tx| -> Result<(), EngineError> {
                let mut stmt = tx.prepare("INSERT INTO t VALUES (?1, ?2);")?;
                for i in 1..=300_i64 {
                    tx.execute_prepared_params(&mut stmt, params![i, format!("row_{i}")])?;
                }
                Ok(())
            })
            .unwrap();

            let mut db2 = OpenOptions::new()
                .create(false)
                .busy_timeout(Duration::from_millis(50))
                .open(&path)
                .unwrap();

            // Read 1 row from db1's streaming Rows cursor, break early, and drop it.
            let mut rows = db1
                .query_rows("SELECT id, v FROM t ORDER BY id;", ())
                .unwrap();
            let first = rows.next_row().unwrap().unwrap();
            assert_eq!(first.get::<i64>(0).unwrap(), 1);
            drop(rows);

            // Immediately write on db2; if db1 leaked Shared lock or WAL snapshot pin,
            // this write or TRUNCATE checkpoint would fail with Busy / non-zero checkpoint.
            db2.execute_params(
                "INSERT INTO t VALUES (?1, ?2);",
                params![301_i64, "after_drop"],
            )
            .unwrap();

            if mode == "WAL" {
                let ckpt = db2.query("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
                assert_eq!(
                    ckpt.rows,
                    vec![vec![
                        Value::Integer(0),
                        Value::Integer(0),
                        Value::Integer(0)
                    ]]
                );
            }
        }

        cleanup(&path);
    }
}

#[test]
fn closure_transactions_commit_rollback_on_err_and_panic_and_read_snapshot() {
    let path = temp_db("tx_closure");
    cleanup(&path);
    {
        let mut db = OpenOptions::new().open(&path).unwrap();
        db.execute("PRAGMA journal_mode=WAL;").unwrap();
        db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY, amt INTEGER);")
            .unwrap();
        db.execute_params(
            "INSERT INTO ledger VALUES (?1, ?2);",
            params![1_i64, 100_i64],
        )
        .unwrap();

        // Rollback on Err
        let err_res: Result<(), EngineError> = db.transaction(|tx| {
            tx.execute_params(
                "UPDATE ledger SET amt = ?1 WHERE id = ?2;",
                (999_i64, 1_i64),
            )?;
            Err(EngineError::Execution("abort".to_owned()))
        });
        assert!(err_res.is_err());
        assert_eq!(
            db.query_row("SELECT amt FROM ledger WHERE id = 1;", (), |r| r
                .get::<i64>(0))
                .unwrap(),
            100
        );

        // Rollback on panic unwind
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = db.transaction(|tx| -> Result<(), EngineError> {
                tx.execute_params(
                    "UPDATE ledger SET amt = ?1 WHERE id = ?2;",
                    (777_i64, 1_i64),
                )?;
                panic!("simulated panic mid-transaction");
            });
        }));
        assert!(panic_res.is_err());
        assert_eq!(
            db.query_row("SELECT amt FROM ledger WHERE id = 1;", (), |r| r
                .get::<i64>(0))
                .unwrap(),
            100
        );
        let integrity = db.query("PRAGMA integrity_check;").unwrap();
        assert_eq!(integrity.rows, vec![vec![Value::Text("ok".to_owned())]]);

        // Snapshot isolation in read_transaction against a concurrent writer handle
        let mut db2 = OpenOptions::new().create(false).open(&path).unwrap();
        let snap_amt = db
            .read_transaction(|rtx| -> Result<i64, EngineError> {
                let before = rtx.query_row("SELECT amt FROM ledger WHERE id = 1;", (), |r| {
                    r.get::<i64>(0)
                })?;
                // Concurrent writer commits a new value in WAL while rtx holds its snapshot
                db2.execute_params(
                    "UPDATE ledger SET amt = ?1 WHERE id = ?2;",
                    (250_i64, 1_i64),
                )?;
                let after = rtx.query_row("SELECT amt FROM ledger WHERE id = 1;", (), |r| {
                    r.get::<i64>(0)
                })?;
                assert_eq!(before, after);
                Ok(after)
            })
            .unwrap();
        assert_eq!(snap_amt, 100);
        assert_eq!(
            db.query_row("SELECT amt FROM ledger WHERE id = 1;", (), |r| r
                .get::<i64>(0))
                .unwrap(),
            250
        );
    }
    cleanup(&path);
}

#[test]
fn structured_errors_constraint_kinds_codes_and_source_chaining() {
    let path = temp_db("errors");
    cleanup(&path);
    {
        let mut db = OpenOptions::new().open(&path).unwrap();
        db.execute(
            "CREATE TABLE c (
                id INTEGER PRIMARY KEY,
                code TEXT UNIQUE,
                req TEXT NOT NULL,
                val INTEGER CHECK (val > 0)
            );",
        )
        .unwrap();
        db.execute_params(
            "INSERT INTO c VALUES (?1, ?2, ?3, ?4);",
            params![1_i64, "A", "ok", 10_i64],
        )
        .unwrap();

        // PrimaryKey
        let pk_err = db
            .execute_params(
                "INSERT INTO c VALUES (?1, ?2, ?3, ?4);",
                params![1_i64, "B", "ok", 10_i64],
            )
            .unwrap_err();
        assert!(pk_err.is_constraint());
        assert_eq!(pk_err.code(), ErrorCode::Constraint);
        assert!(matches!(
            pk_err,
            EngineError::Constraint {
                kind: ConstraintKind::PrimaryKey,
                ..
            }
        ));

        // Unique
        let uniq_err = db
            .execute_params(
                "INSERT INTO c VALUES (?1, ?2, ?3, ?4);",
                params![2_i64, "A", "ok", 10_i64],
            )
            .unwrap_err();
        assert!(uniq_err.is_constraint());
        assert_eq!(uniq_err.code(), ErrorCode::Constraint);

        // NotNull
        let nn_err = db
            .execute_params(
                "INSERT INTO c VALUES (?1, ?2, ?3, ?4);",
                params![2_i64, "B", Option::<String>::None, 10_i64],
            )
            .unwrap_err();
        assert!(nn_err.is_constraint());
        assert_eq!(nn_err.code(), ErrorCode::Constraint);
        assert!(nn_err.source().is_some());

        // Check
        let chk_err = db
            .execute_params(
                "INSERT INTO c VALUES (?1, ?2, ?3, ?4);",
                params![2_i64, "B", "ok", 0_i64],
            )
            .unwrap_err();
        assert!(chk_err.is_constraint());
        assert_eq!(chk_err.code(), ErrorCode::Constraint);
        assert!(matches!(
            chk_err,
            EngineError::Constraint {
                kind: ConstraintKind::Check,
                ..
            }
        ));

        // Read-only error
        let mut ro_db = OpenOptions::new().read_only(true).open(&path).unwrap();
        let ro_err = ro_db
            .execute_params(
                "INSERT INTO c VALUES (?1, ?2, ?3, ?4);",
                params![3_i64, "C", "ok", 5_i64],
            )
            .unwrap_err();
        assert!(ro_err.is_read_only());
        assert_eq!(ro_err.code(), ErrorCode::ReadOnly);
        assert!(ro_err.source().is_some());

        // Busy / BusySnapshot predicates
        let busy_err = EngineError::Storage(sqlite_core::StorageError::Busy);
        assert!(busy_err.is_busy());
        assert!(!busy_err.is_busy_snapshot());
        assert_eq!(busy_err.code(), ErrorCode::Busy);

        let snap_err = EngineError::Transaction(sqlite_core::TransactionError::BusySnapshot);
        assert!(snap_err.is_busy());
        assert!(snap_err.is_busy_snapshot());
        assert_eq!(snap_err.code(), ErrorCode::Busy);
    }
    cleanup(&path);
}
