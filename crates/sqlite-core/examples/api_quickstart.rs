//! Quickstart example demonstrating the ergonomic `sqlite-core` Rust API (N5.5-B).

#![forbid(unsafe_code)]

use std::time::Duration;

use sqlite_core::{ConstraintKind, EngineError, ErrorCode, OpenOptions, PageSize, params};

fn main() -> Result<(), EngineError> {
    // 1. Open a disk-backed database via OpenOptions (Database::open_in_memory() is also available)
    let db_path = std::env::temp_dir().join(format!(
        "sqlite_rs_api_quickstart_{}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&db_path);
    let mut db = OpenOptions::new()
        .create(true)
        .page_size(PageSize::new(4096)?)
        .cache_capacity(128)
        .busy_timeout(Duration::from_millis(250))
        .open(&db_path)?;

    db.execute(
        "CREATE TABLE accounts (
            id INTEGER PRIMARY KEY,
            owner TEXT NOT NULL UNIQUE,
            balance INTEGER NOT NULL CHECK (balance >= 0)
        );",
    )?;

    // 2. Transactional writes with params![]
    db.transaction(|tx| -> Result<(), EngineError> {
        tx.execute_params(
            "INSERT INTO accounts (id, owner, balance) VALUES (?1, ?2, ?3);",
            params![1_i64, "alice", 500_i64],
        )?;
        tx.execute_params(
            "INSERT INTO accounts (id, owner, balance) VALUES (?1, ?2, ?3);",
            params![2_i64, "bob", 300_i64],
        )?;
        Ok(())
    })?;

    // 3. Typed single-row and optional lookups
    let alice_balance: i64 = db.query_row(
        "SELECT balance FROM accounts WHERE owner = ?1;",
        ("alice",),
        |row| row.get(0),
    )?;
    assert_eq!(alice_balance, 500);

    let charlie: Option<i64> = db.query_optional(
        "SELECT balance FROM accounts WHERE owner = ?1;",
        ("charlie",),
        |row| row.get(0),
    )?;
    assert_eq!(charlie, None);

    // 4. Streaming Rows cursor (next_row + mapped)
    let mut rows = db.query_rows("SELECT id, owner, balance FROM accounts ORDER BY id;", ())?;
    while let Some(row) = rows.next_row()? {
        let id: i64 = row.get(0)?;
        let owner: String = row.get_by_name("OWNER")?;
        let balance: i64 = row.get(2)?;
        println!("account #{id}: {owner} => {balance}");
    }
    drop(rows);

    let names: Vec<String> = db
        .query_rows("SELECT owner FROM accounts ORDER BY id;", ())?
        .mapped(|row| row.get(0))
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(names, vec!["alice", "bob"]);

    // 5. Snapshot read transaction
    let total: i64 = db.read_transaction(|rtx| -> Result<i64, EngineError> {
        rtx.query_row("SELECT SUM(balance) FROM accounts;", (), |row| row.get(0))
    })?;
    assert_eq!(total, 800);

    // 6. Structured error inspection
    let err = db
        .execute_params(
            "INSERT INTO accounts (id, owner, balance) VALUES (?1, ?2, ?3);",
            params![3_i64, "eve", -10_i64],
        )
        .unwrap_err();
    assert!(err.is_constraint());
    assert_eq!(err.code(), ErrorCode::Constraint);
    assert!(matches!(
        err,
        EngineError::Constraint {
            kind: ConstraintKind::Check,
            ..
        }
    ));

    drop(db);
    let _ = std::fs::remove_file(&db_path);
    println!("api_quickstart completed successfully.");
    Ok(())
}
