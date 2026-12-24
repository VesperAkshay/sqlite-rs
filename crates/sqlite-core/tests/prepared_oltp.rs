//! Reusable prepared DML and lending projections.
#![forbid(unsafe_code)]
use sqlite_core::{Database, Error, ErrorCode, Value, ValueRef};
use std::ops::ControlFlow::{Break, Continue};

#[test]
fn changing_record_width_and_affinity() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,x INTEGER,label TEXT);
    CREATE INDEX ix ON t(x,id); CREATE INDEX il ON t(label);
    INSERT INTO t VALUES(1,100,'one'),(2,200,'two'),(3,300,'three');",
    )?;
    let mut stmt = db.prepare("UPDATE t SET x=?1 WHERE id<=?2")?;
    for (value, expected) in [
        (Value::Integer(101), Value::Integer(101)),
        (
            Value::Text("a".repeat(16000)),
            Value::Text("a".repeat(16000)),
        ),
        (Value::Text("ab".into()), Value::Text("ab".into())),
        (Value::Null, Value::Null),
        (Value::Text("0012".into()), Value::Integer(12)),
    ] {
        db.with_transaction(|tx| {
            assert_eq!(tx.execute_prepared_params(&mut stmt, (value, 2))?, 2);
            Ok(())
        })?;
        let rows = db.query("SELECT x FROM t ORDER BY id")?.rows;
        assert_eq!(
            rows,
            vec![
                vec![expected.clone()],
                vec![expected],
                vec![Value::Integer(300)]
            ]
        );
        assert_eq!(
            db.query("PRAGMA integrity_check")?.rows[0][0],
            Value::Text("ok".into())
        );
    }
    let mut add = db.prepare("UPDATE t SET x=x+?1 WHERE id<=?2")?;
    db.with_transaction(|tx| {
        tx.execute("SAVEPOINT s")?;
        assert_eq!(tx.execute_prepared_params(&mut add, (1, 3))?, 3);
        tx.execute("ROLLBACK TO s; RELEASE s")?;
        assert_eq!(tx.execute_prepared_params(&mut add, (2, 2))?, 2);
        Ok(())
    })?;
    assert_eq!(
        db.query("SELECT id FROM t WHERE x=14 ORDER BY id")?.rows,
        vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
    );
    Ok(())
}

#[test]
fn failed_unique_and_not_null_preserve_prior_statements() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,x INTEGER NOT NULL UNIQUE);INSERT INTO t VALUES(1,10),(2,20)")?;
    let mut set = db.prepare("UPDATE t SET x=?1 WHERE id<=?2")?;
    db.with_transaction(|tx| {
        tx.execute("INSERT INTO t VALUES(3,30)")?;
        assert!(tx.execute_prepared_params(&mut set, (42, 2)).is_err());
        assert!(
            tx.execute_prepared_params(&mut set, (Value::Null, 2))
                .is_err()
        );
        assert_eq!(tx.execute_prepared_params(&mut set, (11, 1))?, 1);
        Ok(())
    })?;
    assert_eq!(
        db.query("SELECT sum(x) FROM t")?.rows[0][0],
        Value::Integer(61)
    );
    Ok(())
}

#[test]
fn delete_replans_across_ddl_and_rollback() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,x INTEGER);CREATE INDEX ix ON t(x);
    INSERT INTO t VALUES(1,10),(2,20),(3,30);CREATE TABLE log(x)",
    )?;
    let mut del = db.prepare("DELETE FROM t WHERE id<=?1")?;
    db.with_transaction(|tx| {
        assert_eq!(tx.execute_prepared_params(&mut del, (0,))?, 0);
        tx.execute("CREATE INDEX ix2 ON t(x DESC,id)")?;
        assert_eq!(tx.execute_prepared_params(&mut del, (2,))?, 2);
        tx.execute("ROLLBACK")?;
        Ok(())
    })?;
    db.execute("ALTER TABLE t ADD COLUMN tag TEXT DEFAULT 'z';CREATE INDEX itag ON t(tag)")?;
    db.with_transaction(|tx| {
        assert_eq!(tx.execute_prepared_params(&mut del, (1,))?, 1);
        tx.execute(
            "CREATE TRIGGER audit AFTER DELETE ON t BEGIN INSERT INTO log VALUES(old.x); END;",
        )?;
        assert_eq!(tx.execute_prepared_params(&mut del, (2,))?, 1);
        Ok(())
    })?;
    assert_eq!(
        db.query("SELECT x FROM log")?.rows[0][0],
        Value::Integer(20)
    );
    assert_eq!(
        db.query("PRAGMA integrity_check")?.rows[0][0],
        Value::Text("ok".into())
    );
    Ok(())
}

#[test]
fn lending_all_classes_overflow_stop_and_error() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,k INTEGER,n,r REAL,s TEXT,b BLOB);
        CREATE INDEX cover ON t(k,n,r,s,b);",
    )?;
    let text = "hello".repeat(3000);
    let blob = vec![42_u8; 12000];
    let mut insert = db.prepare("INSERT INTO t VALUES(?1,?2,?3,?4,?5,?6)")?;
    let mut q = db.prepare("SELECT id,k,n,r,s,b FROM t WHERE k=?1")?;
    db.with_transaction(|tx| {
        for id in 1..=2 {
            tx.execute_prepared_params(
                &mut insert,
                (id, 5, Value::Null, 1.25, text.clone(), blob.clone()),
            )?;
        }
        q.bind(1, 5)?;
        let mut seen = 0;
        q.query_each_ref(tx, |row| {
            seen += 1;
            assert_eq!(row.columns(), ["id", "k", "n", "r", "s", "b"]);
            assert_eq!(row.len(), 6);
            assert!(!row.is_empty());
            assert_eq!(row.get(1)?, ValueRef::Integer(5));
            assert_eq!(row.get(2)?, ValueRef::Null);
            assert_eq!(row.get(3)?, ValueRef::Real(1.25));
            assert_eq!(row.get(4)?, ValueRef::Text(&text));
            assert_eq!(row.get(5)?, ValueRef::Blob(&blob));
            assert!(row.get(6).is_err());
            Ok(Break(()))
        })?;
        assert_eq!(seen, 1);
        assert_eq!(
            q.query_each_ref(tx, |_| Err(Error::Interrupt))
                .unwrap_err()
                .code(),
            ErrorCode::Interrupt
        );
        let expected = tx.query_prepared(&mut q)?.rows;
        let mut rows = Vec::new();
        q.query_each_ref(tx, |row| {
            rows.push(
                (0..row.len())
                    .map(|i| row.get(i).map(ValueRef::to_owned))
                    .collect::<Result<Vec<_>, _>>()?,
            );
            Ok(Continue(()))
        })?;
        assert_eq!(rows, expected);
        q.bind(1, 7)?;
        q.query_each_ref(tx, |_| panic!("empty seek"))?;
        tx.execute("DROP INDEX cover")?;
        q.bind(1, 5)?;
        q.query_each_ref(tx, |row| {
            assert_eq!(row.get(4)?, ValueRef::Text(&text));
            Ok(Break(()))
        })?;
        Ok(())
    })
}

#[test]
fn cooperative_cancel_and_resume() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,k INTEGER); CREATE INDEX ik ON t(k);
    WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<500) INSERT INTO t SELECT x,1 FROM c")?;
    let signal = db.interrupt_handle();
    let mut q = db.prepare("SELECT id,k FROM t WHERE k=?1")?;
    q.bind(1, 1)?;
    db.with_transaction(|tx| {
        let mut n = 0;
        let err = q
            .query_each_ref(tx, |_| {
                n += 1;
                signal.interrupt();
                Ok(Continue(()))
            })
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Interrupt);
        assert!((1..=64).contains(&n));
        assert_eq!(tx.query_prepared(&mut q)?.rows.len(), 500);
        Ok(())
    })?;
    db.set_progress_handler(40, || true);
    let err = db
        .query("SELECT sum(a.id) FROM t a CROSS JOIN t b")
        .unwrap_err();
    db.clear_progress_handler();
    assert_eq!(err.code(), ErrorCode::Interrupt);
    Ok(())
}
