//! Connection extension contracts.
#![forbid(unsafe_code)]
use Value::{Integer as I, Text as T};
use sqlite_core::{
    AggregateFunction, Database, Error, FunctionFlags as Flags, UpdateAction, Value, ValueRef,
};
use std::sync::{Arc, Mutex};
fn send<T: Send>(_: &T) {}
#[test]
fn scalar_dispatch_and_invalidation() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    send(&db);
    let mut stmt = db.prepare("SELECT length('abc')")?;
    assert_eq!(db.query_prepared(&mut stmt)?.rows[0][0], I(3));
    db.create_scalar_function("LENGTH", 1, Flags::NONE, |_| Ok(I(7)))?;
    assert_eq!(db.query_prepared(&mut stmt)?.rows[0][0], I(7));
    db.remove_function("length", 1)?;
    assert_eq!(db.query_prepared(&mut stmt)?.rows[0][0], I(3));
    db.create_scalar_function("testfn", -1, Flags::NONE, |a| {
        Ok(I(i64::try_from(a.len()).unwrap()))
    })?;
    db.create_scalar_function("TestFn", 1, Flags::NONE, |_| Ok(I(42)))?;
    assert_eq!(
        db.query("SELECT testfn(),TESTFN(1),testfn(1,2)")?.rows[0],
        [I(0), I(42), I(2)]
    );
    let mut stmt = db.prepare("SELECT testfn(1)")?;
    db.create_scalar_function("testfn", 1, Flags::NONE, |_| {
        Err(Error::Execution("intentional".into()))
    })?;
    assert!(
        db.query_prepared(&mut stmt)
            .unwrap_err()
            .to_string()
            .contains("intentional")
    );
    db.remove_function("testfn", 1)?;
    assert_eq!(db.query_prepared(&mut stmt)?.rows[0][0], I(1));
    db.remove_function("testfn", -1)?;
    assert!(db.query_prepared(&mut stmt).is_err());
    Ok(())
}
#[test]
fn deterministic_schema() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute("CREATE TABLE t(x INTEGER)")?;
    let ddl = [
        "CREATE TABLE g(x INTEGER,y INTEGER GENERATED ALWAYS AS (inc(x)) STORED)",
        "CREATE INDEX ix ON t(inc(x))",
        "CREATE INDEX ip ON t(x) WHERE inc(x)>0",
    ];
    db.create_scalar_function("inc", 1, Flags::NONE, |_| Ok(I(0)))?;
    for sql in ddl {
        assert!(db.execute(sql).is_err(), "{sql}");
    }
    db.create_scalar_function("inc", 1, Flags::DETERMINISTIC, |a| {
        Ok(if let ValueRef::Integer(x) = a[0] {
            I(x + 1)
        } else {
            Value::Null
        })
    })?;
    for sql in ddl {
        db.execute(sql)?;
    }
    db.execute("INSERT INTO g(x) VALUES(4); INSERT INTO t VALUES(9)")?;
    assert_eq!(db.query("SELECT y FROM g")?.rows[0][0], I(5));
    assert_eq!(
        db.query("SELECT x FROM t WHERE inc(x)=10")?.rows[0][0],
        I(9)
    );
    Ok(())
}
#[derive(Default)]
struct Total(i64);
impl AggregateFunction for Total {
    fn step(&mut self, a: &[ValueRef<'_>]) -> Result<(), Error> {
        if let ValueRef::Integer(n) = a[0] {
            if n < 0 {
                return Err(Error::Execution("negative input".into()));
            }
            self.0 += n;
        }
        Ok(())
    }
    fn finalize(self: Box<Self>) -> Result<Value, Error> {
        Ok(I(self.0))
    }
}
#[test]
fn aggregate_dispatch() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.create_aggregate_function("tally", 1, Flags::NONE, Total::default)?;
    db.execute("CREATE TABLE t(k,v);INSERT INTO t VALUES(1,2),(1,2),(1,3),(2,4)")?;
    assert_eq!(db.query("SELECT k,tally(DISTINCT v),tally(v) FILTER(WHERE v<3) FROM t GROUP BY k HAVING tally(v)>4")?.rows,vec![vec![I(1),I(5),I(4)]]);
    assert_eq!(db.query("SELECT tally(v) FROM t WHERE 0")?.rows[0][0], I(0));
    assert!(
        db.query("SELECT tally(-1) FROM t")
            .unwrap_err()
            .to_string()
            .contains("negative input")
    );
    assert!(db.query("SELECT tally(v) OVER () FROM t").is_err());
    db.set_max_operator_memory(1);
    assert!(matches!(
        db.query("SELECT tally(v) FROM t"),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    Ok(())
}
fn rev(a: &str, b: &str) -> std::cmp::Ordering {
    b.to_ascii_lowercase().cmp(&a.to_ascii_lowercase())
}
#[test]
fn collation_operators() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.create_collation("Rev", rev)?;
    db.execute("CREATE TABLE t(x TEXT COLLATE rev); INSERT INTO t VALUES('A'),('a'),('z'); CREATE INDEX ix ON t(x COLLATE REV)")?;
    let plan = db.query("EXPLAIN QUERY PLAN SELECT x FROM t WHERE x='a'")?;
    assert!(format!("{plan:?}").contains("ix"), "{plan:?}");
    assert_eq!(
        db.query("SELECT x,count(*) FROM t GROUP BY x ORDER BY x")?
            .rows,
        vec![vec![T("z".into()), I(1)], vec![T("A".into()), I(2)]]
    );
    assert_eq!(
        db.query("SELECT min(x),max(x),count(DISTINCT x) FROM t")?
            .rows[0],
        [T("z".into()), T("A".into()), I(2)]
    );
    assert_eq!(db.query("SELECT DISTINCT x FROM t")?.rows.len(), 2);
    assert_eq!(db.query("SELECT x FROM t WHERE x='a'")?.rows.len(), 2);
    assert_eq!(
        db.query("SELECT x FROM t WHERE x COLLATE BINARY='a'")?
            .rows
            .len(),
        1
    );
    assert_eq!(
        db.query("SELECT count(*) FROM t l JOIN t r ON l.x=r.x")?
            .rows[0][0],
        I(5)
    );
    assert_eq!(
        db.query("PRAGMA integrity_check")?.rows[0][0],
        T("ok".into())
    );
    db.execute("CREATE TABLE u(x TEXT);CREATE UNIQUE INDEX ux ON u(x COLLATE REV);INSERT INTO u VALUES('A')")?;
    let plan = db.query("EXPLAIN QUERY PLAN SELECT x FROM u WHERE x COLLATE rev='a'")?;
    assert!(format!("{plan:?}").contains("ux"), "{plan:?}");
    assert!(db.execute("INSERT INTO u VALUES('a')").is_err());
    assert_eq!(db.query("SELECT x FROM u WHERE x='a'")?.rows.len(), 0);
    assert_eq!(
        db.query("SELECT x FROM u WHERE x COLLATE rev='a'")?
            .rows
            .len(),
        1
    );
    Ok(())
}
#[test]
fn collation_reopen() -> Result<(), Error> {
    let path = std::env::temp_dir().join(format!("collation-{}.db", std::process::id()));
    let mut db = Database::open_or_create(&path, sqlite_core::PageSize::new(4096)?)?;
    db.create_collation("Rev", rev)?;
    db.execute("CREATE TABLE t(a TEXT COLLATE rev);CREATE INDEX ix ON t(a);INSERT INTO t VALUES('a'),('z')")?;
    drop(db);
    let mut db = Database::open(&path)?;
    let err = db.query("SELECT * FROM t").unwrap_err();
    assert!(
        err.to_string().contains("no such collation sequence: rev"),
        "{err}"
    );
    db.create_collation("REV", rev)?;
    let mut stmt = db.prepare("SELECT a FROM t ORDER BY a COLLATE rev")?;
    assert_eq!(db.query_prepared(&mut stmt)?.rows[0][0], T("z".into()));
    db.remove_collation("rev")?;
    assert!(db.query_prepared(&mut stmt).is_err());
    drop(db);
    std::fs::remove_file(path).unwrap();
    Ok(())
}
#[test]
fn hooks() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute("PRAGMA foreign_keys=ON;CREATE TABLE p(id INTEGER PRIMARY KEY,v INTEGER);CREATE TABLE c(id INTEGER PRIMARY KEY,pid INTEGER REFERENCES p(id) ON DELETE CASCADE);CREATE TRIGGER tr AFTER INSERT ON p BEGIN INSERT INTO c VALUES(10,new.id); END;")?;
    let log = Arc::new(Mutex::new(Vec::new()));
    let events = log.clone();
    db.set_update_hook(Some(move |a: UpdateAction, s: &str, t: &str, id: i64| {
        events.lock().unwrap().push(format!("{a:?} {s}.{t} {id}"));
    }));
    let events = log.clone();
    db.set_commit_hook(Some(move || {
        events.lock().unwrap().push("commit".into());
        Ok(())
    }));
    let events = log.clone();
    db.set_rollback_hook(Some(move || events.lock().unwrap().push("rollback".into())));
    db.execute("INSERT INTO p VALUES(1,2);UPDATE p SET v=4;INSERT INTO p VALUES(1,6) ON CONFLICT(id) DO UPDATE SET v=excluded.v;DELETE FROM p")?;
    let events = log.lock().unwrap().clone();
    for event in [
        "Insert main.p 1",
        "Insert main.c 10",
        "Delete main.p 1",
        "Delete main.c 10",
    ] {
        assert!(events.iter().any(|e| e == event), "{events:?}");
    }
    assert_eq!(
        events.iter().filter(|s| *s == "Update main.p 1").count(),
        2,
        "{events:?}"
    );
    assert!(!events.contains(&"rollback".into()));
    assert!(events.contains(&"commit".into()));
    log.lock().unwrap().clear();
    db.execute(
        "BEGIN;INSERT INTO p VALUES(2,1);SAVEPOINT a;UPDATE p SET v=1;ROLLBACK TO a;COMMIT;",
    )?;
    assert!(!log.lock().unwrap().contains(&"rollback".into()));
    db.execute("BEGIN;UPDATE p SET v=9;ROLLBACK")?;
    db.set_commit_hook(Some(|| Err(Error::Execution("veto".into()))));
    assert!(db.execute("DELETE FROM p").is_err());
    assert_eq!(db.query("SELECT v FROM p")?.rows[0][0], I(1));
    assert_eq!(
        log.lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "rollback")
            .count(),
        2
    );
    db.clear_hooks();
    Ok(())
}

#[test]
fn prepared_and_attached_hooks() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,v TEXT UNIQUE);CREATE TABLE w(k TEXT PRIMARY KEY) WITHOUT ROWID")?;
    let mut stmt = db.prepare("INSERT OR REPLACE INTO t VALUES(1,'a')")?;
    db.execute_prepared(&mut stmt)?;
    let log = Arc::new(Mutex::new(Vec::new()));
    let events = log.clone();
    db.set_update_hook(Some(move |a: UpdateAction, s: &str, t: &str, id: i64| {
        events.lock().unwrap().push(format!("{a:?} {s}.{t} {id}"));
    }));
    let events = log.clone();
    db.set_rollback_hook(Some(move || events.lock().unwrap().push("rollback".into())));
    db.execute_prepared(&mut stmt)?;
    db.execute("INSERT INTO w VALUES('x'); BEGIN; SELECT * FROM t; ROLLBACK;")?;
    assert!(
        db.execute("BEGIN;INSERT OR ROLLBACK INTO t VALUES(1,'x');COMMIT")
            .is_err()
    );
    assert_eq!(
        *log.lock().unwrap(),
        ["Insert main.t 1", "rollback", "rollback"]
    );
    db.execute("ATTACH ':memory:' AS aux;CREATE TABLE aux.s(id INTEGER PRIMARY KEY)")?;
    db.set_commit_hook(Some(|| Err(Error::Execution("abort".into()))));
    assert!(db.execute("INSERT INTO aux.s VALUES(7)").is_err());
    assert_eq!(db.query("SELECT count(*) FROM aux.s")?.rows[0][0], I(0));
    assert_eq!(&log.lock().unwrap()[3..], ["Insert aux.s 7", "rollback"]);
    Ok(())
}
#[test]
fn explicit_collation_and_replacement() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute("CREATE TABLE a(x TEXT);INSERT INTO a VALUES('a'),('z'),('A')")?;
    assert!(db.query("SELECT x FROM a ORDER BY x COLLATE rev").is_err());
    db.create_collation("rev", rev)?;
    let mut stmt = db.prepare("SELECT x FROM a ORDER BY x COLLATE rev")?;
    assert_eq!(db.query_prepared(&mut stmt)?.rows[0][0], T("z".into()));
    db.create_collation("REV", str::cmp)?;
    assert_eq!(db.query_prepared(&mut stmt)?.rows[0][0], T("A".into()));
    db.create_collation("rev", rev)?;
    db.execute("CREATE INDEX ix ON a(x COLLATE rev)")?;
    assert_eq!(
        db.query("SELECT x FROM a WHERE x COLLATE rev < 'A'")?.rows,
        vec![vec![T("z".into())]]
    );
    assert_eq!(
        db.query("SELECT x FROM a WHERE x='a' COLLATE rev")?
            .rows
            .len(),
        2
    );
    assert_eq!(
        db.query("SELECT x FROM a ORDER BY x")?.rows[0][0],
        T("A".into())
    );
    assert_eq!(
        db.query("SELECT x FROM a ORDER BY x COLLATE rev")?.rows[0][0],
        T("z".into())
    );
    assert_eq!(
        db.query("SELECT count(*) FROM a l JOIN a r ON l.x COLLATE rev=r.x")?
            .rows[0][0],
        I(5)
    );
    Ok(())
}
