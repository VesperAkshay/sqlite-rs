//! Public snapshot function contracts.
#![forbid(unsafe_code)]
use sqlite_core::{
    Database, Error, InterruptHandle, Limits, TableValuedFn, TvfContext, TvfCursor, Value,
    Value::Integer as I,
};
struct Matches(i64, Option<InterruptHandle>);
impl TableValuedFn for Matches {
    fn columns(&self) -> &'static [&'static str] {
        &["hit"]
    }
    fn accepts(&self, n: usize) -> bool {
        n == 1
    }
    fn open(&self, ctx: &mut TvfContext<'_>, args: &[Value]) -> Result<TvfCursor, Error> {
        let mut hits = vec![];
        let col = ctx.column_index("items", "key")?;
        ctx.scan("ITEMS", |id, row| {
            if let Some(h) = &self.1 {
                h.interrupt();
            }
            if row[col] == args[0] {
                hits.push(Ok(vec![I(id + self.0)]));
            }
            Ok(())
        })?;
        Ok(Box::new(hits.into_iter()))
    }
}
#[test]
fn snapshot() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute("CREATE TABLE items(key INTEGER); INSERT INTO items VALUES(1),(2); CREATE TABLE keys(k INTEGER); INSERT INTO keys VALUES(1),(3)")?;
    db.create_table_valued_function("Hits", Matches(0, None))?;
    let mut stmt = db.prepare("SELECT hit FROM hits(?) WHERE hit>0 ORDER BY hit DESC LIMIT 1")?;
    stmt.bind(1, 1)?;
    assert_eq!(db.query_prepared(&mut stmt)?.rows, [vec![I(1)]]);
    let results=db.execute("BEGIN; INSERT INTO items VALUES(1); SELECT k,hit FROM keys JOIN hits(k) ON 1 ORDER BY hit; ROLLBACK")?;
    assert!(results.iter().any(|r|matches!(r,sqlite_core::ExecutionResult::Query(q) if q.rows==[vec![I(1),I(1)],vec![I(1),I(3)]])));
    assert_eq!(
        db.query("SELECT k,hit FROM keys LEFT JOIN hits(k) ON 1 ORDER BY k")?
            .rows,
        [vec![I(1), I(1)], vec![I(3), Value::Null]]
    );
    db.create_table_valued_function("HITS", Matches(10, None))?;
    assert_eq!(db.query_prepared(&mut stmt)?.rows, [vec![I(11)]]);
    db.remove_table_valued_function("hits")?;
    assert!(db.query_prepared(&mut stmt).is_err());
    let h = db.interrupt_handle();
    db.create_table_valued_function("hits", Matches(0, Some(h)))?;
    assert!(matches!(
        db.query("SELECT * FROM hits(1)"),
        Err(Error::Interrupt)
    ));
    db.set_limits(Limits {
        max_row_bytes: 1,
        ..Limits::default()
    });
    assert!(matches!(
        db.query("SELECT * FROM hits(1)"),
        Err(Error::TooBig)
    ));
    Ok(())
}

struct Probe;
impl TableValuedFn for Probe {
    fn columns(&self) -> &'static [&'static str] {
        &["id", "term"]
    }
    fn accepts(&self, n: usize) -> bool {
        n == 1
    }
    fn open(&self, ctx: &mut TvfContext<'_>, args: &[Value]) -> Result<TvfCursor, Error> {
        let mut hits = vec![];
        let mut visit = |row: &[Value]| {
            hits.push(Ok(vec![row[1].clone(), row[0].clone()]));
            Ok(())
        };
        if args[0] == I(1) {
            ctx.scan_index_eq("idx", &[Value::Text("rust".into())], &mut visit)?;
        } else if args[0] == I(2) {
            ctx.scan_index_prefix("idx", "ru", &mut visit)?;
        } else {
            let term = ctx.column_index("docs", "term")?;
            ctx.scan_projected("docs", &[0, term], |_, r| {
                hits.push(Ok(r.iter().map(|v| (*v).to_owned()).collect()));
                Ok(())
            })?;
        }
        Ok(Box::new(hits.into_iter()))
    }
}
#[test]
fn projection_and_index() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.create_table_valued_function("probe", Probe)?;
    db.execute(
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, big BLOB, n INTEGER GENERATED ALWAYS AS(length(big)) VIRTUAL, term TEXT);
 CREATE INDEX idx ON docs(term,id);
 INSERT INTO docs(id,big,term) VALUES(1,zeroblob(16000),'rust'),(2,NULL,'z')",
    )?;
    let results = db.execute(
        "BEGIN;INSERT INTO docs(id,big,term) VALUES(3,NULL,'ruby');
 SELECT * FROM probe(2);ROLLBACK",
    )?;
    assert!(results.iter().any(|r|matches!(r,sqlite_core::ExecutionResult::Query(q) if q.rows.len()==2 && q.rows[0][0]==I(3))));
    assert_eq!(
        db.query("SELECT * FROM probe(1)")?.rows,
        db.query("SELECT * FROM probe(2)")?.rows
    );
    db.set_limits(Limits {
        max_row_bytes: 32,
        ..Limits::default()
    });
    assert_eq!(
        db.query("SELECT * FROM probe(0)")?.rows[0],
        [I(1), Value::Text("rust".into())]
    );
    Ok(())
}
