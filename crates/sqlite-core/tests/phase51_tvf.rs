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
