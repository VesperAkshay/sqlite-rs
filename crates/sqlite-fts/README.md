# sqlite-rs-fts

Native BM25 search over ordinary SQLite tables with a transactional trigger
log. Only `sqlite-rs-core` is required at runtime. Register `sqlite-rs-vec` on
the same connection to add vector retrieval and reciprocal rank fusion.

```rust
use sqlite_core::{Database, Error};
use sqlite_fts::{FtsConfig, FtsIndex, register};

fn main() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    register(&mut db)?;
    db.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")?;
    let index = FtsIndex::create(&mut db, FtsConfig::new("manual", "docs", &["body"]))?;
    db.execute("INSERT INTO docs VALUES(1, 'Rust and SQLite')")?;
    let hits = db.query("SELECT rowid,score FROM bm25_search('manual','rust',10)")?;
    assert_eq!(hits.rows.len(), 1);
    index.sync(&mut db)?;
    Ok(())
}
```

A higher score ranks first. Call `sync` regularly to fold dirty rows into
the durable index. Use `FtsIndex::open("manual")?` after reopening a database.

See the [format and hybrid search guide](https://github.com/VesperAkshay/sqlite-rs/blob/main/docs/search-and-hybrid.md).
