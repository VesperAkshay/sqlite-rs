# sqlite-rs-vec

Exact nearest-neighbor search over ordinary SQLite BLOBs. The only dependency
is `sqlite-rs-core`. This crate uses safe Rust and supports WebAssembly.

```rust
use sqlite_core::{Database, Error};
use sqlite_vec::{register, search_top_k, VectorF32};

fn main() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    register(&mut db)?;
    db.execute("CREATE TABLE docs(embedding BLOB);
                INSERT INTO docs VALUES(vec_f32('[3,4]')), (vec_f32('[0,1]'))")?;
    let query = VectorF32::from_slice(&[1., 0.])?;
    let hits = search_top_k(&mut db, "docs", "embedding", &query, 1, None)?;
    assert_eq!(hits[0].0, 1);
    Ok(())
}
```

Register once on each connection before using vector SQL or a schema that
references its functions. Keep the source column as a plain BLOB to read
its bytes in stock SQLite. Float vectors are packed little-endian f32.
Tagged i8 vectors carry a scale. Binary vectors store one bit per dimension
and require a multiple of eight dimensions.

See [vector formats and SQL examples](https://github.com/VesperAkshay/sqlite-rs/blob/main/docs/vector-format.md).
