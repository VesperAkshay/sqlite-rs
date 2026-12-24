# Storage and runtime controls (0.10.0)

These examples use sqlite-rs-core 0.10.0. See the [upgrade notes](../CHANGELOG.md) when moving from 0.9.

## Named databases

```rust
use sqlite_core::{Database, EngineError, MemoryVfs, OpenOptions};
use std::sync::Arc;

fn example() -> Result<(), EngineError> {
    let files = Arc::new(MemoryVfs::new());
    let mut db = OpenOptions::new().vfs(files.clone()).open("example.db")?;
    db.execute("PRAGMA journal_mode=WAL; CREATE TABLE item(id INTEGER PRIMARY KEY);")?;
    db.execute("INSERT INTO item VALUES(1);")?;
    let image = db.serialize()?;
    let mut copy = Database::deserialize(&image)?;
    assert_eq!(copy.query("SELECT * FROM item")?.rows.len(), 1);
    drop(db);
    let mut reopened = OpenOptions::new().vfs(files).open("example.db")?;
    assert_eq!(reopened.query("SELECT * FROM item")?.rows.len(), 1);
    Ok(())
}
```

Configure the connection before calling `vfs`. The adapter opens the main database, rollback journal and WAL in the same namespace. Each new `MemoryVfs` is isolated. Clones share files. Keep the filesystem alive to retain contents. Virtual connections default to memory-only temporary storage. A successful memory sync does not provide persistence across process exits. Use the default native open path for coordinated multi-process disk access.

`serialize` reads the committed snapshot at a single read mark, including committed WAL pages. The returned standalone image uses rollback header versions and needs no WAL sidecar. It costs memory proportional to the database size. Import copies the input, validates the header and opens its schema. A valid header alone cannot establish that all B-trees are intact. Use `PRAGMA integrity_check` for a full inspection.

## Locking

`PRAGMA locking_mode=EXCLUSIVE` requests retained locks. In rollback mode a read alone need not take an exclusive lock. A write promotes the lock. In WAL a read can promote it. Other connections can see `Busy` until the owner closes or switches to `NORMAL` and completes a database access. Use this mode only for a database with one active owner.

If the connection entered WAL while already exclusive, first switch to `journal_mode=DELETE` before returning the pager to normal locking. The unqualified getter reports the connection default, while `PRAGMA main.locking_mode` reports the pager mode.

## Execution budgets

```rust
use sqlite_core::{Database, EngineError, Limits};
use std::time::{Duration, Instant};

fn example() -> Result<(), EngineError> {
    let mut db = Database::open_in_memory()?;
    db.set_limits(Limits { max_sql_length: 64 * 1024, ..Limits::default() });
    let start = Instant::now();
    db.set_progress_handler(1000, move || start.elapsed() > Duration::from_secs(1));
    let result = db.query("SELECT 1");
    db.clear_progress_handler();
    result?;
    Ok(())
}
```

Return `true` to cancel. The interval counts engine checks, so it does not correspond to SQLite VM instructions or elapsed time. A cloned `interrupt_handle()` can call `interrupt()` on a different thread. A pending signal is consumed at the next check. Checks are cooperative and cannot preempt blocking OS calls. A callback should not re-enter its own connection.

| Budget | Default | Enforcement |
|---|---:|---|
| SQL length | 1,000,000,000 bytes | Before tokenization |
| Expression depth | 1,000 | Conservative parser guards also cap nested parentheses and CASE at 32, unary chains at 64 and operator chains at 256 |
| Recursive CTE depth | 10,000 | Recursive iterations, with an independent one-million-row ceiling |
| Trigger depth | 64 | Nested trigger invocations, capped at 64 |
| Row bytes | 1,000,000,000 | Payload budget, counting text and blobs by length and numeric values as eight bytes |
| Page count | 4,294,967,294 | Growth checked before transaction commit |

These budgets do not provide an OS memory sandbox. Page growth is checked at commit and some expressions allocate before result checks. Set operator memory limits separately and isolate untrusted workloads.

## Bare WebAssembly

Build with `cargo check --locked --offline --target wasm32-unknown-unknown -p sqlite-rs-core`. File-based constructors are native-only. Use an in-memory database or a custom virtual filesystem. Bare WASM has no blocking busy wait. Supply `PlatformHooks` for UTC milliseconds and entropy. Without hooks the bare WASM clock starts at the Unix epoch and the built-in random source is unsuitable for secrets.

## Borrowing prepared rows

Use `query_each_ref` inside `with_transaction` when the caller consumes a row immediately.
Bind the parameters first. The callback sees a `RowRef` with zero-based columns in
projection order. Copy only the values you need after the callback returns.

```rust
use sqlite_core::{Database, Error, ValueRef};
use std::ops::ControlFlow;

fn main() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, name TEXT);
                CREATE INDEX names ON t(k, name);
                INSERT INTO t VALUES(1, 7, 'Ada')")?;
    let mut stmt = db.prepare("SELECT name FROM t WHERE k = ?1")?;
    stmt.bind(1, 7)?;
    db.with_transaction(|tx| {
        stmt.query_each_ref(tx, |row| {
            if let ValueRef::Text(name) = row.get(0)? {
                println!("{name}");
            }
            Ok(ControlFlow::Continue(()))
        })
    })
}
```

Return `ControlFlow::Break(())` to stop visiting rows or return an error to propagate
it to the caller. An empty result makes no callbacks. Column names are available
through `row.columns()`. The statement must belong to the same database as the transaction.

A simple equality seek on a covering index reuses the compiled header and record
scratch space. With a warm cache and small local integer keys the callback can read
the page without allocating result vectors or copying strings and blobs. Overflow
assembly, complex keys, wide trees and cold caches can still require allocation.
Other SELECTs materialize their result before iteration, so early exit there saves
callback work only. The owned query API remains available for retaining entire rows.

Set `SQLITE_RS_BENCH_LENDING=1` for the lending version of the release scorecard's
`prepared_point_x1000_in_tx` workload. Unset it for the owned comparison.
