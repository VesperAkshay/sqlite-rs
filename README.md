# sqlite-rs

**A Rust-native, SQLite-compatible embedded relational database engine (`v0.2.0`).**

`sqlite-rs` reads and writes standard SQLite version 3 database files and rollback journals (`DELETE` mode) using `#![forbid(unsafe_code)]` across the entire Rust workspace, verified against SQLite 3.55.0 through differential, interoperability, crash-recovery, cache-coherence, and compaction suites (`199` passing workspace tests).

> **Scope note**: Compatibility with SQLite's on-disk file format and rollback-journal protocol does not make `sqlite-rs` a drop-in replacement for upstream `libsqlite3`. It implements an independent Rust SQL and embedding subset (`PreparedStatement` + `ToSql`, `CREATE`/`DROP`/`ALTER TABLE`, `CREATE`/`DROP INDEX`, `INSERT`, `UPDATE`, `DELETE`, `SELECT`, `[NOT] IN (...)`, `JOIN`, `GROUP BY`/`HAVING`, `ANALYZE`, `EXPLAIN QUERY PLAN`, diagnostic `PRAGMA`s, `VACUUM`, explicit transactions) and does not yet implement WAL mode (`journal_mode=WAL`), foreign keys, triggers, views, `CHECK` constraints, CTEs (`WITH`), subqueries, window functions, `VACUUM INTO`, or SQLite's C API. See [SQLite compatibility matrix](docs/compatibility-matrix.md).

## Project principles

1. **Standard on-disk compatibility**: Reads and writes genuine SQLite Format 3 B-tree pages, overflow chains, multi-trunk freelist chains and page reuse, short-record `DEFAULT`s, `sqlite_schema`, `sqlite_stat1`, header metadata (`user_version`, `application_id`, `schema_cookie`, `change_counter`), and rollback journals.
2. **Pure Rust, zero external runtime dependencies**: Zero C libraries and zero third-party crates in `Cargo.lock` (MIT licensed; see [LICENSE](LICENSE) and [NOTICE.md](NOTICE.md)). External `sqlite3` is used solely as a development/test differential oracle.
3. **Strict safety & lints**: Enforces `#![forbid(unsafe_code)]`, `missing_docs = "warn"`, and `clippy::pedantic = "warn"`.
4. **Atomic multi-tree persistence, prepared reuse & warm-cache coherence**: Staged multi-tree `Pager::execute_mutations` batches with crash-safe rollback-journal recovery (including post-truncation `VACUUM` recovery), 5-state file locking, SQLite-compatible `[24..44)` change-counter/schema-cookie cache validation, reusable `PreparedStatement` plan caching with dual schema invalidation, and zero-allocation streaming projection/aggregation.

## Workspace crates

| Crate | Purpose |
|---|---|
| `sqlite-types` | SQLite file headers, B-tree page/cell encoding, records, varints, collations (`BINARY`, `NOCASE`, `RTRIM`), table & index B-tree cursors/mutators, Format 3 freelist, error codes |
| `sqlite-storage` | `DatabaseFile`, `MemoryPageStore`, `truncate_pages`, 5-state lock matrix (`Unlocked` → `Exclusive`), OS file locking, `busy_timeout` |
| `sqlite-pager` | Bounded LRU page cache, RAII `Page` / `PageMut` pin guards, dirty page tracking, atomic `execute_mutations` |
| `sqlite-journal` | Rollback journal header/record encoding/decoding, checksum verification, post-truncation hot-journal recovery |
| `sqlite-core` | SQL lexer/parser, `Catalog`, `sqlite_stat1` loader, logical & cost-based physical planner, `PreparedStatement`/`ToSql`, `DROP`/`ALTER`/`PRAGMA`/`VACUUM`, streaming executor, `Database` / `TransactionSession` APIs |
| `sqlite-cli` | Thin CLI crate providing the `sqlite-rs` binary and interactive REPL shell (`--mode`, `--nullvalue`, `--blob-mode`, `--readonly`, `--stats`, dot commands, multi-line transactions) |

## Quick start

### Install or run the CLI

```sh
cargo install --path crates/sqlite-cli --locked
sqlite-rs app.db
```

Or run directly from the workspace:

```sh
cargo run --bin sqlite-rs -- app.db
```

Batch, diagnostic, and maintenance execution:

```sh
sqlite-rs --mode table app.db "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO t VALUES (1, 'rust'); PRAGMA table_info(t); SELECT * FROM t;"
sqlite-rs -f script.sql app.db
sqlite-rs --readonly app.db "PRAGMA integrity_check; SELECT * FROM t;"
sqlite-rs app.db "VACUUM;"
```

### Rust library usage

See [crates/sqlite-core/examples/basic_usage.rs](crates/sqlite-core/examples/basic_usage.rs):

```rust
use sqlite_core::{Database, PageSize};

let mut db = Database::open_memory(PageSize::new(4096)?)?;
db.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT, priority INTEGER);")?;

let mut insert = db.prepare("INSERT INTO tasks VALUES (?, :title, :priority);")?;
db.with_transaction(|tx| {
    insert.bind(1, 1_i64)?.bind_named(":title", "audit v0.2.0")?.bind_named(":priority", 1_i64)?;
    tx.execute_prepared(&mut insert)?;
    Ok(())
})?;

let mut select = db.prepare("SELECT id, title FROM tasks WHERE priority = :p;")?;
select.bind_named(":p", 1_i64)?;
let (result, stats) = db.query_prepared_with_stats(&mut select)?;
```

Run the example:

```sh
cargo run --locked -p sqlite-core --example basic_usage
```

## Build, test, and benchmark

Requires stable Rust (`rust-toolchain.toml`) and a `sqlite3` binary (`SQLITE3_BIN`, `upstream/sqlite-build/sqlite3(.exe)`, or `sqlite3` on `PATH`) for differential/interop integration tests (`tests/fixtures/` holds bundled read-only oracle DB files):

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo run --locked --release -p sqlite-core --example bench_suite
```

## Documentation

- [Architecture overview](docs/architecture.md)
- [SQLite compatibility matrix](docs/compatibility-matrix.md)
- [Storage and file format](docs/storage-format.md)
- [CLI reference](docs/cli-reference.md)
- [Benchmark methodology & baselines](benchmarks/README.md)
- [License (MIT)](LICENSE) & [Notices](NOTICE.md)
