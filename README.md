# sqlite-rs

**A Rust-native, SQLite-compatible embedded relational database engine (`v0.1.0`).**

`sqlite-rs` reads and writes standard SQLite version 3 database files and rollback journals (`DELETE` mode) using `#![forbid(unsafe_code)]` across the entire Rust workspace, verified against SQLite 3.55.0 through differential, interoperability, crash-recovery, and concurrency suites (`148` passing workspace tests).

> **Scope note**: Compatibility with SQLite's on-disk file format and rollback-journal protocol does not make `sqlite-rs` a drop-in replacement for upstream `libsqlite3`. It implements an independent Rust SQL subset (`CREATE TABLE`, `CREATE [UNIQUE] INDEX`, `INSERT`, `UPDATE`, `DELETE`, `SELECT`, `JOIN`, `GROUP BY`/`HAVING`, `ANALYZE`, `EXPLAIN QUERY PLAN`, explicit transactions) and does not yet implement WAL mode, foreign keys, triggers, views, `DROP`/`ALTER TABLE`, or SQLite's C API. See [SQLite compatibility matrix](docs/compatibility-matrix.md).

## Project principles

1. **Standard on-disk compatibility**: Reads and writes genuine SQLite format 3 B-tree pages, overflow chains, freelist trunks/leaves, `sqlite_schema`, `sqlite_stat1`, header change-counters, and rollback journals.
2. **Pure Rust, zero external runtime dependencies**: Zero C libraries and zero third-party crates in `Cargo.lock` (MIT licensed; see [LICENSE](LICENSE) and [NOTICE.md](NOTICE.md)). External `sqlite3` is used solely as a development/test differential oracle.
3. **Strict safety & lints**: Enforces `#![forbid(unsafe_code)]`, `missing_docs = "warn"`, and `clippy::pedantic = "warn"`.
4. **Atomic multi-tree persistence & warm-cache coherence**: Staged multi-tree `Pager::execute_mutations` batches with rollback-journal crash recovery, 5-state file locking, SQLite-compatible `[24..44)` change-counter/schema-cookie cache validation, and borrowed streaming projection/aggregation.

## Workspace crates

| Crate | Purpose |
|---|---|
| `sqlite-types` | SQLite file headers, B-tree page/cell encoding, records, varints, collations (`BINARY`, `NOCASE`, `RTRIM`), table & index B-tree cursors/mutators, freelist, error codes |
| `sqlite-storage` | `DatabaseFile`, `MemoryPageStore`, 5-state lock matrix (`Unlocked` → `Exclusive`), OS file locking, `busy_timeout` |
| `sqlite-pager` | Bounded LRU page cache, RAII `Page` / `PageMut` pin guards, dirty page tracking, atomic `execute_mutations` |
| `sqlite-journal` | Rollback journal header/record encoding/decoding, checksum verification, hot-journal recovery |
| `sqlite-core` | SQL lexer/parser, `Catalog`, `sqlite_stat1` loader, logical & cost-based physical planner, expression evaluator, joins, aggregates, `Database` / `TransactionSession` APIs |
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

Batch and piped execution:

```sh
sqlite-rs --mode table app.db "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO t VALUES (1, 'rust'); SELECT * FROM t;"
sqlite-rs -f script.sql app.db
sqlite-rs --readonly app.db "SELECT * FROM t;"
```

### Rust library usage

See [crates/sqlite-core/examples/basic_usage.rs](crates/sqlite-core/examples/basic_usage.rs):

```rust
use sqlite_core::{Database, PageSize};

let mut db = Database::open_memory(PageSize::new(4096)?)?;
db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'ok');")?;
let result = db.query("SELECT id, v FROM t;")?;
```

Run the example:

```sh
cargo run --example basic_usage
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
