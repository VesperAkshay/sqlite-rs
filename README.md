# sqlite-rs

**A Rust-native, SQLite-compatible embedded relational database engine (`v0.3.0`).**

`sqlite-rs` reads and writes standard SQLite version 3 database files and rollback journals (`DELETE` mode) using `#![forbid(unsafe_code)]` across the entire Rust workspace, verified against SQLite 3.55.0 through `70,000` simulated differential steps, `4,144` crash/I/O fault-injection boundary checks, bidirectional interoperability, cache-coherence, and compaction suites (`233` passing default workspace tests + `4` exhaustive fault-sweep tests).

> **Scope note**: Compatibility with SQLite's on-disk file format and rollback-journal protocol does not make `sqlite-rs` a drop-in replacement for upstream `libsqlite3`. It implements an independent Rust SQL and embedding subset (`PreparedStatement` + `ToSql`, `CREATE`/`DROP`/`ALTER TABLE`, `CREATE`/`DROP INDEX`, `INSERT`, `UPDATE`, `DELETE`, `SELECT`, `[NOT] IN (...)`, `JOIN`, `GROUP BY`/`HAVING`, `ANALYZE`, `EXPLAIN QUERY PLAN`, diagnostic `PRAGMA`s, `VACUUM`, explicit transactions) and does not yet implement WAL mode (`journal_mode=WAL`), foreign keys, triggers, views, `CHECK` constraints, CTEs (`WITH`), subqueries, window functions, `VACUUM INTO`, or SQLite's C API. See [SQLite compatibility matrix](docs/compatibility-matrix.md).

## Project principles

1. **Standard on-disk compatibility**: Reads and writes genuine SQLite Format 3 B-tree pages, overflow chains, multi-trunk freelist chains and page reuse, short-record `DEFAULT`s, `sqlite_schema`, `sqlite_stat1`, header metadata (`user_version`, `application_id`, `schema_cookie`, `change_counter`), and rollback journals.
2. **Pure Rust, zero external runtime dependencies**: Zero C libraries and zero third-party crates in `Cargo.lock` (MIT licensed; see [LICENSE](LICENSE) and [NOTICE.md](NOTICE.md)). External `sqlite3` is used solely as a development/test differential oracle.
3. **Strict safety & lints**: Enforces `#![forbid(unsafe_code)]`, `missing_docs = "warn"`, and `clippy::pedantic = "warn"`.
4. **Deterministic simulation, crash-safe writes & prepared reuse**: Seeded differential & fault-injection simulator (`sqlite-sim`) with volatile/durable crash modeling; zero-decode raw-cell index mutations, byte-range statement undo patches, rightmost-leaf append + `balance_quick`, contiguous commit writes and chunked journal appends (`DELETE` + `synchronous=FULL`), 5-state file locking, SQLite-compatible `[24..44)` change-counter/schema-cookie cache validation, reusable `PreparedStatement` plan caching, and zero-allocation streaming projection/aggregation.

## Workspace crates

| Crate | Purpose |
|---|---|
| `sqlite-types` | SQLite file headers, B-tree page/cell encoding, records, varints, collations (`BINARY`, `NOCASE`, `RTRIM`), table & index B-tree cursors/mutators, Format 3 freelist, error codes |
| `sqlite-storage` | `DatabaseFile`, `MemoryPageStore`, contiguous page writes, `truncate_pages`, 5-state lock matrix (`Unlocked` → `Exclusive`), OS file locking, `busy_timeout` |
| `sqlite-pager` | Bounded LRU page cache, RAII `Page` / `PageMut` pin guards, dirty page tracking, byte-range statement undo, atomic `execute_mutations` |
| `sqlite-journal` | Rollback journal header/record encoding/decoding, chunked pre-image appends, checksum verification, post-truncation hot-journal recovery |
| `sqlite-core` | SQL lexer/parser, `Catalog`, `sqlite_stat1` loader, logical & cost-based physical planner, `PreparedStatement`/`ToSql`, `DROP`/`ALTER`/`PRAGMA`/`VACUUM`, streaming executor, `Database` / `TransactionSession` APIs |
| `sqlite-cli` | Thin CLI crate providing the `sqlite-rs` binary and interactive REPL shell (`--mode`, `--nullvalue`, `--blob-mode`, `--readonly`, `--stats`, dot commands, multi-line transactions) |
| `sqlite-sim` | Deterministic SQL workload generator, SQLite `3.55.0` differential oracle, ddmin trace shrinker, volatile/durable/torn-write crash & `TransientIo` fault simulator |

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
    insert.bind(1, 1_i64)?.bind_named(":title", "audit v0.3.0")?.bind_named(":priority", 1_i64)?;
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
cargo run --locked --release -p sqlite-core --example scorecard_v030
```

## Performance highlights

> Windows x86_64 · `4096`-byte pages · `PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL` · `warmup = 3`, `measured = 11` runs (see [`benchmarks/baseline-v0.3.0.md`](benchmarks/baseline-v0.3.0.md))

| Workload | `sqlite-rs` Median | SQLite 3.55.0 C Median | Ratio |
|---|---:|---:|---:|
| `prepared_insert_2000_0idx` | 2.487 ms | 2.016 ms | **1.23×** |
| `prepared_insert_2000_1idx` | 4.324 ms | 2.581 ms | **1.68×** |
| `prepared_insert_2000_2idx` | 6.522 ms | 3.061 ms | **2.13×** |
| `prepared_indexed_point_x200` (autocommit) | 17.835 ms | 22.796 ms | **`0.78×`** ✓ faster |
| `inner_join_indexed` | 0.106 ms | 0.108 ms | **`0.98×`** ✓ faster |
| `aggregate_group_by` | 0.328 ms | 0.372 ms | **`0.88×`** ✓ faster |
| `create_index_2000` | 3.911 ms | 1.735 ms | **2.25×** |
| `vacuum_after_50pct_delete` | 4.635 ms | 2.264 ms | **2.05×** |
| `prepared_point_x1000_in_tx` | 35.387 ms | 0.409 ms | **86.52×** (known; see note) |

> **Known limitation (`prepared_point_x1000_in_tx`):** Eager per-page payload copy + `Vec<Vec<Value>>` decoding in `crates/sqlite-types/src/btree/cursor.rs` (`seek_index_range_page`). Root cause documented in `baseline-v0.3.0.md §3`. Deferred to `v0.4.0` as the primary read-path optimization target.

## v0.4.0 roadmap

- **WAL mode** (`journal_mode=WAL`): write-ahead logging for concurrent readers + single writer without blocking reads.
- **In-place borrowed binary-search index cursor:** replace `seek_index_range_page`'s eager heap `Vec` decoding with a zero-copy cell-pointer binary search on `&[u8]` (eliminating the `86.52×` read-path gap).
- Expanded SQL surface: foreign keys, `WITH` / CTEs, subqueries, `CHECK` constraints.

## Documentation

- [Architecture overview](docs/architecture.md)
- [SQLite compatibility matrix](docs/compatibility-matrix.md)
- [Storage and file format](docs/storage-format.md)
- [CLI reference](docs/cli-reference.md)
- [Benchmark methodology & baselines](benchmarks/README.md)
- [License (MIT)](LICENSE) & [Notices](NOTICE.md)
