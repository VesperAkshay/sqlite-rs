# sqlite-rs

**A Rust-native, SQLite-compatible embedded relational database engine (`v0.4.0`).**

`sqlite-rs` reads and writes standard SQLite version 3 database files, rollback journals (`DELETE` mode), and write-ahead logs (`WAL` mode) using `#![forbid(unsafe_code)]` across the entire Rust workspace, verified against SQLite 3.55.0 through `120,000` simulated differential steps (`50,000` `DELETE` disk + `50,000` `WAL` disk + `20,000` `DELETE` memory), `6,808` CLI crash/I/O fault-injection boundary checks (`4,300` `DELETE` + `2,508` `WAL`), bidirectional interoperability, cache-coherence, and compaction suites.

> **Scope note**: Compatibility with SQLite's on-disk file format, rollback-journal, and `-wal` protocol does not make `sqlite-rs` a drop-in replacement for upstream `libsqlite3`. It implements an independent Rust SQL and embedding subset (`PreparedStatement` + `ToSql`, `CREATE`/`DROP`/`ALTER TABLE`, `CREATE`/`DROP INDEX`, `INSERT`, `UPDATE`, `DELETE`, `SELECT`, `[NOT] IN (...)`, `JOIN`, `GROUP BY`/`HAVING`, `ANALYZE`, `EXPLAIN QUERY PLAN`, diagnostic & WAL `PRAGMA`s including `journal_mode = WAL`, `wal_checkpoint`, `wal_autocheckpoint`, `VACUUM`, explicit transactions) and uses a safe in-process MVCC `WalIndex` without `unsafe` `mmap`-backed `-shm` shared memory (so concurrent multi-process simultaneous WAL access sharing `-shm` is out of scope, while clean cross-process `-wal` handoff with `sqlite3` is supported). Under `#![forbid(unsafe_code)]` (`std`-only whole-file locks), live concurrent multi-process access is guaranteed for `sqlite-rs <-> sqlite-rs`, while `sqlite-rs <-> upstream sqlite3` interoperability is quiescent/serialized (Unix `flock` and SQLite's POSIX `fcntl` byte-range locks live in separate lock tables and do not interlock). Foreign keys, triggers, views, `CHECK` constraints, CTEs (`WITH`), subqueries, window functions, `VACUUM INTO`, and SQLite's C API are not yet implemented. See [SQLite compatibility matrix](docs/compatibility-matrix.md).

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
| `sqlite-journal` | Rollback journal & Format 3 `-wal` encoding/decoding, LE/BE cumulative checksums, chunked pre-image appends, snapshot `WalIndex`, hot-journal & WAL recovery |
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
cargo run --locked --release -p sqlite-core --example scorecard_v040 -- --journal-mode delete --synchronous full
cargo run --locked --release -p sqlite-core --example scorecard_v040 -- --journal-mode wal --synchronous normal
```

## Performance highlights

> Windows x86_64 · `4096`-byte pages · `warmup = 3`, `measured = 11` runs (see [`benchmarks/baseline-v0.4.0.md`](benchmarks/baseline-v0.4.0.md))

### Suite A: `PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL`

| Workload | `sqlite-rs` Median | SQLite 3.55.0 C Median | Ratio |
|---|---:|---:|---:|
| `prepared_insert_2000_0idx` | 2.108 ms | 1.626 ms | **1.30×** |
| `prepared_insert_2000_1idx` | 5.051 ms | 2.238 ms | **2.26×** |
| `prepared_insert_2000_2idx` | 8.170 ms | 2.961 ms | **2.76×** |
| `prepared_indexed_point_x200` (autocommit) | 5.029 ms | 6.054 ms | **`0.83×`** ✓ faster |
| `prepared_point_x1000_in_tx` | 1.684 ms | 0.337 ms | **5.00×** (down from `86.52×` in `v0.3.0`) |
| `inner_join_indexed` | 0.048 ms | 0.029 ms | **1.66×** |
| `aggregate_group_by` | 0.216 ms | 0.321 ms | **`0.67×`** ✓ faster |
| `create_index_2000` | 4.330 ms | 1.300 ms | **3.33×** |
| `vacuum_after_50pct_delete` | 5.291 ms | 1.473 ms | **3.59×** |

### Suite B/C: `PRAGMA journal_mode = WAL` (`NORMAL` / `FULL`, `wal_autocheckpoint = 1000`)

- **In-tx point lookups & aggregations:** `prepared_point_x1000_in_tx` `1.856 ms` (`6.01×`, NORMAL) / `1.630 ms` (`5.29×`, FULL); `aggregate_group_by` `0.272 ms` (`0.99×`, NORMAL) / `0.277 ms` (`0.98×`, FULL).
- **Initial WAL v1 latency note:** `v0.4.0`'s initial `#![forbid(unsafe_code)]` WAL implementation prioritizes Format 3 byte-compatibility, in-process MVCC snapshot isolation (without `unsafe` `mmap`-backed `-shm`), and crash safety over peak WAL throughput. Without `-shm` or persistent `-wal` handle reuse, WAL autocommit reads (`prepared_indexed_point_x200`: `18.239 ms` vs. C `0.360 ms`) and WAL writes/checkpoints (`wal_checkpoint_truncate`: `8.338 ms` vs. C `0.740 ms`) currently carry higher per-transaction file validation/handle overhead than `DELETE` mode; targeted for `v0.5.0`.

## Roadmap

- **`v0.4.0` (shipped):** In-place borrowed binary-search index cursor (`prepared_point_x1000_in_tx` `21.0×` faster), SQLite Format 3 WAL mode (`journal_mode=WAL`), MVCC snapshot transactions, `PASSIVE`/`FULL`/`RESTART`/`TRUNCATE` checkpointing, `wal_autocheckpoint`, and table-column `COLLATE` inheritance.
- **`v0.5.0` (next):** Persistent WAL handle/validation latency optimization and expanded SQL surface (foreign keys, `WITH` / CTEs, subqueries, `CHECK` constraints).

## Documentation

- [Architecture overview](docs/architecture.md)
- [SQLite compatibility matrix](docs/compatibility-matrix.md)
- [Storage and file format](docs/storage-format.md)
- [CLI reference](docs/cli-reference.md)
- [Benchmark methodology & baselines](benchmarks/README.md)
- [License (MIT)](LICENSE) & [Notices](NOTICE.md)
