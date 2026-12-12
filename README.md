# sqlite-rs

**A Rust-native, SQLite-compatible embedded relational database engine (`v0.6.0`).**

`sqlite-rs` reads and writes standard SQLite version 3 database files, rollback journals (`DELETE` mode), and write-ahead logs (`WAL` mode) using `#![forbid(unsafe_code)]` across the entire Rust workspace, verified through `120,000` simulated differential steps (`50,000` `DELETE` disk + `50,000` `WAL` disk + `20,000` `DELETE` memory), `3,772` CLI crash/I/O fault-injection boundary cases (`DELETE` + `WAL`), bidirectional interoperability, multi-process concurrency, cache-coherence, and compaction suites.

> **Scope note**: Compatibility with SQLite's on-disk file format, rollback-journal, and `-wal` protocol does not make `sqlite-rs` a drop-in replacement for upstream `libsqlite3`. It implements an independent Rust SQL and embedding subset (`OpenOptions`, `PreparedStatement`, `Params`/`params![]`, `Rows`/`MappedRows`, `FromSql`, closure transactions, nested `SAVEPOINT` / `Savepoint` RAII guards, `CREATE`/`DROP`/`ALTER TABLE` with `UNIQUE`/`PRIMARY KEY`/`CHECK`/`FOREIGN KEY`, `CREATE`/`DROP VIEW`, `CREATE`/`DROP INDEX` including partial indexes `WHERE`, `INSERT`/`OR IGNORE|REPLACE|FAIL|ROLLBACK`/`UPSERT`/`RETURNING`, `UPDATE`, `DELETE`, `SELECT`, `WITH [RECURSIVE]` CTEs, subqueries, compound `SELECT`, `[NOT] IN (...)`, `JOIN`, `GROUP BY`/`HAVING`, `ANALYZE`, `EXPLAIN QUERY PLAN`, diagnostic & WAL `PRAGMA`s, `max_operator_memory`, `VACUUM`, MSRV `1.89`, and a sealed `crates.io`-ready public API) and uses a safe in-process MVCC `WalIndex` without `unsafe` `mmap`-backed `-shm` shared memory. Under `#![forbid(unsafe_code)]` (`std`-only whole-file locks + `<db>-wal-lck`), live concurrent multi-process access is supported for `sqlite-rs <-> sqlite-rs` in both `DELETE` and `WAL` modes, while `sqlite-rs <-> upstream sqlite3` interoperability is quiescent/serialized (Unix `flock` and SQLite's POSIX `fcntl` byte-range locks live in separate lock tables and do not interlock). Triggers, window functions, `VACUUM INTO`, and SQLite's C API are not yet implemented. See [SQLite compatibility matrix](docs/compatibility-matrix.md).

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

See [crates/sqlite-core/examples/api_quickstart.rs](crates/sqlite-core/examples/api_quickstart.rs) (and [crates/sqlite-core/examples/basic_usage.rs](crates/sqlite-core/examples/basic_usage.rs)):

```rust
use sqlite_core::{OpenOptions, PageSize, params};

let mut db = OpenOptions::new()
    .page_size(PageSize::new(4096)?)
    .open_in_memory()?;
db.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT NOT NULL, priority INTEGER CHECK (priority >= 1));")?;

db.transaction(|tx| {
    tx.execute_params(
        "INSERT INTO tasks VALUES (?, ?, ?);",
        params![1_i64, "release v0.5.0", 1_i64],
    )?;
    Ok(())
})?;

let (id, title): (i64, String) = db.query_row(
    "SELECT id, title FROM tasks WHERE priority = ?;",
    params![1_i64],
    |row| Ok((row.get(0)?, row.get(1)?)),
)?;
```

Run the quickstart example:

```sh
cargo run --locked -p sqlite-core --example api_quickstart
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

> Windows x86_64 · `4096`-byte pages · `warmup = 3`, `measured = 11` runs vs. SQLite `3.54.1` C API (see [`benchmarks/baseline-v0.6.0.md`](benchmarks/baseline-v0.6.0.md))

### Suite A: `PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL`

| Workload | `sqlite-rs` Median | SQLite 3.54.1 C Median | Ratio |
|---|---:|---:|---:|
| `prepared_insert_2000_0idx` | 2.625 ms | 1.559 ms | **1.68×** |
| `prepared_insert_2000_1idx` | 6.370 ms | 2.228 ms | **2.86×** |
| `prepared_insert_2000_2idx` | 8.848 ms | 2.827 ms | **3.13×** |
| `prepared_update_500_indexed` | 4.401 ms | 1.529 ms | **2.88×** |
| `prepared_delete_500_indexed` | 4.064 ms | 1.734 ms | **2.34×** |
| `prepared_indexed_point_x200` (autocommit) | 4.079 ms | 6.864 ms | **`0.59×`** ✓ faster |
| `prepared_point_x1000_in_tx` | 1.658 ms | 0.320 ms | **5.18×** |
| `table_scan_count` | 0.093 ms | 0.080 ms | **1.16×** |
| `indexed_range_between` | 0.102 ms | 0.066 ms | **1.55×** |
| `inner_join_indexed` | 0.026 ms | 0.031 ms | **`0.84×`** ✓ faster |
| `aggregate_group_by` | 0.205 ms | 0.298 ms | **`0.69×`** ✓ faster |
| `create_index_2000` | 4.616 ms | 1.258 ms | **3.67×** |
| `vacuum_after_50pct_delete` | 5.572 ms | 1.549 ms | **3.60×** |

### Suite B/C: `PRAGMA journal_mode = WAL` (`NORMAL` / `FULL`, `wal_autocheckpoint = 1000`)

- **Write-path & `PatchRanges` gains (`v0.6.0`):** `UndoCopy` page clones dropped from `14 → 6` (`1,023` `PatchOp`s) on `prepared_update_500_indexed` (`WAL + FULL`: `4.382 → 3.602 ms`) and `20 → 7` (`1,498` `PatchOp`s) on `prepared_delete_500_indexed`; `prepared_insert_2000_0idx` improved to `1.433 ms` (`WAL + NORMAL`, `2.20×` vs. C) and `1.566 ms` (`WAL + FULL`, `1.88×` vs. C); `wal_checkpoint_truncate` improved to `1.574 ms` (`WAL + NORMAL`) and `1.153 ms` (`WAL + FULL`).
- **Aggregations:** `aggregate_group_by` beats SQLite `3.54.1` C at `0.203 ms` (**`0.75×`**, NORMAL) and `0.217 ms` (**`0.78×`**, FULL).
- **Streaming & DP join query engine (`n5_3_query_bench`):** `6a_left_join_indexed_2000` improved `2.82×` (`3.637 → 1.291 ms`), `1_compound_prefix_range_tbl` `0.056 ms`, `3a_order_by_index_asc` `0.037 ms`, `5_hash_join_2000x2000_inner` `1.319 ms`, `6b_left_join_hash_2000` `1.354 ms`.

## Roadmap

- **`v0.6.0` (shipped):** Modularized `executor`/`pager`/`transaction`, write-path CPU & `PageCache` `O(1)` LRU + `> 64` dirty-page transactions, nested `SAVEPOINT` + RAII `Savepoint`, `OR IGNORE`/`REPLACE` + `RETURNING`, `CREATE`/`DROP VIEW`, `FOREIGN KEY` enforcement, partial indexes (`WHERE`), DP join optimizer, `max_operator_memory`, and sealed `crates.io`-ready public API.
- **`v0.5.1` (shipped):** Deep-audit correctness patch release across WAL locking, `FileWalStore` inode revalidation, pager statement undo, Format 3 bounds checks, planner/executor/API fixes (`SESSION_COUNTERS`, correlated joins, covering indexes, `UPSERT`, `ALTER TABLE CHECK`), `O(1)` `DistinctSet`, and expanded `sqlite-sim` differential fuzzing.
- **`v0.5.0` (shipped):** Persistent WAL handle & validation optimization (`WOpen = 0`), deadlock-free 3-tier multi-process WAL concurrency, streaming query engine (`RowStream`, `HashJoin`, covering scans, Top-N `LIMIT`), `UNIQUE`/`CHECK`/`UPSERT`/CTEs/subqueries/compound `SELECT`, and ergonomic Rust API (`OpenOptions`, `Params`, `FromSql`, `Rows`, closure transactions, structured errors).
- **`v0.7.0` (next):** Window functions, triggers, `UPDATE ... FROM`, `WITHOUT ROWID` / `STRICT` tables, and external sort/hash spill.

## Documentation

- [Architecture overview](docs/architecture.md)
- [SQLite compatibility matrix](docs/compatibility-matrix.md)
- [Storage and file format](docs/storage-format.md)
- [CLI reference](docs/cli-reference.md)
- [Benchmark methodology & baselines](benchmarks/README.md)
- [License (MIT)](LICENSE) & [Notices](NOTICE.md)
