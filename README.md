# sqlite-rs

<img src="./assets/hero-banner.svg" alt="sqlite-rs implements SQLite Format 3 B-trees and write-ahead logging in safe Rust" width="100%" />

[![CI](https://img.shields.io/github/actions/workflow/status/VesperAkshay/sqlite-rs/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/VesperAkshay/sqlite-rs/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/sqlite-rs-core?style=flat-square&color=e54d2e)](https://crates.io/crates/sqlite-rs-core)
[![API docs](https://img.shields.io/docsrs/sqlite-rs-core?style=flat-square)](https://docs.rs/sqlite-rs-core)
[![MIT license](https://img.shields.io/badge/license-MIT-45454c?style=flat-square)](LICENSE)

**sqlite-rs is an embedded SQL database built from scratch in Rust.** It reads and writes UTF-8 SQLite Format 3 files, runs SQL in your process, and handles transactions and crash recovery without linking to `libsqlite3`. The entire workspace uses `#![forbid(unsafe_code)]` and has zero third-party crate dependencies.

Use it to **embed a local database** in a Rust app, **inspect a database offline** from the command line, or **study how a SQL engine works** from parser to disk. Start with the [Rust library](#rust-api) or [download the CLI](https://github.com/VesperAkshay/sqlite-rs/releases/tag/v0.9.0) for Windows x86-64, Linux x86-64 or Apple Silicon macOS.

> [!IMPORTANT]
> **Close upstream SQLite connections before opening the same file with sqlite-rs, and vice versa.** The engines use different locking protocols. Multiple sqlite-rs processes can share a database in DELETE or WAL mode. See [compatibility and limits](#compatibility-and-limits) before using an existing file.

[Quick start](#quick-start) · [Release progress](#release-progress) · [Performance](#performance) · [Verification](#verification) · [Architecture](#architecture) · [Roadmap](#roadmap)

## Quick start

### CLI

Install with Cargo (Rust 1.89 or newer) or use a [prebuilt binary](https://github.com/VesperAkshay/sqlite-rs/releases/tag/v0.9.0). This example creates a temporary database, inserts two readings and returns their average.

```sh
cargo install sqlite-rs-cli --version 0.9.0 --locked
sqlite-rs :memory: "CREATE TABLE readings(value INTEGER); INSERT INTO readings VALUES (18), (24); SELECT avg(value) AS mean FROM readings;"
```

Use `sqlite-rs app.db` for an interactive session that persists changes. To check an existing database without writing to it, run `sqlite-rs --readonly app.db "PRAGMA integrity_check;"`. The [CLI reference](docs/cli-reference.md) covers scripts, JSON output and dot commands.

### Rust API

```sh
cargo add sqlite-rs-core@0.9.0
```

Import the library as `sqlite_core`. Bind values with `params!` and read a typed result with `query_row`.

```rust
use sqlite_core::{Database, EngineError, params};

fn main() -> Result<(), EngineError> {
    let mut db = Database::open_in_memory()?;
    db.execute("CREATE TABLE readings(value INTEGER);")?;
    db.execute_params("INSERT INTO readings VALUES (?1), (?2);", params![18_i64, 24_i64])?;

    let mean: f64 = db.query_row(
        "SELECT avg(value) FROM readings WHERE value >= ?1;",
        params![15_i64],
        |row| row.get(0),
    )?;
    assert_eq!(mean, 21.0);
    Ok(())
}
```

For a file-backed example with prepared statements and transactions, see [basic_usage.rs](crates/sqlite-core/examples/basic_usage.rs). The [API quickstart](crates/sqlite-core/examples/api_quickstart.rs) demonstrates savepoints and rollback. Browse the [public API](https://docs.rs/sqlite-rs-core/0.9.0/sqlite_core/) for configuration options.

<details>
<summary>Parameter binding, statement reuse and transaction cleanup</summary>

`Error` and `Transaction` are aliases for `EngineError` and `TransactionSession`.
Use wildcard arms for non-exhaustive errors and modes. Both `Value` and
`ValueRef` cover exactly the five SQLite storage classes. The hidden
`sqlite_core::__internal` module supports workspace tools and may change at any time.

Applications can implement `ToSql` and `FromSql`. The collection trait `Params`
is sealed. SQLite integers are signed 64-bit values, so use `i64::try_from`
before binding a `u64` or `usize`. Reading either type performs a range check.

Reuse a prepared statement directly to keep its cached plan. Calling `reset()`
discards that plan and preserves bindings. Call `clear_bindings()` to set
every parameter to NULL. Transaction closures propagate panics. Cleanup by
drop runs during unwinding and cannot run on process abort.

</details>

## Release progress

**v0.9.0 is available on crates.io.** You can now add the engine directly to a Rust project. This release also adds `BEGIN IMMEDIATE` and `BEGIN EXCLUSIVE`, expression defaults, bitwise operators, and `USING`, `NATURAL`, `RIGHT` and `FULL OUTER` joins.

| Release | What changed for users |
|---|---|
| v0.2–0.3 | Embed the engine in Rust and replay seeded workloads to reproduce failures. |
| v0.4–0.5 | Read from WAL snapshots, share a database across sqlite-rs processes and stream query results. |
| v0.6–0.7 | Roll back to savepoints, use window functions and filter aggregates. |
| v0.8 | Use `WITHOUT ROWID` tables, reclaim space with incremental vacuum and spill large query operations to disk. |
| [v0.9](https://github.com/VesperAkshay/sqlite-rs/releases/tag/v0.9.0) | Install six published crates, use more SQLite syntax and run prepared reads and writes with less overhead. |

The [changelog](CHANGELOG.md) records the correctness fixes behind these releases, including handling of `INTEGER PRIMARY KEY DESC`, directory syncs on Unix and SQLite-compatible floating-point text.

### From v0.8 to v0.9

<img src="./assets/progress.svg" alt="Windows WAL NORMAL medians in milliseconds from v0.8 to v0.9. Autocommit reads fell from 19.044 to 2.880, inserts from 7.613 to 1.436, and transactional reads from 2.044 to 1.039." width="100%" />

For **200 prepared autocommit reads**, the recorded time fell from **19.044 ms to 2.880 ms**. The engine now reuses Windows lock and WAL handles while validating snapshots. For inserts, it caches schema information and reuses buffers.

These are separate Windows x86-64 runs with WAL and `synchronous=NORMAL`. The chart divides [v0.8 baseline](benchmarks/baseline-v0.8.0.md) times by [v0.9 baseline](benchmarks/baseline-v0.9.0.md) times. Machine load and sampling can affect the differences. In a paired comparison against the preceding optimization build, v0.9 won **18 of 18** transactional lookup comparisons across three journal and sync configurations.

## Performance

**Prepared point reads took 1.02–1.04 µs per query inside a transaction** on the Windows test machine. When several reads can share a snapshot, group them in one transaction and reuse a prepared statement. Autocommit reads pay for locking and snapshot validation on each query.

<img src="./assets/benchmarks.svg" alt="WAL NORMAL elapsed time relative to the SQLite C API. GROUP BY took 0.68 times the C time and autocommit point reads took 7.65 times." width="100%" />

The table divides **sqlite-rs elapsed time by SQLite 3.54.1 C API time**. Below 1× means sqlite-rs finished sooner. Each entry is the median of six run medians on Windows x86-64.

| Workload | DELETE + FULL | WAL + NORMAL | WAL + FULL |
|---|---:|---:|---:|
| 200 indexed reads, autocommit | 0.52× | 7.65× | 8.09× |
| 1,000 indexed reads, one transaction | 2.48× | 3.45× | 3.46× |
| 2,000 prepared inserts, no indexes | 1.26× | 2.19× | 2.10× |
| Update 500 indexed rows | 2.03× | 5.82× | 5.17× |
| Indexed join | 0.41× | 5.50× | 5.50× |
| Grouped aggregation | 0.63× | 0.68× | 0.69× |

**The workload matters.** Grouped aggregation finished sooner in all three configurations. WAL autocommit reads remain the biggest gap in this table. The indexed join took just 0.017 ms in WAL + NORMAL, so a small absolute difference produced a large ratio.

All ten synthetic TPC-H queries at scale factor 0.01 matched SQLite's results. Q1 took 0.29× SQLite's time and Q18 took 5.88×. See the [full scorecard](benchmarks/baseline-v0.9.0.md) for 16 workloads, timing ranges, query results and reproduction commands.

## Compatibility and limits

| Area | Available in v0.9 |
|---|---|
| Storage | UTF-8 Format 3 files, in-memory databases, rowid and `WITHOUT ROWID` tables, overflow pages, `VACUUM` and auto-vacuum. |
| Transactions | Rollback journals (`DELETE`), write-ahead logging (`WAL`), snapshot reads, savepoints and `synchronous` modes `OFF`, `NORMAL`, `FULL` and `EXTRA`. |
| Schemas and writes | Foreign keys, triggers, views, `STRICT` tables, generated columns, partial and expression indexes, `UPSERT`, `UPDATE FROM` and `RETURNING`. |
| Queries | CTEs, subqueries, compound queries, window functions, aggregate `FILTER`, outer joins and date/time functions. |
| Memory use | Streaming rows and a configurable `max_operator_memory` budget for operators that can spill to disk, including sorts, hash joins and grouping. |

- **File sharing.** sqlite-rs uses whole-file and sidecar locks. Upstream SQLite uses a different locking scheme. Use one engine at a time, even for read-only inspection.
- **Durability.** `FULL` is the default. Unix builds sync parent directories on file creation in `FULL` and `EXTRA` modes. Windows builds rely on file-handle flushes. See the [storage details](docs/storage-format.md).
- **Porting an application.** UTF-16 databases are rejected. The SQLite C ABI is outside the project scope. JSON1, `ATTACH`, `TEMP`, Rust user-defined functions and `VACUUM INTO` are still planned. Check the [SQL compatibility matrix](docs/compatibility-matrix.md) against your schema and queries.

## Verification

The test harness runs the same generated SQL against sqlite-rs and a pinned SQLite 3.54.1 build. When results disagree, it can shrink the trace to a smaller reproducible case. Separate fault sweeps test whether interrupted writes leave a valid committed or rolled-back state.

<img src="./assets/sim-crash-loop.svg" alt="sqlite-sim generates a workload, injects failures, reopens the database and checks integrity and transaction outcomes." width="100%" />

| v0.9.0 check | Result |
|---|---|
| [Cross-platform CI](https://github.com/VesperAkshay/sqlite-rs/actions/runs/51442600850) | All six jobs passed, including Windows, macOS, Linux and Rust 1.89. |
| [Full differential and fault sweep](https://github.com/VesperAkshay/sqlite-rs/actions/runs/51442600746) | 150,000 differential steps, 10,000 additional randomized steps and four fault profiles in both journal modes passed. |
| [Release builds](https://github.com/VesperAkshay/sqlite-rs/actions/runs/51444736129) | All three platform archives shipped with [SHA-256 checksums](https://github.com/VesperAkshay/sqlite-rs/releases/download/v0.9.0/SHA256SUMS.txt). |

The [full workflow](.github/workflows/full-differential.yml) runs weekly, on demand and when a versioned benchmark baseline changes on `main`. For local oracle tests, put `sqlite3` on your `PATH` or set `SQLITE3_BIN`.

```sh
cargo test --locked --workspace
cargo run --locked -p sqlite-rs-core --example api_quickstart
cargo run --locked --release -p sqlite-rs-core --example scorecard_v040 -- --journal-mode wal --synchronous normal
```

## Architecture

The CLI and embedded applications call the same Rust API. The core plans and executes SQL, the pager manages snapshots, and the journal and storage layers coordinate durable writes. The private `sqlite-sim` harness exercises the engine independently.

<img src="./assets/architecture.svg" alt="Six published crates cover the CLI, core, pager, journal, storage and types. The private sqlite-sim crate handles verification." width="100%" />

### How a covering index avoids a table read

If `id` is an `INTEGER PRIMARY KEY` alias for the rowid, an index on `score` already contains both values needed by this query. The engine can return matching IDs directly from the index.

<img src="./assets/query-pipeline.svg" alt="Prepare a query for user IDs, bind a score, seek the score index and return matching rowids." width="100%" />

<details>
<summary>Explore a 4,096-byte table leaf page</summary>

<img src="./assets/format3-page.svg" alt="A page-one example showing the file header, leaf header, cell pointers, free space and cell contents." width="100%" />

See the [storage format](docs/storage-format.md) for page layouts and WAL checksums.

</details>

<details>
<summary>Contributor notes on packaging and release order</summary>

Publish in dependency order, waiting for each version to appear in the index
before packaging its dependents.

1. `sqlite-rs-types`
2. `sqlite-rs-storage`
3. `sqlite-rs-journal`
4. `sqlite-rs-pager`
5. `sqlite-rs-core`
6. `sqlite-rs-cli` (binary `sqlite-rs`)

`sqlite-sim` is private. The publishable crates ship local copies of the MIT
license and the small database fixtures used by their tests. Keep those copies
in sync with the root `LICENSE` and `tests/fixtures`. Oracle tests also need a
SQLite CLI on `PATH` or configured through `SQLITE3_BIN`.

</details>

## Roadmap

The [v0.9.0 release](https://github.com/VesperAkshay/sqlite-rs/releases/tag/v0.9.0) focused on correctness, everyday SQL and prepared statement performance. The proposed **v0.10.0** work expands the applications that can use the engine.

1. **JSON1** would let applications extract, filter and aggregate JSON inside SQL.
2. **Temporary tables and attached databases** would support staging data and querying across files.
3. **Rust functions, collations and `VACUUM INTO`** would let applications customize queries and export compact database copies.

## Documentation

[API reference](https://docs.rs/sqlite-rs-core) · [CLI guide](docs/cli-reference.md) · [Architecture](docs/architecture.md) · [SQL support](docs/compatibility-matrix.md) · [Benchmarks](benchmarks/README.md) · [Changelog](CHANGELOG.md) · [MIT license](LICENSE) · [Notices](NOTICE.md)
