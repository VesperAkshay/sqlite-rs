# sqlite-rs

<img src="./assets/hero-banner.svg" alt="sqlite-rs implements SQLite Format 3 B-trees and write-ahead logging in safe Rust" width="100%" />

[![CI](https://img.shields.io/github/actions/workflow/status/VesperAkshay/sqlite-rs/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/VesperAkshay/sqlite-rs/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/sqlite-rs-core?style=flat-square&color=e54d2e)](https://crates.io/crates/sqlite-rs-core)
[![API docs](https://img.shields.io/docsrs/sqlite-rs-core?style=flat-square)](https://docs.rs/sqlite-rs-core)
[![MIT license](https://img.shields.io/badge/license-MIT-45454c?style=flat-square)](LICENSE)

**sqlite-rs is an embedded SQL database built from scratch in Rust.** It reads and writes UTF-8 SQLite Format 3 files, runs SQL in your process, and handles transactions and crash recovery without linking to `libsqlite3`. The entire workspace uses `#![forbid(unsafe_code)]` and has zero third-party crate dependencies.

Use it to **embed a local database** in a Rust app, **inspect a database offline** from the command line, or **study how a SQL engine works** from parser to disk. Start with the [Rust library](#rust-api) or [download the CLI](https://github.com/VesperAkshay/sqlite-rs/releases/tag/v0.12.0) for Windows x86-64, Linux x86-64 or Apple Silicon macOS.

> [!IMPORTANT]
> **Close upstream SQLite connections before opening the same file with sqlite-rs, and vice versa.** The engines use different locking protocols. Multiple sqlite-rs processes can share a database in DELETE or WAL mode. See [compatibility and limits](#compatibility-and-limits) before using an existing file.

[Quick start](#quick-start) · [Release progress](#release-progress) · [Performance](#performance) · [Verification](#verification) · [Architecture](#architecture) · [Roadmap](#roadmap)

## Quick start

### CLI

Install with Cargo (Rust 1.89 or newer) or use a [prebuilt binary](https://github.com/VesperAkshay/sqlite-rs/releases/tag/v0.12.0). This example creates a temporary database, inserts two readings and returns their average.

```sh
cargo install sqlite-rs-cli --version 0.12.0 --locked
sqlite-rs :memory: "CREATE TABLE readings(value INTEGER); INSERT INTO readings VALUES (18), (24); SELECT avg(value) AS mean FROM readings;"
```

Use `sqlite-rs app.db` for an interactive session that persists changes. To check an existing database without writing to it, run `sqlite-rs --readonly app.db "PRAGMA integrity_check;"`. The [CLI reference](docs/cli-reference.md) covers scripts, JSON output and dot commands.

### Rust API

```sh
cargo add sqlite-rs-core@0.12.0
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

For a file-backed example with prepared statements and transactions, see [basic_usage.rs](crates/sqlite-core/examples/basic_usage.rs). The [API quickstart](crates/sqlite-core/examples/api_quickstart.rs) demonstrates savepoints and rollback. Browse the [v0.12.0 API reference](https://docs.rs/sqlite-rs-core/0.12.0/sqlite_core/) for configuration options.

### Borrow values in a prepared query

For a hot lookup, bind the key once per call and consume each row inside a callback.
A covering index can supply both the search key and the requested text. This lets
the callback read the name without allocating a `String` for every match.

```rust
use sqlite_core::{Database, Error, ValueRef};
use std::ops::ControlFlow;

fn main() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute("CREATE TABLE users(team INTEGER, name TEXT);
                CREATE INDEX roster ON users(team, name);
                INSERT INTO users VALUES (7, 'Ada'), (7, 'Lin');")?;
    let mut names = db.prepare("SELECT name FROM users WHERE team = ?1")?;
    db.with_transaction(|tx| {
        names.bind(1, 7)?;
        names.query_each_ref(tx, |row| {
            if let ValueRef::Text(name) = row.get(0)? {
                println!("{name}");
            }
            Ok(ControlFlow::Continue(()))
        })
    })
}
```

Use `ControlFlow::Break(())` to stop visiting rows. A `RowRef` lives only for the
callback. Other SELECT plans can materialize the result before iteration.
See [runtime controls](docs/runtime-controls.md) for the borrowing rules.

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

**v0.12.0 adds Rust callbacks and shell data transfers.** Register scalar and aggregate functions with `create_scalar_function` and `create_aggregate_function`. Use `create_collation` for domain-specific sorting. An update hook observes individual row changes, a commit hook can veto a write, and a rollback hook signals a full rollback.

The [shell](docs/cli-reference.md) can now import a CSV, back up a live WAL database and export SQL for another SQLite client. For example, run these commands in `sqlite-rs app.db` with a CSV that includes a header.

```text
.import --csv readings.csv readings
.backup snapshot.db
.dump readings
```

The [stability guide](docs/stability.md) explains the stronger Unix directory sync behavior and API compatibility checks.

**v0.11.0 added JSON queries, multi-file SQL and incremental data access.** An application can unpack events, join them with an attached catalog and export a compact database for another machine.

- **Query JSON and JSON5.** Use `json_each` to turn an array into rows or `json_tree` to walk nested documents. The text JSON1 functions support extraction, edits and aggregation.
- **Work across files.** Create `TEMP` tables and attach other databases with `ATTACH`. Native rollback-journal files share a super-journal for atomic multi-file commits. WAL commits are atomic per file.
- **Copy a database.** `VACUUM INTO` exports a compact file from a read-only or WAL source. The Rust `Backup` API copies committed pages in steps, restarting if the source changes. It stages a full image in memory before committing.
- **Read part of a large value.** `Blob::read_at` and `write_at` access fixed-size TEXT or BLOB fields without materializing the entire value. Use `close()` to check for commit errors.

<details>
<summary>Copy a database in steps and read a byte range in Rust</summary>

```rust
use sqlite_core::{BackupStep, Database, Error};

fn main() -> Result<(), Error> {
    let mut source = Database::open_in_memory()?;
    source.execute("CREATE TABLE files(data BLOB); INSERT INTO files VALUES (zeroblob(8192))")?;
    let mut blob = source.open_blob("main", "files", "data", 1, false)?;
    blob.write_at(4094, b"rust")?;
    blob.close()?;

    let mut copy = Database::open_in_memory()?;
    {
        let mut backup = source.backup_to(&mut copy);
        while backup.step(2)? == BackupStep::More {
            println!("{} pages left", backup.remaining());
        }
    }

    let mut field = copy.open_blob("main", "files", "data", 1, true)?;
    let mut bytes = [0; 4];
    field.read_at(4094, &mut bytes)?;
    assert_eq!(&bytes, b"rust");
    Ok(())
}
```

</details>

| Release | What changed for users |
|---|---|
| v0.2–0.3 | Embed the engine in Rust and replay seeded workloads to reproduce failures. |
| v0.4–0.5 | Read from WAL snapshots, share a database across sqlite-rs processes and stream query results. |
| v0.6–0.7 | Roll back to savepoints, use window functions and filter aggregates. |
| v0.8 | Use `WITHOUT ROWID` tables, reclaim space with incremental vacuum and spill large query operations to disk. |
| [v0.9](https://github.com/VesperAkshay/sqlite-rs/releases/tag/v0.9.0) | Install six published crates, use more SQLite syntax and run prepared reads and writes with less overhead. |
| [v0.10](benchmarks/baseline-v0.10.0.md) | Borrow covering reads, run on WebAssembly hosts and configure storage, locking and execution limits. |
| [v0.11](benchmarks/baseline-v0.11.0.md) | Query JSON, join attached databases, back up live data and patch large values in place. |
| [v0.12](benchmarks/baseline-v0.12.0.md) | Extend SQL from Rust, observe or veto writes, and move data with `.import`, `.backup` and `.dump`. |

The [changelog](CHANGELOG.md) records the correctness fixes behind these releases, including handling of `INTEGER PRIMARY KEY DESC`, directory syncs on Unix and SQLite-compatible floating-point text.

### From v0.10 to v0.11

The [paired Windows comparison](benchmarks/baseline-v0.11.0.md) covers 47 combinations of workload and durability settings. v0.11.0 had lower medians in 32 of them. In WAL + NORMAL, elapsed time changed by **-0.4%** for owned reads in a transaction, **+6.7%** for indexed updates and **-12.6%** for index creation. Negative values mean faster execution. The report includes ranges and every index creation pair.

### From v0.9 to v0.10

On the same Windows machine, v0.10.0 finished sooner in **36 of 47** normal-locking comparisons. In WAL + NORMAL, indexed range scans were **1.80× faster** and updating 500 indexed rows was **1.29× faster**. Autocommit reads took 24% longer and unindexed inserts took 11% longer. The [paired measurements](benchmarks/baseline-v0.10.0.md) include the timing ranges.

<details>
<summary>Earlier progress from v0.8 to v0.9</summary>

<img src="./assets/progress.svg" alt="Windows WAL NORMAL medians in milliseconds from v0.8 to v0.9. Autocommit reads fell from 19.044 to 2.880, inserts from 7.613 to 1.436, and transactional reads from 2.044 to 1.039." width="100%" />

For **200 prepared autocommit reads**, the recorded time fell from **19.044 ms to 2.880 ms**. The engine now reuses Windows lock and WAL handles while validating snapshots. For inserts, it caches schema information and reuses buffers.

These are separate Windows x86-64 runs with WAL and `synchronous=NORMAL`. The chart divides [v0.8 baseline](benchmarks/baseline-v0.8.0.md) times by [v0.9 baseline](benchmarks/baseline-v0.9.0.md) times. Machine load and sampling can affect the differences. In a paired comparison against the preceding optimization build, v0.9 won **18 of 18** transactional lookup comparisons across three journal and sync configurations.

</details>

## Performance

The [v0.12.0 release comparison](benchmarks/baseline-v0.12.0.md) measures 16 workloads with callbacks disabled against v0.11.0 on Windows. Across six alternating WAL + NORMAL pairs, 200 autocommit lookups took 1.1% less time, 1,000 lookups in a transaction took 0.3% more, and 2,000 prepared inserts without indexes took 4.4% more. These are median paired changes.

<img src="./assets/benchmarks.svg" alt="v0.12.0 versus v0.11.0 in WAL + NORMAL. Index creation took 2.3% less time, indexed updates took 1.9% less and unindexed inserts took 4.4% more." width="100%" />

### Historical v0.11.0 comparison with SQLite 3.54.1

**Borrowing rows reduced elapsed time by 26% in the covering-index benchmark.** In WAL + NORMAL, 1,000 indexed reads inside one transaction took **0.5705 ms** with lending callbacks and **0.7745 ms** with owned results. The same owned workload took 0.7775 ms in a fresh v0.10.0 run. Each query returned two rows.

<img src="./assets/benchmarks-v0.11.0.svg" alt="WAL + NORMAL with normal locking. Lending point reads took 1.19 times the SQLite C API time and owned reads took 1.61 times." width="100%" />

Each ratio divides **sqlite-rs elapsed time by SQLite 3.54.1 C API time**. Below 1× means sqlite-rs finished sooner. The table uses six rounds on Windows x86-64 with normal locking and owned query results.

| Workload | DELETE + FULL | WAL + NORMAL | WAL + FULL |
|---|---:|---:|---:|
| 200 indexed reads, autocommit | 0.57× | 4.99× | 3.34× |
| 1,000 indexed reads, one transaction | 2.02× | 1.61× | 1.34× |
| 2,000 prepared inserts, no indexes | 1.11× | 0.72× | 1.11× |
| Update 500 indexed rows | 1.20× | 2.70× | 1.70× |
| Delete 500 indexed rows | 1.04× | 1.89× | 1.45× |
| Indexed range scan | 0.70× | 0.96× | 1.00× |
| Indexed join | 0.47× | 6.00× | 4.00× |
| Grouped aggregation | 0.58× | 0.64× | 0.60× |

**One owner can avoid repeated locking work.** With WAL + NORMAL, 200 autocommit reads took 2.0520 ms under normal locking and 0.2155 ms with `locking_mode=EXCLUSIVE`. This 9.52× difference depends on keeping the database to one active owner. For shared files, keep normal locking and group related reads into a transaction.

All ten synthetic TPC-H queries at scale factor 0.01 matched SQLite. Q1 took 0.31× the SQLite CLI time and Q18 took 6.96×. These timings include CLI startup on the SQLite side. The [v0.11.0 benchmark report](benchmarks/baseline-v0.11.0.md) covers all 16 workloads, timing ranges, hardware and reproduction commands.

## Compatibility and limits

| Area | Available in v0.12 |
|---|---|
| Storage | UTF-8 Format 3 files, in-memory databases, rowid and `WITHOUT ROWID` tables, incremental BLOB I/O, online backup, `VACUUM INTO`, `VACUUM` and auto-vacuum. |
| Transactions | Rollback journals (`DELETE`), write-ahead logging (`WAL`), snapshot reads, savepoints and `synchronous` modes `OFF`, `NORMAL`, `FULL` and `EXTRA`. |
| Schemas and writes | Temporary and attached schemas, foreign keys, triggers, views, `STRICT` tables, generated columns, partial and expression indexes, `UPSERT`, `UPDATE FROM` and `RETURNING`. |
| Queries | Text JSON1 with JSON5 input, CTEs, subqueries, compound queries, window functions, aggregate `FILTER`, outer joins and date/time functions. |
| Rust extensions | Scalar and aggregate functions, custom collations, update hooks, commit vetoes and rollback notifications. |
| Memory use | Streaming rows and a configurable `max_operator_memory` budget for operators that can spill to disk, including sorts, hash joins and grouping. |

- **File sharing.** sqlite-rs uses whole-file and sidecar locks. Upstream SQLite uses a different locking scheme. Use one engine at a time, even for read-only inspection.
- **Durability.** `FULL` is the default. Unix builds sync parent directories on creation. Starting in v0.12.0, Unix builds also sync rollback journal deletion in `FULL` and `EXTRA` modes. Windows builds rely on file-handle flushes. See the [storage details](docs/storage-format.md).
- **Porting an application.** UTF-16 databases are rejected. The SQLite C ABI is outside the project scope. Binary JSONB remains unsupported. Register required Rust functions and collations before using a schema that depends on them. Check the [SQL compatibility matrix](docs/compatibility-matrix.md) against your schema and queries.

## Verification

The test harness runs the same generated SQL against sqlite-rs and a pinned SQLite 3.54.1 build. When results disagree, it can shrink the trace to a smaller reproducible case. Separate fault sweeps test whether interrupted writes leave a valid committed or rolled-back state.

<img src="./assets/sim-crash-loop.svg" alt="sqlite-sim generates a workload, injects failures, reopens the database and checks integrity and transaction outcomes." width="100%" />

The [v0.12.0 engine CI run](https://github.com/VesperAkshay/sqlite-rs/actions/runs/52473594507) passed all six jobs, including tests on Windows, macOS and Linux, the Rust 1.89 check, WebAssembly compilation, and differential and fault testing against SQLite 3.54.1.

The SQL logic runner verifies 359 queries on fresh DELETE and WAL databases and compares them with SQLite 3.54.1. The [API compatibility jobs](https://github.com/VesperAkshay/sqlite-rs/actions/runs/52473594449) cover all five libraries.

The [v0.12.0 full sweep](https://github.com/VesperAkshay/sqlite-rs/actions/runs/52473594564) passed 150,000 differential steps and the four-profile fault sweep.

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

The current focus is compatibility with more application schemas and recovery scenarios. See the [compatibility matrix](docs/compatibility-matrix.md) for the SQL supported today.

## Documentation

[Stability and release gates](docs/stability.md) · [API reference](https://docs.rs/sqlite-rs-core) · [CLI guide](docs/cli-reference.md) · [Architecture](docs/architecture.md) · [SQL support](docs/compatibility-matrix.md) · [Benchmarks](benchmarks/README.md) · [Changelog](CHANGELOG.md) · [MIT license](LICENSE) · [Notices](NOTICE.md)
