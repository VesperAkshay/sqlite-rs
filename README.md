<div align="center">

<img src="./assets/logo.png" alt="sqlite-rs logo" width="260" />

<br /><br />

<img src="./assets/hero-banner.svg" alt="sqlite-rs — SQLite Format 3 B-Tree & WAL database engine in safe Rust" width="100%" />

<br />

<p>
  <a href="https://github.com/VesperAkshay/sqlite-rs/actions">
    <img src="https://img.shields.io/github/actions/workflow/status/VesperAkshay/sqlite-rs/ci.yml?branch=main&style=flat-square&label=CI&labelColor=111113&color=27272A" alt="CI Status" />
  </a>
  <img src="https://img.shields.io/badge/version-v0.6.0-E54D2E?style=flat-square&labelColor=111113" alt="Version v0.6.0" />
  <img src="https://img.shields.io/badge/unsafe-forbidden-E54D2E?style=flat-square&labelColor=111113" alt="forbid(unsafe_code)" />
  <img src="https://img.shields.io/badge/dependencies-0-27272A?style=flat-square&labelColor=111113" alt="Zero Dependencies" />
  <img src="https://img.shields.io/badge/format-SQLite_3-27272A?style=flat-square&labelColor=111113" alt="SQLite Format 3" />
  <a href="./LICENSE">
    <img src="https://img.shields.io/github/license/VesperAkshay/sqlite-rs?style=flat-square&labelColor=111113&color=27272A" alt="License" />
  </a>
</p>

<p>
  <a href="#overview">Overview</a> &nbsp;·&nbsp;
  <a href="#architecture">Architecture</a> &nbsp;·&nbsp;
  <a href="#quick-start">Quick Start</a> &nbsp;·&nbsp;
  <a href="#verification--benchmarks">Verification &amp; Benchmarks</a> &nbsp;·&nbsp;
  <a href="#roadmap">Roadmap</a> &nbsp;·&nbsp;
  <a href="#documentation">Docs</a>
</p>

</div>

---

## Overview

**`sqlite-rs` (`v0.6.0`)** is a clean-room, Rust-native relational database engine targeting on-disk compatibility with SQLite **Format 3** `.db`, rollback-journal (`DELETE`), and write-ahead log (`WAL`) files — written without C FFI, without third-party dependencies in `Cargo.lock`, and with `#![forbid(unsafe_code)]` enforced across the entire workspace (MSRV `1.89`, Rust 2024 edition).

| Property | Implementation |
| :--- | :--- |
| **Memory Safety** | Workspace-wide `#![forbid(unsafe_code)]`, `std`-only, zero third-party crate dependencies |
| **Format 3 Storage** | B-tree table/index pages, overflow chains, multi-trunk freelist reuse, `sqlite_schema` / `sqlite_stat1` |
| **Durability & Isolation** | ACID rollback journals (`DELETE`), Format 3 `-wal` with LE/BE checksums, MVCC snapshot `WalIndex`, `VACUUM` |
| **SQL & Optimizer** | `SAVEPOINT`, `OR IGNORE`/`REPLACE`, `RETURNING`, `CREATE VIEW`, `FOREIGN KEY`, partial indexes, CTEs, subqueries, DP join ordering |
| **Safe Rust API** | `OpenOptions`, `PreparedStatement`, `params![]`, strict `FromSql`, lending `Rows`/`MappedRows`, `Savepoint` RAII, `max_operator_memory` |
| **Crash Verification** | `sqlite-sim` differential oracle (`120,000` steps, `0` failures) + `3,772` CLI crash/I/O fault-injection cases |

> **Scope note:** Compatibility with SQLite's on-disk file format, rollback-journal, and `-wal` protocol does not make `sqlite-rs` a drop-in replacement for upstream `libsqlite3`. Under `#![forbid(unsafe_code)]` (`std`-only whole-file locks + `<db>-wal-lck`), live concurrent multi-process access is supported for `sqlite-rs <-> sqlite-rs` in both `DELETE` and `WAL` modes, while `sqlite-rs <-> upstream sqlite3` interoperability is quiescent/serialized (Unix `flock` and SQLite's POSIX `fcntl` byte-range locks live in separate lock tables and do not interlock). Triggers, window functions, `VACUUM INTO`, and SQLite's C API are not yet implemented. See [docs/compatibility-matrix.md](docs/compatibility-matrix.md).

---

## Architecture

<img src="./assets/architecture.svg" alt="sqlite-rs 7-crate workspace architecture" width="100%" />

<br />

| Crate | Scope |
| :--- | :--- |
| `sqlite-cli` | Thin CLI binary (`sqlite-rs`) and interactive SQL REPL (`--mode`, `--nullvalue`, `--blob-mode`, `--readonly`, `--stats`, dot commands) |
| `sqlite-core` | SQL lexer/parser, catalog & `sqlite_stat1` loader, logical & cost-based DP planner, `PreparedStatement`, streaming executor, sealed public Rust API |
| `sqlite-pager` | `O(1)` LRU `PageCache`, RAII `Page`/`PageMut` pin guards, `max_dirty_pages` (`4,096`), `PatchRanges` statement undo, atomic `execute_mutations` |
| `sqlite-journal` | Rollback journal & Format 3 `-wal` encoding/decoding, LE/BE cumulative checksums, `FileWalStore`, `WalIndex`, hot-journal & WAL recovery |
| `sqlite-storage` | `DatabaseFile`, `MemoryPageStore`, contiguous page writes, `truncate_pages`, 5-state lock matrix (`Unlocked` → `Exclusive`), `busy_timeout` |
| `sqlite-types` | Format 3 headers, B-tree page/cell encoding & validation, overflow chains, varints, records, collations (`BINARY`, `NOCASE`, `RTRIM`), errors |
| `sqlite-sim` | Deterministic SQL workload generator, `sqlite3` differential oracle, ddmin trace shrinker, crash & `TransientIo` fault-injection simulator |

### Query Execution

<img src="./assets/query-pipeline.svg" alt="Prepared SQL query execution pipeline" width="100%" />

### On-Disk Page Layout

<img src="./assets/format3-page.svg" alt="SQLite Format 3 4096-byte leaf page layout" width="100%" />

---

## Quick Start

### CLI

```sh
cargo install --path crates/sqlite-cli --locked
sqlite-rs app.db
```

Or run directly from the workspace:

```sh
cargo run --bin sqlite-rs -- app.db
sqlite-rs --mode table app.db "PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON; CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO t VALUES (1, 'rust') RETURNING *; PRAGMA integrity_check;"
sqlite-rs -f script.sql app.db
sqlite-rs --readonly app.db "PRAGMA integrity_check; SELECT * FROM t;"
```

### Rust API

See [crates/sqlite-core/examples/api_quickstart.rs](crates/sqlite-core/examples/api_quickstart.rs) (and [crates/sqlite-core/examples/basic_usage.rs](crates/sqlite-core/examples/basic_usage.rs)):

```rust
use sqlite_core::{OpenOptions, PageSize, params};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut db = OpenOptions::new()
        .page_size(PageSize::new(4096)?)
        .max_operator_memory(Some(16 * 1024 * 1024))
        .open_in_memory()?;

    db.execute(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score INTEGER CHECK (score >= 0));",
    )?;

    db.transaction(|tx| {
        let sp = tx.savepoint("seed")?;
        tx.execute_params(
            "INSERT INTO users (name, score) VALUES (?, ?);",
            params!["Akshay", 98_i64],
        )?;
        tx.execute_params(
            "INSERT INTO users (name, score) VALUES (?, ?);",
            params!["Vesper", 100_i64],
        )?;
        sp.commit()?;
        Ok(())
    })?;

    let top: (i64, String, i64) = db.query_row(
        "SELECT id, name, score FROM users WHERE score >= ? ORDER BY score DESC LIMIT 1;",
        params![95_i64],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    println!("{top:?}");
    Ok(())
}
```

Run the quickstart example:

```sh
cargo run --locked -p sqlite-core --example api_quickstart
```

---

## Verification & Benchmarks

Correctness is verified continuously through workspace unit/integration tests, strict `clippy::pedantic` + `rustdoc` lints, and deterministic differential & fault-injection campaigns in `sqlite-sim`.

<img src="./assets/sim-crash-loop.svg" alt="sqlite-sim deterministic crash and recovery loop" width="100%" />

<br />

- **Differential simulation (`v0.6.0`):** `120,000 / 120,000` steps passed across `12/12` runs (`50,000` `DELETE` disk + `50,000` `WAL` disk + `20,000` `DELETE` memory) with `0` failures.
- **Fault injection:** `3,772` CLI `--fault-sweep --fault-sweep-io` boundary cases (`DELETE` + `WAL`), `16/16` `sim_ci` tests, and `6/6` `fault_exhaustive` tests (`live_unusable = 0`).

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo run --locked --release -p sqlite-core --example scorecard_v040 -- --journal-mode delete --synchronous full
cargo run --locked --release -p sqlite-core --example scorecard_v040 -- --journal-mode wal --synchronous normal
```

### Scorecard (`v0.6.0` vs. SQLite `3.54.1` C)

> Windows x86_64 · `4096`-byte pages · `warmup = 3`, `measured = 11` runs vs. SQLite `3.54.1` C API (see [`benchmarks/baseline-v0.6.0.md`](benchmarks/baseline-v0.6.0.md))

<img src="./assets/benchmarks.svg" alt="sqlite-rs v0.6.0 vs SQLite 3.54.1 C benchmark scorecard" width="100%" />

<br />

#### Suite A: `PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL`

| Workload | `sqlite-rs` Median | SQLite 3.54.1 C Median | Ratio |
| :--- | ---: | ---: | ---: |
| `prepared_insert_2000_0idx` | `2.625 ms` | `1.559 ms` | **1.68×** |
| `prepared_insert_2000_1idx` | `6.370 ms` | `2.228 ms` | **2.86×** |
| `prepared_insert_2000_2idx` | `8.848 ms` | `2.827 ms` | **3.13×** |
| `prepared_update_500_indexed` | `4.401 ms` | `1.529 ms` | **2.88×** |
| `prepared_delete_500_indexed` | `4.064 ms` | `1.734 ms` | **2.34×** |
| `prepared_indexed_point_x200` (autocommit) | `4.079 ms` | `6.864 ms` | **`0.59×`** ✓ faster |
| `prepared_point_x1000_in_tx` | `1.658 ms` | `0.320 ms` | **5.18×** |
| `table_scan_count` | `0.093 ms` | `0.080 ms` | **1.16×** |
| `indexed_range_between` | `0.102 ms` | `0.066 ms` | **1.55×** |
| `inner_join_indexed` | `0.026 ms` | `0.031 ms` | **`0.84×`** ✓ faster |
| `aggregate_group_by` | `0.205 ms` | `0.298 ms` | **`0.69×`** ✓ faster |
| `create_index_2000` | `4.616 ms` | `1.258 ms` | **3.67×** |
| `vacuum_after_50pct_delete` | `5.572 ms` | `1.549 ms` | **3.60×** |

#### Suite B/C: `PRAGMA journal_mode = WAL` (`NORMAL` / `FULL`, `wal_autocheckpoint = 1000`)

- **Write-path & `PatchRanges` gains (`v0.6.0`):** `UndoCopy` page clones dropped from `14 → 6` (`1,023` `PatchOp`s) on `prepared_update_500_indexed` (`WAL + FULL`: `4.382 → 3.602 ms`) and `20 → 7` (`1,498` `PatchOp`s) on `prepared_delete_500_indexed`; `prepared_insert_2000_0idx` improved to `1.433 ms` (`WAL + NORMAL`, `2.20×` vs. C) and `1.566 ms` (`WAL + FULL`, `1.88×` vs. C); `wal_checkpoint_truncate` improved to `1.574 ms` (`WAL + NORMAL`) and `1.153 ms` (`WAL + FULL`).
- **Aggregations:** `aggregate_group_by` beats SQLite `3.54.1` C at `0.203 ms` (**`0.75×`**, NORMAL) and `0.217 ms` (**`0.78×`**, FULL).
- **Streaming & DP join query engine (`n5_3_query_bench`):** `6a_left_join_indexed_2000` improved `2.82×` (`3.637 → 1.291 ms`), `1_compound_prefix_range_tbl` `0.056 ms`, `3a_order_by_index_asc` `0.037 ms`, `5_hash_join_2000x2000_inner` `1.319 ms`, `6b_left_join_hash_2000` `1.354 ms`.

---

## Roadmap

- **`v0.6.0` (shipped):** Modularized `executor`/`pager`/`transaction`, write-path CPU & `PageCache` `O(1)` LRU + `> 64` dirty-page transactions, nested `SAVEPOINT` + RAII `Savepoint`, `OR IGNORE`/`REPLACE` + `RETURNING`, `CREATE`/`DROP VIEW`, `FOREIGN KEY` enforcement, partial indexes (`WHERE`), DP join optimizer, `max_operator_memory`, and sealed `crates.io`-ready public API.
- **`v0.5.1` (shipped):** Deep-audit correctness patch release across WAL locking, `FileWalStore` inode revalidation, pager statement undo, Format 3 bounds checks, planner/executor/API fixes (`SESSION_COUNTERS`, correlated joins, covering indexes, `UPSERT`, `ALTER TABLE CHECK`), `O(1)` `DistinctSet`, and expanded `sqlite-sim` differential fuzzing.
- **`v0.5.0` (shipped):** Persistent WAL handle & validation optimization (`WOpen = 0`), deadlock-free 3-tier multi-process WAL concurrency, streaming query engine (`RowStream`, `HashJoin`, covering scans, Top-N `LIMIT`), `UNIQUE`/`CHECK`/`UPSERT`/CTEs/subqueries/compound `SELECT`, and ergonomic Rust API (`OpenOptions`, `Params`, `FromSql`, `Rows`, closure transactions, structured errors).
- **`v0.7.0` (next):** Window functions, triggers, `UPDATE ... FROM`, `WITHOUT ROWID` / `STRICT` tables, and external sort/hash spill.

---

## Documentation

- [`docs/architecture.md`](./docs/architecture.md) — Crate boundaries, execution pipeline, and transaction lifecycle
- [`docs/compatibility-matrix.md`](./docs/compatibility-matrix.md) — SQL dialect coverage and intentional differences from C SQLite
- [`docs/storage-format.md`](./docs/storage-format.md) — Format 3 header layout, B-tree framing, and WAL checksums
- [`docs/cli-reference.md`](./docs/cli-reference.md) — Flags, dot-commands, and scripting interface
- [`benchmarks/README.md`](./benchmarks/README.md) — Benchmark methodology & versioned baselines
- [`LICENSE`](./LICENSE) & [`NOTICE.md`](./NOTICE.md) — MIT license and notices
