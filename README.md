<div align="center">

<img src="./assets/logo.png" alt="sqlite-rs logo" width="260" />

<br /><br />

<img src="./assets/hero-banner.svg" alt="sqlite-rs — SQLite Format 3 B-Tree & WAL database engine in safe Rust" width="100%" />

<br />

<p>
  <a href="https://github.com/VesperAkshay/sqlite-rs/actions">
    <img src="https://img.shields.io/github/actions/workflow/status/VesperAkshay/sqlite-rs/ci.yml?branch=main&style=flat-square&label=CI&labelColor=111113&color=27272A" alt="CI Status" />
  </a>
  <img src="https://img.shields.io/badge/version-v0.8.0-E54D2E?style=flat-square&labelColor=111113" alt="Version v0.8.0" />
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

**`sqlite-rs` (`v0.8.0`)** is a clean-room, Rust-native relational database engine targeting on-disk compatibility with SQLite **Format 3** `.db`, rollback-journal (`DELETE`), and write-ahead log (`WAL`) files — written without C FFI, without third-party dependencies in `Cargo.lock`, and with `#![forbid(unsafe_code)]` enforced across the entire workspace (MSRV `1.89`, Rust 2024 edition).

| Property | Implementation |
| :--- | :--- |
| **Memory Safety** | Workspace-wide `#![forbid(unsafe_code)]`, `std`-only, zero third-party crate dependencies |
| **Format 3 Storage** | B-tree table/index pages (`rowid` & `WITHOUT ROWID`), overflow chains, `auto_vacuum` (`NONE`/`FULL`/`INCREMENTAL`), multi-trunk freelist reuse, `sqlite_schema` / `sqlite_stat1` |
| **Durability & Isolation** | ACID rollback journals (`DELETE`), Format 3 `-wal` with LE/BE checksums, MVCC snapshot `WalIndex`, unbounded dirty-page spill, `VACUUM` |
| **Joins (development branch)** | `JOIN ... USING`, `NATURAL JOIN`, `RIGHT JOIN` and `FULL OUTER JOIN`. Unqualified `*` lists shared keys once. Qualified columns retain each side's value, including NULLs for unmatched rows. |
| **SQL & Optimizer** | Window functions, `UPDATE ... FROM`, `FILTER`, `NULLS FIRST/LAST`, `STRICT`, `GENERATED` (`VIRTUAL`/`STORED`), expression indexes, `BEFORE`/`AFTER`/`INSTEAD OF` triggers/`RAISE`, `SAVEPOINT`, `RETURNING`, views, `FOREIGN KEY`, partial indexes, `ALTER TABLE DROP COLUMN`, CTEs on `INSERT`/`UPDATE`/`DELETE`, date/time & core scalars, row values, `||`, external spill (`Sort`/`HashJoin`/`GroupBy`/`Distinct`/`Window`), `OR` factoring, outer-bound index seeks |
| **Safe Rust API** | `OpenOptions`, `PreparedStatement`, `params![]`, strict `FromSql`, lending `Rows`/`MappedRows`, `Savepoint` RAII, `max_operator_memory` |
| **Crash Verification** | `sqlite-sim` differential oracle (`150,000` steps including `--swarm`/`--doublecheck`, `0` failures vs. SQLite `3.54.1`) + `4,648` CLI crash/I/O fault-injection cases + `7/7` `fault_exhaustive` |

> **Scope note:** Compatibility with SQLite's on-disk file format, rollback-journal, and `-wal` protocol does not make `sqlite-rs` a drop-in replacement for upstream `libsqlite3`. Under `#![forbid(unsafe_code)]` (`std`-only whole-file locks + sidecar `<db>-lck`/`<db>-wal-lck` locks), live concurrent multi-process access is supported for `sqlite-rs <-> sqlite-rs` in both `DELETE` and `WAL` modes, while `sqlite-rs <-> upstream sqlite3` interoperability is quiescent/serialized (Unix `flock` and SQLite's POSIX `fcntl` byte-range locks live in separate lock tables and do not interlock). On Unix, `PRAGMA synchronous` (`OFF` | `NORMAL` | `FULL` | `EXTRA`) governs file and parent-directory `fsync` barriers: `OFF` skips syncs; `NORMAL` skips parent-dir `fsync` in `DELETE` and per-commit `-wal` syncs in `WAL`; `FULL` (default) syncs parent directories on creation of new `.db`, `-journal`, and `-wal` files and syncs `-wal` on every commit; `EXTRA` adds a non-fatal post-unlink parent-directory `fsync` after deleting `-journal` in `DELETE` mode (and matches `FULL` in `WAL`). On Windows, parent-directory sync is an intentional no-op relying on file-handle flushes, matching SQLite's Windows VFS. Only UTF-8 databases (`PRAGMA encoding = 'UTF-8'`) are supported; UTF-16 databases are rejected without modification. `JSON1`, `ATTACH DATABASE` / `TEMP`, `VACUUM INTO`, Rust UDFs, and SQLite's C API are not yet implemented (targeted for `v0.9.0`). See [docs/compatibility-matrix.md](docs/compatibility-matrix.md).

---

## Architecture

<img src="./assets/architecture.svg" alt="sqlite-rs 7-crate workspace architecture" width="100%" />

<br />

| Crate | Scope |
| :--- | :--- |
| `sqlite-cli` | Thin CLI binary (`sqlite-rs`) and interactive SQL REPL (`--mode`, `--nullvalue`, `--blob-mode`, `--readonly`, `--stats`, dot commands) |
| `sqlite-core` | SQL lexer/parser, catalog & `sqlite_stat1` loader, logical & cost-based DP planner, `PreparedStatement`, streaming executor, embedded Rust API |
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

See [crates/sqlite-core/examples/api_quickstart.rs](crates/sqlite-core/examples/api_quickstart.rs) (and [crates/sqlite-core/examples/basic_usage.rs](crates/sqlite-core/examples/basic_usage.rs)):

```rust
use sqlite_core::{Database, EngineError, OpenOptions, PageSize, params};

fn main() -> Result<(), EngineError> {
    let _opts = OpenOptions::new()
        .page_size(PageSize::new(4096)?)
        .cache_capacity(256)
        .max_operator_memory(16 * 1024 * 1024);
    let mut db = Database::open_in_memory()?;

    db.execute(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score INTEGER CHECK (score >= 0));",
    )?;

    db.transaction(|tx| -> Result<(), EngineError> {
        tx.execute_params(
            "INSERT INTO users (name, score) VALUES (?1, ?2);",
            params!["Akshay", 98_i64],
        )?;
        let mut sp = tx.savepoint("temp")?;
        sp.execute_params(
            "INSERT INTO users (name, score) VALUES (?1, ?2);",
            params!["discarded", 0_i64],
        )?;
        sp.rollback()?;
        Ok(())
    })?;

    let top: (i64, String, i64) = db.query_row(
        "SELECT id, name, score FROM users WHERE score >= ?1 ORDER BY score DESC LIMIT 1;",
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

## Packaging and release order

These workspace names are provisional. The crates.io index already contains
[`sqlite-types`](https://crates.io/crates/sqlite-types) and
[`sqlite-core`](https://crates.io/crates/sqlite-core). Before release, resolve
ownership or choose a consistent prefix, recheck every name including underscore
variants, and update package names, dependency mappings and versions together.

Publish in dependency order, waiting for each version to appear in the index
before packaging its dependents.

1. `sqlite-types`
2. `sqlite-storage`
3. `sqlite-journal`
4. `sqlite-pager`
5. `sqlite-core`
6. `sqlite-cli` (binary `sqlite-rs`)

`sqlite-sim` is private. The publishable crates ship local copies of the MIT
license and the small database fixtures used by their tests. Keep those copies
in sync with the root `LICENSE` and `tests/fixtures`. Oracle tests also need a
SQLite CLI on `PATH` or configured through `SQLITE3_BIN`.

## Verification & Benchmarks

Correctness is verified continuously through workspace unit/integration tests, strict `clippy::pedantic` + `rustdoc` lints, and deterministic differential & fault-injection campaigns in `sqlite-sim`.

<img src="./assets/sim-crash-loop.svg" alt="sqlite-sim deterministic crash and recovery loop" width="100%" />

<br />

- **Continuous CI (every push & PR):** Pinned SQLite **`3.54.1`** oracle built from the SHA-256-verified official autoconf archive (`926ef8d3...4e`) and cached across Ubuntu, macOS, and Windows; MSRV `1.89` check; `cargo fmt`, `clippy -D warnings`, workspace tests including `sqltest_runner` (**0 skips enforced** via `CI=true` / `SQLITE_RS_REQUIRE_ORACLE=1`) and `sim_ci` (`19/19`); plus a dedicated `differential-and-fault` job running `fault_exhaustive` (`7/7`, `live_unusable = 0`), `20,000` differential + `--swarm` + `--doublecheck` + `--check-properties` steps (`DELETE` + `WAL`), and CLI `--fault-sweep --fault-sweep-io --differential --shrink` (`DELETE` + `WAL`).
- **On-demand / weekly (`full-differential.yml`):** Full **`150,000`-step** differential sweep (`75` seeds × `250` steps × `4` profiles × `2` journal modes) + `full-mix` swarm (`20×250×2`) + 4-profile CLI `--fault-sweep --fault-sweep-io` against pinned SQLite `3.54.1`.
- **Differential simulation (`v0.8.0` baseline):** `150,000 / 150,000` steps passed across `600/600` seeds with `0` failures vs. SQLite `3.54.1`; `4,648` CLI `--fault-sweep --fault-sweep-io` boundary cases (`DELETE` + `WAL`).
- **TPC-H (`SF=0.01`, `WAL`, verified against SQLite `3.54.1`):** `10/10` queries verified in both unlimited RAM (`Q1 = 63.84 ms` / `0.40x`, `Q4 = 16.18 ms` / `0.99x`, `Q14 = 9.66 ms` / `0.61x`, `Q19 = 77.60 ms` / `3.37x`) and `64 KiB` `--work-mem` external-spill mode (see [`benchmarks/baseline-v0.8.0.md`](benchmarks/baseline-v0.8.0.md)).

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo run --locked --release -p sqlite-core --example scorecard_v040 -- --journal-mode delete --synchronous full
cargo run --locked --release -p sqlite-core --example scorecard_v040 -- --journal-mode wal --synchronous normal
```

### Scorecard (`v0.8.0` vs. SQLite `3.54.1` C)

> Windows x86_64 · `4096`-byte pages · `warmup = 3`, `measured = 11` runs vs. SQLite `3.54.1` C API (see [`benchmarks/baseline-v0.8.0.md`](benchmarks/baseline-v0.8.0.md))

<img src="./assets/benchmarks.svg" alt="sqlite-rs benchmark scorecard" width="100%" />

<br />

#### Suite A: `PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL`

| Workload | `sqlite-rs` Median | SQLite 3.54.1 C Median | Ratio |
| :--- | ---: | ---: | ---: |
| `prepared_insert_2000_0idx` | `9.446 ms` | `2.448 ms` | **3.86×** |
| `prepared_insert_2000_1idx` | `11.888 ms` | `3.788 ms` | **3.14×** |
| `prepared_insert_2000_2idx` | `18.354 ms` | `3.739 ms` | **4.91×** |
| `prepared_update_500_indexed` | `5.197 ms` | `1.964 ms` | **2.65×** |
| `prepared_delete_500_indexed` | `5.275 ms` | `1.758 ms` | **3.00×** |
| `prepared_indexed_point_x200` (autocommit) | `6.605 ms` | `6.424 ms` | **1.03×** |
| `prepared_point_x1000_in_tx` | `1.902 ms` | `0.315 ms` | **6.04×** |
| `table_scan_count` | `0.095 ms` | `0.077 ms` | **1.23×** |
| `indexed_range_between` | `0.219 ms` | `0.063 ms` | **3.48×** |
| `inner_join_indexed` | `0.036 ms` | `0.029 ms` | **1.24×** |
| `aggregate_group_by` | `0.210 ms` | `0.304 ms` | **`0.69×`** ✓ faster |
| `create_index_2000` | `6.993 ms` | `1.778 ms` | **3.93×** |
| `vacuum_after_50pct_delete` | `6.418 ms` | `1.834 ms` | **3.50×** |

#### Suite B/C: `PRAGMA journal_mode = WAL` (`NORMAL` / `FULL`, `wal_autocheckpoint = 1000`)

- **Aggregations & Checkpoints:** `aggregate_group_by` beats SQLite `3.54.1` C at `0.228 ms` (**`0.78×`**, NORMAL) and `0.343 ms` (**`0.95×`**, FULL); `wal_checkpoint_truncate` runs in `2.369 ms` (`1.53×`, NORMAL) and `2.245 ms` (`3.03×`, FULL).
- **Known `v0.8.0` WAL/write regressions:** Sidecar lock hardening increased per-statement WAL autocommit overhead (`prepared_indexed_point_x200`: `19.044 ms` / `49.98×` in NORMAL, `12.118 ms` / `26.87×` in FULL; `prepared_insert_2000_0idx`: `7.613 ms` / `6.17×` in NORMAL, `9.401 ms` / `10.94×` in FULL; `inner_join_indexed`: `0.103 ms` / `34.33×` in NORMAL).
- **Streaming & DP join query engine (`n5_3_query_bench`):** `2_covering_index_scan` `0.071 ms`, `3b_order_by_index_desc` `0.067 ms`, `5_hash_join_2000x2000_inner` `1.769 ms`, `6b_left_join_hash_2000` `1.413 ms`.

---

## Roadmap

- **`v0.8.0` (shipped):** `||` concat, row values, date/time & core scalars, `ALTER TABLE DROP COLUMN`, `WITH` CTEs on `INSERT`/`DELETE`, `INSTEAD OF` view triggers, external temp-file spill (`Sort`/`HashJoin`/`GroupBy`/`Distinct`/`Window`) + `PRAGMA temp_store`, unbounded dirty-page spill + `PRAGMA cache_size`, persistent B-tree write cursors, `WITHOUT ROWID`, `PRAGMA auto_vacuum` / `incremental_vacuum`, `OR` factoring + outer-bound index seeks, `tpch_bench`, and `150,000`-step `--swarm` differential parity (`benchmarks/baseline-v0.8.0.md`).
- **`v0.7.0` (shipped):** Full SQL Window Functions (`OVER`, named `WINDOW`, `ROWS`/`RANGE`/`GROUPS`, `EXCLUDE`), `UPDATE ... FROM`, aggregate `FILTER (WHERE ...)`, `ORDER BY ... NULLS FIRST/LAST`, `STRICT` tables, `VIRTUAL`/`STORED` generated columns, expression indexes, `CREATE`/`DROP TRIGGER` with `RAISE(...)` and `PRAGMA recursive_triggers`, `INTEGER PRIMARY KEY AUTOINCREMENT` Format 3 fix, multi-way overflow leaf splits, and `120,000`-step differential parity vs. SQLite `3.54.1`.
- **`v0.6.0` (shipped):** Modularized `executor`/`pager`/`transaction`, write-path CPU & `PageCache` `O(1)` LRU + `> 64` dirty-page transactions, nested `SAVEPOINT` + RAII `Savepoint`, `OR IGNORE`/`REPLACE` + `RETURNING`, `CREATE`/`DROP VIEW`, `FOREIGN KEY` enforcement, partial indexes (`WHERE`), DP join optimizer, `max_operator_memory`, and a smaller public API.
- **`v0.5.1` (shipped):** Deep-audit correctness patch release across WAL locking, `FileWalStore` inode revalidation, pager statement undo, Format 3 bounds checks, planner/executor/API fixes (`SESSION_COUNTERS`, correlated joins, covering indexes, `UPSERT`, `ALTER TABLE CHECK`), `O(1)` `DistinctSet`, and expanded `sqlite-sim` differential fuzzing.
- **`v0.5.0` (shipped):** Persistent WAL handle & validation optimization (`WOpen = 0`), deadlock-free 3-tier multi-process WAL concurrency, streaming query engine (`RowStream`, `HashJoin`, covering scans, Top-N `LIMIT`), `UNIQUE`/`CHECK`/`UPSERT`/CTEs/subqueries/compound `SELECT`, and ergonomic Rust API (`OpenOptions`, `Params`, `FromSql`, `Rows`, closure transactions, structured errors).
- **`v0.9.0` (next):** Full `JSON1` (`->`/`->>`, `json_each`/`json_tree`, `json_group_*`), `TEMP` & `ATTACH DATABASE` with Format 3 super-journal, Rust UDFs/collations, `VACUUM INTO` / Backup API, `interrupt_handle`, and `sqlite-cli --mcp`.

---

## Documentation

- [`docs/architecture.md`](./docs/architecture.md) — Crate boundaries, execution pipeline, and transaction lifecycle
- [`docs/compatibility-matrix.md`](./docs/compatibility-matrix.md) — SQL dialect coverage and intentional differences from C SQLite
- [`docs/storage-format.md`](./docs/storage-format.md) — Format 3 header layout, B-tree framing, and WAL checksums
- [`docs/cli-reference.md`](./docs/cli-reference.md) — Flags, dot-commands, and scripting interface
- [`benchmarks/README.md`](./benchmarks/README.md) — Benchmark methodology & versioned baselines
- [`LICENSE`](./LICENSE) & [`NOTICE.md`](./NOTICE.md) — MIT license and notices
