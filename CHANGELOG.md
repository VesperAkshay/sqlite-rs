# Changelog

All notable changes to `sqlite-rs` are documented in this file.

## [0.3.0] - 2026-11-30

### Added
- **Deterministic Simulation & Fault Injection Crate (`crates/sqlite-sim`, Milestones N3.1–N3.2)**:
  - Added a deterministic `SplitMix64` / `Xoshiro256**` trace generator across 4 workload profiles (`dml-heavy`, `ddl-churn`, `prepared-and-schema`, `full-mix`), batched `.mode quote` differential comparison against SQLite `3.55.0`, and a transaction-aware `ddmin` shrinker preserving `.simtrace` + `.sql` artifacts.
  - Added a byte-oriented volatile/durable `FileBufferModel` and `FaultController` supporting `TransientIo`, `PowerLossCrash` (`DropUnsynced`, `DurablePlusSubset`), `TornCrash` (`DurablePlusTornPrefix`), contiguous-write 4-outcome partial-failure injection (`FaultOp::StoreWriteContiguous`), and Mode C recovery-crash (`RecoveryCrash`) idempotency sweeps (`70,000` differential steps and `4,144` CLI fault-sweep boundary cases verified with `0` failures).
- **Opt-In Write-Path Telemetry (`write-profile` feature, Milestone N3.3)**:
  - Added zero-default-overhead internal phase, undo, index-comparison, and store/journal call counters alongside immutable per-phase SQLite `3.55.0` C API baselines (`benchmarks/baseline-n3.3-write-path.md` through `benchmarks/baseline-v0.3.0.md`) and expanded the C API scorecard ([`sqlite_c_bench.c`](benchmarks/sqlite_c_bench.c) / [`scorecard_v030.rs`](crates/sqlite-core/examples/scorecard_v030.rs)) to 15 cross-workload benchmarks.

### Changed
- **Write-Path v2 Optimizations (Milestones N3.4–N3.5)**:
  - Eliminated decoded `Vec<Value>` allocations on secondary-index B-tree mutations (`index_dec_allocs = 0`) using borrowed `ValueRef` comparisons against raw index cell bytes (`n3.4a-index-raw-cells.md`).
  - Replaced full 4 KB statement undo copies for localized edits with intra-transaction byte-range `BatchUndoOp::{FullPage, PatchRanges}` + `undo_arena` (`-97.9%` statement undo page copies on 2-index `2000`-row inserts, `6,081 -> 126`, while keeping Layer B rollback-journal pre-images isolated and unchanged; `n3.4b-statement-undo.md`).
  - Added rightmost-leaf table append hints, right-biased `balance_quick` splits (`prepared_insert_2000_0idx` DB pages `23 -> 13`), primary-key / indexed `UPDATE` & `DELETE` access paths with Halloween protection and exact-byte unchanged-index skips, and in-place table leaf mutations (`n3.5a-table-append-seek.md`).
  - Added contiguous dirty-page commit coalescing (`WritablePageStore::write_contiguous_pages`) with growth-safe pre-write Page 1 validation and 256 KiB chunked rollback-journal pre-image appends (`commit_write_calls` reduced `58.8%–97.4%` and `journal_append_calls` reduced `50.0%–95.0%` in `n3.5b-commit-coalescing.md`, with mixed wall-time deltas across workloads under Windows NTFS `synchronous=FULL` flush variance).
- **Verified `v0.3.0` Scorecard & Known Limitations (Milestone N3.6)**:
  - Across 15 workloads on Windows x86_64 (`4096`-byte pages, `DELETE` journal, `synchronous = FULL`, `warmup = 3`, `measured = 11` in [`benchmarks/baseline-v0.3.0.md`](benchmarks/baseline-v0.3.0.md)), cumulative write medians improved `26.8%–88.0%` vs. N3.3 (`prepared_insert_2000_0idx`: `2.487 ms` / `1.23x` vs. C; `prepared_insert_2000_2idx`: `6.522 ms` / `2.13x`; `prepared_update_500_indexed`: `4.758 ms` / `2.78x`; `prepared_delete_500_indexed`: `3.511 ms` / `2.02x`; `create_index_2000`: `3.911 ms` / `2.25x`; `vacuum_after_50pct_delete`: `4.635 ms` / `2.05x`), while autocommit point lookups (`0.78x`), `inner_join_indexed` (`0.98x`), and `aggregate_group_by` (`0.88x`) match or edge SQLite `3.55.0`.
  - **Known limitation:** `prepared_point_x1000_in_tx` (`35.387 ms` vs. `0.409 ms` = `86.52x`) is caused by `seek_index_range_page` in [`cursor.rs`](crates/sqlite-types/src/btree/cursor.rs) eagerly copying all cell payloads on each visited index page into heap `Vec`s and decoding every record before linearly scanning; left untouched in `v0.3.0` and targeted alongside WAL mode for `v0.4.0`.
  - Expanded workspace verification to `233` default tests (`+ 4` `#[ignore]` exhaustive fault-sweep tests) across 7 crates (`#![forbid(unsafe_code)]`, `std`-only, zero third-party dependencies in `Cargo.lock`).

### Fixed
- **SQLite `3.55.0` Rowid Fallback Parity (`resolve_insert_rowid`)**: When a non-`AUTOINCREMENT` table's `max_rowid` reaches `i64::MAX`, implicit `NULL` / omitted-rowid `INSERT`s now deterministically probe up to `100` positive candidate rowids (`1..=i64::MAX` via `SplitMix64`) against both in-batch keys and the table B-tree before reporting exhaustion (`fail-seed-0000000000000019` differential fix).
- **Simulator Multi-Statement Fault Atomicity (`crates/sqlite-sim`)**: Propagated injected storage errors (`TransientIo` / crash) out of `SimOp::Begin` and `SimOp::WithTransactionBatch` closures instead of swallowing statement failures and committing partial batches, while preserving absorption of ordinary non-fault SQL constraint probes.

## [0.2.0] - 2026-11-29

`sqlite-rs` is a pure-Rust (`#![forbid(unsafe_code)]`, `std`-only, zero third-party dependencies in `Cargo.lock`) embedded relational engine compatible with SQLite Format 3 databases and `DELETE`-mode rollback journals. It is not a drop-in replacement for upstream `libsqlite3`'s complete SQL dialect or C ABI.

### Added
- **Owned `PreparedStatement` API & Parameter Binding (Milestone N1)**:
  - Added `Database::prepare` and `TransactionSession::prepare` returning owned `PreparedStatement` values (holding no borrow of `Database` or `TransactionSession`), enabling multiple simultaneous statements across transactions and DDL boundaries.
  - Added the `ToSql` trait for Rust primitives, strings, byte slices, `Option<T>`, `Value`, and references, supporting positional (`?`, `?NNN`) and named (`:name`, `@name`, `$name`) placeholders (`bind`, `bind_named`, `bind_all`, `bind_values`, `clear_bindings`, `reset`, `bound_values`).
  - Added `execute_prepared`, `query_prepared`, and `query_prepared_with_stats`, compiled `PhysicalPlan` reuse with dual schema invalidation (`schema_cookie` + local `Catalog` version/generation), and `[NOT] IN (expr, ...)` predicate evaluation (`185,346.5 ops/s` on `prepared_batch_insert_2000`, `1.32x` faster than ad-hoc SQL).
- **`DROP TABLE` / `DROP INDEX` & Freelist Reclamation (Milestone N2.1)**:
  - Added `DROP TABLE [IF EXISTS]` and `DROP INDEX [IF EXISTS]` with full transaction rollback and crash recovery.
  - Added SQLite Format 3 multi-trunk freelist reclamation of dropped/emptied table, index, and overflow pages (`header[32..40]`) and priority page reuse during subsequent allocations before extending the file.
- **`ALTER TABLE` & Short-Record `DEFAULT` Semantics (Milestone N2.2)**:
  - Added `ALTER TABLE ... RENAME TO ...` (atomically rewriting schema SQL, explicit indexes, `sqlite_autoindex_*`, and `sqlite_stat1`), `ALTER TABLE ... RENAME COLUMN ... TO ...`, and `ALTER TABLE ... ADD COLUMN ... [NOT NULL] [DEFAULT ...]`.
  - Added SQLite-compatible short-record decoding and `DEFAULT` materialization for constant literal defaults (integers, reals, signed numeric literals, strings, `NULL`, and `X'...'` blobs; non-constant default expressions are rejected), plus keyword-as-identifier handling and quoted-identifier rewrite safety.
- **Diagnostic & Metadata `PRAGMA`s & Structural Integrity Checking (Milestone N2.3)**:
  - Implemented 13 diagnostic and metadata pragmas (`table_info`, `index_list` in reverse-creation order including `sql IS NULL` auto-indexes, `index_info`, `page_size`, `page_count`, `freelist_count`, `schema_version`, `journal_mode`, `synchronous`, transactional `i32`-validated setters/getters for `user_version` and `application_id`, `integrity_check`, and `quick_check`); unknown pragma names return an empty `QueryResult` rather than emulating all upstream SQLite pragmas.
  - `PRAGMA journal_mode` reports `"delete"` on disk (`"memory"` for `:memory:`) and `PRAGMA synchronous` reports `2` (`FULL`); unsupported journal/sync modes return explicit `EngineError::Execution` errors.
- **`VACUUM` Compaction & Post-Truncation Recovery (Milestone N2.4)**:
  - Added crash-safe `VACUUM [main]` using lock-first cache validation, an in-memory compacted shadow rebuild (`MemoryPageStore` + `MemoryJournalStore`, rather than a temp disk file) preserving rowids, overflow chains, short-record defaults, `sqlite_stat1`, explicit indexes, and derived `sqlite_autoindex_*` constraints, rollback-journal copy-back, and physical file truncation (`truncate_pages`).
  - Synced Page 1 `version_valid_for` (`[92..96)`) with bumped `change_counter` (`[24..28)`), incremented `schema_cookie` (`[40..44)`), and cleared freelist (`[32..40)`) and auto-vacuum header fields (`[52..56)`, `[64..68)`).
  - Updated `sqlite-journal` `recover_hot_journal` to inspect `JournalHeader::initial_db_pages` and regrow truncated files via `allocate_pages` before replaying pre-images after mid-`VACUUM` crashes.

### Changed
- Refreshed [`basic_usage.rs`](crates/sqlite-core/examples/basic_usage.rs), [`README.md`](README.md), [`docs/`](docs/compatibility-matrix.md), and archived the [`v0.2.0` benchmark baseline](benchmarks/baseline-v0.2.0.md) (`aggregate_group_by` at `0.210 ms`, `0.41x` execution time ratio / `2.44x` faster than SQLite `3.55.0`; `batch_insert_2000` at `14.216 ms`, `42.78x` faster than `v0.1.0`).
- Expanded the workspace test suite from `148` tests (`v0.1.0`) to `199` tests across all 6 crates (`#![forbid(unsafe_code)]`, `std`-only, zero third-party dependencies).

## [0.1.0] - 2026-11-29

### Added
- Initial pure-Rust (`#![forbid(unsafe_code)]`, `std`-only) SQLite Format 3 embedded engine (`sqlite-types`, `sqlite-storage`, `sqlite-pager`, `sqlite-journal`, `sqlite-core`, and `sqlite-cli`) with `DELETE`-mode rollback journal crash recovery, 5-state file locking, cost-based query planner, joins/aggregates, `ANALYZE`, `EXPLAIN QUERY PLAN`, warm cache coherence, and streaming zero-allocation projection/aggregation (`148` tests).
