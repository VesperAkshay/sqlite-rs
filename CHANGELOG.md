# Changelog

All notable changes to `sqlite-rs` are documented in this file.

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
