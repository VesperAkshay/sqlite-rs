# Changelog

All notable changes to `sqlite-rs` are documented in this file.

## [0.2.0] - 2026-11-29

### Added
- **Owned `PreparedStatement` API & Parameter Binding (Milestone N1)**:
  - Added `Database::prepare` and `TransactionSession::prepare` returning owned `PreparedStatement` values (no borrow of `Database` or `TransactionSession`), enabling multiple simultaneous statements across transactions and DDL boundaries.
  - Added the `ToSql` trait for Rust primitives, strings, byte slices, `Option<T>`, `Value`, and references, supporting positional (`?`, `?NNN`) and named (`:name`, `@name`, `$name`) placeholders (`bind`, `bind_named`, `bind_all`, `bind_values`, `clear_bindings`, `reset`, `bound_values`).
  - Added `execute_prepared`, `query_prepared`, and `query_prepared_with_stats`, compiled plan reuse with dual invalidation (`schema_cookie` + local `Catalog` version/generation), and `[NOT] IN (expr, ...)` predicate evaluation (`185,346.5 ops/s` on `prepared_batch_insert_2000`, `1.32x` faster than ad-hoc SQL).
- **`DROP TABLE` / `DROP INDEX` & Freelist Reclamation (Milestone N2.1)**:
  - Added `DROP TABLE [IF EXISTS]` and `DROP INDEX [IF EXISTS]` with transactional rollback and crash recovery.
  - Added SQLite Format 3 multi-trunk freelist reclamation of dropped/emptied table, index, and overflow pages (`header[32..40]`) and priority page reuse during subsequent allocations.
- **`ALTER TABLE` & Short-Record `DEFAULT` Semantics (Milestone N2.2)**:
  - Added `ALTER TABLE ... RENAME TO ...` (atomically rewriting schema SQL, explicit indexes, `sqlite_autoindex_*`, and `sqlite_stat1`), `ALTER TABLE ... RENAME COLUMN ... TO ...`, and `ALTER TABLE ... ADD COLUMN ... [NOT NULL] [DEFAULT ...]`.
  - Added SQLite-compatible short-record decoding and `DEFAULT` materialization across negative numeric literals, strings, `NULL`, and `X'...'` blobs, plus keyword-as-identifier handling and quoted-identifier rewrite safety.
- **Diagnostic & Metadata `PRAGMA`s & Structural Integrity Checking (Milestone N2.3)**:
  - Added read-only schema/header `PRAGMA`s: `table_info`, `index_list` (reverse-creation order, including `sql IS NULL` auto-indexes), `index_info`, `page_size`, `page_count`, `freelist_count`, `schema_version`, `journal_mode` (`"delete"` on disk, `"memory"` for `:memory:`), and `synchronous` (`2` / `FULL`).
  - Added transactional `i32`-validated setters for `PRAGMA user_version = N` and `PRAGMA application_id = N` (`[60..64)` / `[68..72)`), unknown-PRAGMA empty result parity with SQLite 3.55.0, and structural `PRAGMA integrity_check` / `quick_check`.
- **`VACUUM` Compaction & Post-Truncation Recovery (Milestone N2.4)**:
  - Added crash-safe `VACUUM [main]` using lock-first cache validation, an in-memory compacted shadow database rebuild (preserving rowids, overflow chains, short-record defaults, `sqlite_stat1`, explicit indexes, and derived `sqlite_autoindex_*` constraints), rollback-journal copy-back, and physical file truncation (`truncate_pages`).
  - Synced Page 1 `version_valid_for` (`[92..96)`) with bumped `change_counter` (`[24..28)`), incremented `schema_cookie` (`[40..44)`), and cleared freelist (`[32..40)`) and auto-vacuum header fields (`[52..56)`, `[64..68)`).
  - Updated `sqlite-journal` `recover_hot_journal` to regrow truncated files back to `initial_db_pages` before replaying pre-images after mid-`VACUUM` crashes.

### Changed
- Refreshed [`basic_usage.rs`](crates/sqlite-core/examples/basic_usage.rs), [`README.md`](README.md), [`docs/`](docs/compatibility-matrix.md), and archived the [`v0.2.0` benchmark baseline](benchmarks/baseline-v0.2.0.md).
- Expanded the workspace test suite from `148` tests (`v0.1.0`) to `199` tests across all 6 crates (`#![forbid(unsafe_code)]`, `std`-only, zero third-party dependencies).

## [0.1.0] - 2026-11-29

### Added
- Initial pure-Rust (`#![forbid(unsafe_code)]`, `std`-only) SQLite Format 3 embedded engine (`sqlite-types`, `sqlite-storage`, `sqlite-pager`, `sqlite-journal`, `sqlite-core`, and `sqlite-cli`) with `DELETE`-mode rollback journal crash recovery, 5-state file locking, cost-based query planner, joins/aggregates, `ANALYZE`, `EXPLAIN QUERY PLAN`, warm cache coherence, and streaming zero-allocation projection/aggregation (`148` tests).
