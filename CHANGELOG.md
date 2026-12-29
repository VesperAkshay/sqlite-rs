# Changelog

All notable changes to `sqlite-rs` are documented in this file.

## [Unreleased]

- Search text with [sqlite-rs-fts](crates/sqlite-fts). Standard SQLite triggers
  track edits, and BM25 sees pending rows in the current transaction.
  Combine text and vector ranks with [reciprocal rank fusion](docs/search-and-hybrid.md).
- Project borrowed columns or seek index keys from `TvfContext`. Vector scans
  and reranking skip decoding unrelated fields.

- Register connection-local table functions through `TableValuedFn`. A read-only
  `TvfContext` streams rowid tables and performs point lookups in the caller's
  transaction, including pending writes. Registration changes invalidate plans.
- Add the optional [sqlite-rs-vec](crates/sqlite-vec) workspace crate for
  finite f32 vectors, signed 8-bit and binary quantization, deterministic SQL
  distances, filtered exact top-k search and compressed candidate reranking.
  See [vector storage and search](docs/vector-format.md) for the wire format
  and query examples.

## [0.12.0] - 2026-12-29

Extend SQL with Rust functions and collations, observe transaction changes, and transfer data directly from the shell.

### Upgrading from 0.11

- Register the functions and collations required by your schema on every connection. Use the same ordering when opening indexed data. Custom aggregate window functions are unsupported.
- Callers constructing CLI settings with struct literals should initialize `CliArgs::commands` and `CliConfig::separator` or use `..Default::default()`. Exhaustive matches on the low-level `Collation` enum need a `Custom` arm.
- Download a platform archive and check its SHA-256 against `SHA256SUMS.txt`. To build the CLI from this tag, run `cargo install --git https://github.com/VesperAkshay/sqlite-rs --tag v0.12.0 --locked sqlite-rs-cli`.

### Durability and compatibility

- DELETE + FULL now requests a directory sync after unlinking the rollback journal, matching EXTRA. This adds one directory sync to ordinary FULL commits on Unix. It protects against an unsynced deletion restoring an old journal after power loss.
- Added SQLite 3.54.1 SQL logic tests in DELETE and WAL, application round trips, malformed image checks, directory-entry crash simulation and transaction-aware trace reduction.
- Added [stability guidance](docs/stability.md) and per-library API compatibility checks against crates.io.

### Rust extensions

- Register connection-local scalar and aggregate functions with borrowed arguments. Exact arity takes priority over a variadic registration. Mark stable scalar functions with `FunctionFlags::DETERMINISTIC` to use them in generated columns and expression or partial indexes.
- Register named text comparisons with `create_collation`. Register the same ordering on every connection before using a schema that depends on it. Rebuild affected indexes if comparison rules change. Function and collation changes invalidate prepared plans.
- Observe rowid-table changes with `set_update_hook`. Use `set_commit_hook` to veto a write and `set_rollback_hook` to observe a full rollback. Update notifications can precede a rollback.
- Creating an `AUTOINCREMENT` table now makes `sqlite_sequence` visible immediately, including inside a restore transaction.

### Shell

- Export SQL with `.dump [PATTERN]`, copy a live database with `.backup [SCHEMA] FILE` and load delimited records atomically with `.import [--csv|--ascii] [--skip N] FILE TABLE`.
- Use `.separator` or `--separator` for custom field separators. Repeat `--cmd` for startup commands. Long options taking values accept both `--flag=value` and `--flag value`.

## [0.11.0] - 2026-12-25

### Upgrade / API Notes

- Assignments to `secure_delete`, `case_sensitive_like`, `ignore_check_constraints`, `cache_spill`, `trusted_schema` and `mmap_size` now return an error. Earlier versions silently ignored these assignments. Their getters still return no rows. Review startup PRAGMAs before upgrading.
- `Limits::max_attached` defaults to ten attached databases. Add this field to exhaustive `Limits` literals or use `..Limits::default()`.
- `Database::backup_to` returns a `Backup`. Call `step(n)` until `BackupStep::Done`. Dropping an unfinished copy leaves the destination unchanged. Staging can use as much memory as the source database.
- `Database::open_blob` and `Transaction::open_blob` return a fixed-length `Blob` for TEXT or BLOB data. Pass `true` for read-only access. Use `Blob::close` to catch standalone commit errors. Byte writes bypass CHECK constraints and triggers.

### JSON and everyday SQL (Phase 4.3)

- Query text JSON1 with `json_each` and `json_tree`, including correlated joins. Both use the internal `TableValuedFn` interface. Extract values with `->` and `->>`, edit and merge documents, and aggregate rows with `json_group_array` and `json_group_object`. JSON5 input is accepted. Use `json_valid(x, 2)` to validate it explicitly. Binary JSONB remains unsupported.
- Create populated tables with `CREATE TABLE AS SELECT`, use `VALUES` as a query or derived table, and compare nullable expressions with `IS [NOT] DISTINCT FROM`.
- Added `quote()`, multi-argument scalar `min` and `max`, and `sqlite_version()`. The latter reports the SQLite compatibility target `3.54.1`. Cargo metadata provides the Rust package version.

### Temporary and attached databases (Phase 4.4a)

- Create connection-local `TEMP` objects, use `ATTACH` and `DETACH`, qualify object names and run schema-specific PRAGMAs.
- SQL transactions and savepoints can span databases. Multiple native rollback-journal files use a Format 3 [super-journal](docs/storage-format.md#multi-file-commits) for atomic commits. WAL commits remain independent across files.

### Snapshots, incremental I/O and compatibility (Phase 4.4b)

- Export compact snapshots with `VACUUM [schema] INTO expr`, including bound filenames and read-only WAL sources. Online backups read committed WAL frames and restart when the source changes.
- Read and patch BLOB fragments across overflow pages, reopen a handle on another row and roll back changes in a Rust transaction.
- `cache_size` preserves signed page and KiB settings. Change `page_size` before creating tables or during a rollback-mode disk rebuild. Header bytes 96–99 now record SQLite version number `3054001`.
- On views with `INSTEAD OF` triggers, `RETURNING` uses proposed values for inserts and updates and original values for deletes. Generated columns and indexes reject volatile functions. Clock-dependent date/time calls fail when evaluated in schema expressions.

## [0.10.0] - 2026-12-24

### Upgrade / API Notes

- Update `sqlite-rs-core` to `0.10.0` in Cargo. The Rust import remains `sqlite_core` and the minimum Rust version is 1.89. No public methods were removed or renamed. Existing owned queries and Format 3 databases need no migration.
- Review [runtime controls](docs/runtime-controls.md) if your application runs unusually deep expressions or large statements. Handle interruption and limit errors, and keep a wildcard arm when matching non-exhaustive errors.
- Normal locking remains the default. Use `PRAGMA locking_mode=EXCLUSIVE` only when one connection owns the database. Other connections can receive `Busy` while the owner holds locks.

### Storage and runtime

- Added `Vfs`, `VfsFile`, `MemoryVfs` and `StdFsVfs` for named files and `PlatformHooks` for time and randomness. CI now checks all five libraries for `wasm32-unknown-unknown`.
- Added `serialize` and `deserialize` to export a committed database image, including committed WAL pages, and open a copy in memory.
- Added `interrupt_handle`, progress callbacks and configurable limits for SQL length, expressions, recursive CTEs, triggers, rows and database growth.
- Changed the pager to hash integer page keys directly. Exclusive connections can retain a verified snapshot between reads.

### Prepared statements and scans

- Added `PreparedStatement::query_each_ref` and `RowRef`. Simple covering equality seeks lend values directly to callbacks. Other SELECTs materialize an owned result before iteration.
- Prepared updates and deletes with a bound integer primary key upper limit reuse mutation buffers on eligible tables. Schema changes invalidate the plan. Statement rollback retains undo even without a named savepoint.
- Reduced repeated page lookups and resolved covering projections before scanning. Hot loops batch interrupt checks while preserving progress handler intervals. See the [Windows benchmarks](benchmarks/baseline-v0.10.0.md).

## [0.9.0] - 2026-12-24

### Performance

- Reuse Windows lock and WAL handles with snapshot validation. Cache AUTOINCREMENT metadata and reuse prepared insert buffers.
- Cache covering lookup projections, filter hash matches before copying rows, reuse indexed join scratch space and move UPDATE rows into the mutation batch.
- In-transaction point reads took 1.02–1.04 µs per query in the [Windows benchmarks](benchmarks/baseline-v0.9.0.md).

### API and packaging

- Moved raw store types, store traits, page IDs, profiling hooks and the real-number formatter under the unsupported `sqlite_core::__internal` module. Added `Error` and `Transaction` aliases and re-exported `ValueRef` and `AutoVacuumMode`.
- Sealed `Params` and kept `ToSql` and `FromSql` open. Documented checked unsigned conversion and marked extensible modes and errors non-exhaustive.
- Made `PreparedStatement::reset` discard its cached plan without clearing bindings. Removed redundant resets from performance examples. Nested errors now delegate formatting to the underlying diagnostic.
- Added package file lists, local licenses, test fixtures and a release checklist. Public packages use the `sqlite-rs-*` prefix. Add `sqlite-rs-core` to import `sqlite_core`, or install `sqlite-rs-cli` for the `sqlite-rs` executable.

### Added
- Phase 2.2 adds `JOIN ... USING`, `NATURAL JOIN`, `RIGHT [OUTER] JOIN` and `FULL [OUTER] JOIN`. Qualified references keep the original keys. Unqualified keys come from the left for INNER and LEFT, the right for RIGHT, and the first non-NULL side for FULL.
- Nested loops, in-memory hash joins and partitioned disk joins preserve unmatched right rows after evaluating the entire ON predicate. The planner keeps WHERE filters above RIGHT and FULL joins.
- Phase 2.1 adds SQL transaction modes to the engine and CLI. Deferred transactions now wait for the first database access. Immediate transactions reserve a writer, and exclusive transactions also exclude readers in DELETE mode.
- Inserts evaluate parenthesized expressions and UTC date/time defaults for omitted columns. ALTER TABLE checks for existing rows before accepting a non-constant default.
- SQL now accepts block comments and bracketed identifiers alongside escaped backticks. The CLI preserves semicolons inside these identifiers.
- Added remainder, bitwise AND, OR, complement, and signed shifts with SQLite precedence and type conversion.
- **Pinned SQLite `3.54.1` Oracle & Continuous Differential/Fault CI (Phase 1.5):**
  - Added composite action `.github/actions/setup-sqlite/action.yml` downloading the official `sqlite-autoconf-3540100.tar.gz` (`3.54.1`), verifying its pinned SHA-256 (`926ef8d3eab93fbf6e06011901273eec076b25594a4e1cdadd50c987f4f6d64e`), compiling `sqlite3` natively with caching across Ubuntu, macOS, and Windows, exporting `SQLITE3_BIN`, and asserting `sqlite3 --version` starts with `3.54.1`.
  - Updated `upstream/UPSTREAM_REVISION` from `UNPINNED` to record the pinned CI oracle (`sqlite-3.54.1` + SHA-256) and local checkout reference.
  - Added `differential-and-fault` job to `.github/workflows/ci.yml` running `fault_exhaustive` (`7/7`), `20,000` differential + `--swarm` + `--doublecheck` + `--check-properties` steps (`DELETE` & `WAL`), and CLI `--fault-sweep --fault-sweep-io --differential --shrink` (`DELETE` & `WAL`) on every push/PR against pinned `3.54.1`.
  - Added `.github/workflows/full-differential.yml` (`workflow_dispatch` + weekly Sunday 04:00 UTC schedule) for the full `150,000`-step differential sweep + 4-profile CLI fault sweep.
  - Hardened `sqltest_runner` to fail on missing/empty `tests/sqltest`, missing oracle, or any `oracle-version-skip` when `CI=true` or `SQLITE_RS_REQUIRE_ORACLE=1`.
  - Hardened `sqlite-sim` CLI to reject `--seeds 0` with a clear non-zero exit error (outside `--replay`).
- **`PRAGMA synchronous = OFF | NORMAL | FULL | EXTRA` Enforcement (Phase 1.3):**
  - Added `WalSyncMode::Extra` (`3`) and helper methods (`sync_files`, `sync_dir_on_create`, `sync_dir_after_journal_delete`).
  - Updated `PRAGMA synchronous` to accept `0 | 1 | 2 | 3` and case-insensitive `OFF | NORMAL | FULL | EXTRA` and round-trip the exact numeric level (`0`–`3`).
  - Enforced all four modes consistently across `DELETE` (`commit.rs`, dirty-page spill in `write.rs`, `vacuum.rs`, `mode_switch.rs`, `flush.rs`) and `WAL` (`wal_commit.rs`, `checkpoint.rs`, `vacuum.rs`, `mode_switch.rs`): `OFF` skips file/dir syncs; `NORMAL` skips parent-dir `fsync` in `DELETE` and per-commit WAL syncs in `WAL` (still syncing on checkpoints); `FULL` adds creation dir syncs and per-commit WAL syncs; `EXTRA` adds post-unlink parent-dir `fsync` in `DELETE` (non-fatal after the commit point, marking cache unvalidated on error) and matches `FULL` in `WAL`.
  - Added `synchronous_modes.rs` (sync/dir-sync count matrix, strict ordering, dirty-page spill, and post-unlink fault test) and `synchronous_modes.sqltest`.
- **Parent-Directory `fsync` on Creation Boundaries (Phase 1.1):**
  - Added pure-safe `sqlite_storage::sync_parent_dir(path)` (`File::open(dir)?.sync_all()?` on Unix, mapping `None`/`""` parent to `.`; intentional no-op on non-Unix/Windows matching SQLite's Windows VFS).
  - Wired parent-directory syncs on disk-backed databases (skipped for `:memory:`) at creation boundaries only: brand-new `.db` creation (`DatabaseFile::create`), new `-journal` creation (after initial file sync and strictly before any `.db` page writes, including dirty-page spill, `VACUUM`, and mode switch), and brand-new `-wal` creation (once per new `-wal` before commit frames, skipped under `synchronous = OFF`).
  - Added `WritablePageStore::sync_parent_dir`, `JournalStore::sync_dir`, `WalStore::{needs_dir_sync, sync_dir}`, `TransactionIoStats::dir_syncs`, `WalCommitOutcome::synced_dir`, and `FaultOp::{StoreDirSync, JournalDirSync, WalDirSync}` invocation/ordering hooks.
  - Under `DELETE` + `FULL`, post-unlink directory sync after removing `-journal` is intentionally skipped (reserved for `PRAGMA synchronous = EXTRA`).

### Fixed
- **SQLite `3.54.1` Float-to-Text (`%!.17g` / `%!.15g`) Parity & Phase 1.2 Follow-Ups (Phase 1.4):**
  - Added canonical pure-safe `sqlite_types::format_sqlite_real` / `format_sqlite_real_generic` (ported from `upstream/sqlite/src/util.c` and `printf.c`, matching SQLite `3.54.1`'s default `db->nFpDigit = 17` `%!.17g` output digit-for-digit, including `1.0/3.0`, `0.1+0.2`, `1e15`/`1e16`/`1e17`/`1e20`, `1e-4`/`1e-5`, `-0.0 -> 0.0`, `5e-324`, `Inf`/`-Inf`). Re-exported `sqlite_core::format_sqlite_real` and unified `CAST(x AS TEXT)`, `||`, scalar string functions, `GROUP_CONCAT`, `TEXT` column affinity (`table.rs` & `expression.rs`), `printf('%s' / '%!g')`, `sqlite-cli`, and `sqltest_runner`.
  - Fixed `NaN` results from floating-point arithmetic (`1e999 - 1e999`) to return `NULL` matching SQLite.
  - Fixed `rowid` / `_rowid_` / `oid` resolution across `SELECT`, `WHERE`, `ORDER BY`, `GROUP BY`, `HAVING`, `JOIN ON`, `UPDATE`, and `DELETE` on non-`WITHOUT ROWID` tables (rewriting to `is_rowid_alias` column names in `planner/plan.rs` and supporting pseudo-rowid in `fast_paths_agg::eval_streaming_sort`).
  - Fixed `PRAGMA index_xinfo` and `PRAGMA index_info` on `WITHOUT ROWID` synthetic PK autoindexes (`sqlite_autoindex_<tbl>_<n>`) in `pragma.rs` to report PK columns (`key = 1`, `desc`, `coll`) followed by non-PK stored columns (`key = 0`, skipping `VIRTUAL` generated columns).
- **Column-Level `INTEGER PRIMARY KEY DESC` Semantics (Phase 1.2):**
  - Matched upstream SQLite `build.c`/`parse.y`: column-level `INTEGER PRIMARY KEY DESC` is no longer a rowid alias (stores `id` in the table record with `INTEGER` affinity, creates descending `sqlite_autoindex_*`, allows `NULL`s/non-integer text on non-`STRICT`, enforces implicit `NOT NULL` on `STRICT`, rejects `AUTOINCREMENT`), while table-level `PRIMARY KEY(id DESC)` remains a rowid alias.
  - Guarded `Catalog::load_from_cells` to reject legacy `sqlite-rs <= 0.8.0` databases missing the backing descending autoindex with an actionable error instead of silently returning `NULL` IDs (regression fixture `legacy_v080_pk_desc.db`).
  - Deduplicated autoindexes ignoring sort direction (`PRIMARY KEY DESC UNIQUE`, `UNIQUE(id ASC/DESC)`) to match SQLite `3.54.1`.
- **Post-Commit Non-Fatal Bookkeeping Rule:**
  - Once the commit point has been crossed (`-journal` unlinked or WAL commit frame durably synced), post-commit snapshot/cache refresh failures in `commit_inner`, `commit_vacuum_copy_back`, `commit_vacuum_wal`, and `switch_to_wal_mode` (including `DELETE` + `EXTRA` post-unlink `sync_dir`) now invalidate the cache instead of returning `Err` to the caller.
- **Durability Docs Accuracy:**
  - Corrected earlier `README.md` and `CHANGELOG.md` notes that overstated directory-sync durability in `v0.8.0`.

## [0.8.0] - 2026-12-18

### Added
- **SQL Completeness, Date/Time & `.sqltest` Differential Runner (`N8.0`):**
  - Added a declarative `.sqltest` differential test runner (`sqltest_runner`) verifying byte-for-byte parity against SQLite `3.54.1` (`8/8` suites, `0` skips).
  - Added `||` string concatenation, full row-value comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`, `IS`, `IS NOT`, `BETWEEN`, `IN`, multi-column scalar/IN subqueries), built-in SQLite date/time functions (`date`, `time`, `datetime`, `julianday`, `unixepoch`, `strftime`, `timediff`, `CURRENT_DATE`, `CURRENT_TIME`, `CURRENT_TIMESTAMP`), and core scalar functions (`printf`/`format`, `unicode`, `char`, `hex`, `unhex`, `iif`, `sign`, `concat`, `concat_ws`, `octet_length`).
  - Added `ALTER TABLE ... DROP [COLUMN]`, `WITH` / `WITH RECURSIVE` CTEs on `INSERT` and `DELETE`, and `INSTEAD OF` triggers on `VIEW`s.
- **External Execution Spill (`N8.1`):**
  - Added external temp-file execution spill (`Sort`, Grace `HashJoin`, `GROUP BY`, `DISTINCT`, `Window`) under `OpenOptions::max_operator_memory` and `PRAGMA temp_store = DEFAULT | FILE | MEMORY`.
- **Unbounded Dirty-Page Spill & Persistent B-Tree Write Cursors (`N8.2`):**
  - Added dirty-page transaction spill beyond cache capacity across `DELETE` rollback journals, `WAL`, and `SubjournalSpill`, plus `PRAGMA cache_size` and persistent `TableWriteCursor` / `IndexWriteCursor`.
- **`WITHOUT ROWID` & `PRAGMA auto_vacuum` (`N8.3`):**
  - Added `WITHOUT ROWID` clustered primary-key tables (including `STRICT, WITHOUT ROWID`, secondary-index PK suffixes, and bidirectional SQLite Format 3 interop).
  - Added `PRAGMA auto_vacuum = NONE | FULL | INCREMENTAL` and `PRAGMA incremental_vacuum[(N)]` with Format 3 pointer-map pages and crash-recovery parity.
- **Planner Optimizations, Swarm Fuzzing & TPC-H (`N8.4`):**
  - Added `sqlite-sim` `--swarm` randomized configuration/weight exploration, `--doublecheck` determinism verification, embedded spill/optimizer equivalence properties, and pure-`std` `tpch_bench` (`SF=0.01`, RAM + `64 KiB` spill).
  - Added common-conjunct `OR` factoring (`(A AND B1) OR (A AND B2)` → `A AND (B1 OR B2)`, unlocking `HashJoin` on TPC-H Q19) and outer-column `IndexRangeScan`/`RowidScan` bound pushdown (bringing correlated `EXISTS` on TPC-H Q4 to `0.92x` vs. SQLite C).

### Fixed
- **N8.4 Differential & Fault-Injection Hardening:**
  - Fixed `auto_vacuum` pointer-map `modified_pages` tracking on newly allocated split/overflow pages in `UndoState` (`allocated_mut` / `try_mutate_leaf_in_place`), pre-image snapshotting on non-WAL `auto_vacuum` page truncation, `DeferredSession` premature WAL write-lock escalation on non-`VALUES` statements, `WITHOUT ROWID` `last_insert_rowid()` preservation, multi-row `UPDATE` row-by-row `UNIQUE` checks, `STRICT` + `GENERATED` `i64` overflow under `INSERT OR IGNORE`, `BEFORE` trigger firing inside explicit `BEGIN`, `ALTER TABLE` trigger `NEW.*`/`OLD.*` and view revalidation, and `SUM`/`TOTAL`/`AVG` numeric-prefix `TEXT`/`BLOB` coercion.
  - **Post-N8.4 Correctness & Parity Hardening:** Added `DELETE`-mode sidecar locking, strict UTF-8-only header validation (`PRAGMA encoding`), `VACUUM` `:memory:` exit-0 parity, `AUTOINCREMENT`/`sqlite_sequence` persistence, `rowid`/`_rowid_`/`oid` alias parity, `REINDEX`, `CREATE TABLE/INDEX IF NOT EXISTS`, `PRAGMA query_only` and `PRAGMA database_list`, explicit `BEGIN` transaction semantics, and honest `Drop`-rollback handling. *(Note: parent-directory `fsync` on creation boundaries landed after `v0.8.0`; see `[Unreleased]`.)*
  - Certified with `150,000 / 150,000` differential steps (`600/600` seeds, `0` failures vs. SQLite `3.54.1`), `4,648` CLI `--fault-sweep --fault-sweep-io` cases, `sim_ci` (`19/19`), `fault_exhaustive` (`7/7`, `live_unusable = 0`), and archived [`benchmarks/baseline-v0.8.0.md`](benchmarks/baseline-v0.8.0.md).

## [0.7.0] - 2026-12-14

### Added
- **Analytical SQL, `UPDATE ... FROM`, `FILTER`, & `NULLS` Ordering (`N7.0`):**
  - Added `ORDER BY ... NULLS FIRST | NULLS LAST` with contextual parsing and index-order alignment guards so index scans are skipped when requested null ordering conflicts with the index direction.
  - Added aggregate `FILTER (WHERE <expr>)` across `COUNT`, `SUM`, `TOTAL`, `AVG`, `MIN`, `MAX`, and `GROUP_CONCAT`, including `GROUP BY`, `HAVING`, `DISTINCT`, nested-aggregate rejection, and covering-index column tracking.
  - Added `UPDATE ... FROM` with joins, target aliases, self-joins, CTEs, views, `OR IGNORE`/`OR REPLACE`, `FOREIGN KEY` actions, partial indexes, and `RETURNING` (Halloween-safe materialization, deterministic at-most-once target row updates).
  - Added full SQL Window Functions (`OVER (...)`, named `WINDOW` clauses with chaining, `ROWS` / `RANGE` / `GROUPS` frames, all 4 `EXCLUDE` modes, `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`, `PERCENT_RANK`, `CUME_DIST`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, and aggregate window functions with `FILTER`), tracked against `OpenOptions::max_operator_memory`.
- **`STRICT` Tables, `GENERATED` Columns & Expression Indexes (`N7.1`):**
  - Added `CREATE TABLE ... STRICT` enforcing SQLite's 6 strict types (`INT`, `INTEGER`, `REAL`, `TEXT`, `BLOB`, `ANY`), `ConstraintKind::Datatype` (not suppressed by `OR IGNORE`/`OR REPLACE`, matching SQLite `3.54.1`), and `ALTER TABLE ADD COLUMN` validation.
  - Added `GENERATED ALWAYS AS (<expr>) [VIRTUAL | STORED]` (and shorthand `AS (...)`), DAG topological evaluation, Format 3 on-disk omission of `VIRTUAL` columns (`PRAGMA table_info` + new `PRAGMA table_xinfo`), and bidirectional `sqlite3` interop.
  - Added expression indexes (`CREATE [UNIQUE] INDEX ... ON t(<expr>) [WHERE ...]`), `PRAGMA index_info`/`index_xinfo` (`cid = -2`), structural planner matching for `WHERE` and `ORDER BY`, and `VACUUM`/`REINDEX`/`PRAGMA integrity_check` maintenance.
- **Triggers (`N7.2`):**
  - Added `CREATE TRIGGER` / `DROP TRIGGER` (`BEFORE`/`AFTER`, `INSERT`, `DELETE`, `UPDATE [OF ...]`, `WHEN`, `OLD.*`/`NEW.*` including `rowid` and generated columns, LIFO firing order), `RAISE(IGNORE | ABORT | FAIL | ROLLBACK, ...)`, and `PRAGMA recursive_triggers` (default `OFF`, recursion depth guard `64`).
  - Persisted triggers in Format 3 `sqlite_schema` with `DROP TABLE` auto-drop, `VACUUM` preservation, `ALTER TABLE RENAME` rewriting, `changes()`/`last_insert_rowid()` isolation, and `sqlite-cli` `.schema` output.

### Fixed
- **`sqlite-cli` Polish & Validation Hardening (`N7.3`):**
  - Fixed standalone `SAVEPOINT` REPL/piped handling, added views to `.tables`/`.schema`, and displayed partial-index `WHERE` predicates in `.indexes`.
  - Fixed `INTEGER PRIMARY KEY AUTOINCREMENT` orphan `sqlite_autoindex_*`, Format 3 multi-way B-tree leaf splits (`split_leaf_multiway`) for large overflow-head cells, `ROLLBACK TO SAVEPOINT` `catalog_generation` ABA prepared-statement invalidation, `VIRTUAL` generated column materialization in `UPSERT DO UPDATE`/`OR REPLACE` and `LIMIT` fast paths, `ALTER TABLE RENAME COLUMN` across generated columns/expression indexes/triggers, window `ORDER BY` ordinals, and lazy trigger column validation matching SQLite `3.54.1`.
  - Passed `120,000`-step dual-mode differential campaign (`12/12` runs, `480/480` seeds, `0` failures vs. SQLite `3.54.1`), `3,204` CLI `--fault-sweep --fault-sweep-io` boundary cases (`external_sqlite = true`), `sim_ci` (`16/16`), `fault_exhaustive` (`6/6`, `live_unusable = 0`), and archived [`benchmarks/baseline-v0.7.0.md`](benchmarks/baseline-v0.7.0.md).

## [0.6.0] - 2026-12-12

### Added
- **OLTP SQL Completeness (`N6.2`):**
  - Added nested `SAVEPOINT` / `RELEASE [SAVEPOINT]` / `ROLLBACK TO [SAVEPOINT]` and RAII `TransactionSession::savepoint()` (`Savepoint` guard with automatic rollback on `Drop`).
  - Added `INSERT` / `UPDATE` conflict resolution clauses (`OR IGNORE`, `OR REPLACE`, `OR ABORT`, `OR FAIL`, `OR ROLLBACK`), `REPLACE INTO`, `DEFAULT VALUES`, and DML `RETURNING` on `INSERT`, `UPDATE`, and `DELETE`.
  - Added `CREATE VIEW [IF NOT EXISTS]` and `DROP VIEW [IF EXISTS]` with Format 3 `sqlite_schema` persistence, `PRAGMA table_info(<view>)`, `VACUUM` preservation, and `ALTER TABLE` rewrites.
  - Added full `FOREIGN KEY` enforcement (`PRAGMA foreign_keys`, `foreign_key_list`, `foreign_key_check`, `MATCH SIMPLE`, `NO ACTION`, `RESTRICT`, `CASCADE`, `SET NULL`, `SET DEFAULT`, `DROP TABLE` parent protection, and atomic cascade rollback).
- **Partial Indexes, Cost-Based Optimizer & Operator Memory Budgets (`N6.3`):**
  - Added `CREATE [UNIQUE] INDEX ... WHERE ...`, partial `ON CONFLICT (...) WHERE ...` targets, and implication-based partial-index planning.
  - Added cost-based `IndexNestedLoopJoin` vs. `HashJoin` selection, `RowidScan` without `ORDER BY`, `ANALYZE`/`sqlite_stat1` selectivity, and bounded subset-DP join ordering (`n <= 8` with `LEFT JOIN` barriers, cutting `6a_left_join_indexed_2000` `2.82x`).
  - Added configurable `OpenOptions::max_operator_memory` and `PRAGMA max_operator_memory` (`EngineError::MemoryLimitExceeded`).
- **Release Validation (`N6.4`):**
  - Verified `120,000` dual-mode differential steps (`12/12` runs, `0` failures), `3,772` CLI `--fault-sweep --fault-sweep-io` boundary cases (`external_sqlite = true`), `sim_ci` (`16/16`), `fault_exhaustive` (`6/6`, `live_unusable = 0`), and archived [`benchmarks/baseline-v0.6.0.md`](benchmarks/baseline-v0.6.0.md) vs. SQLite `3.54.1` C.

### Changed
- **Architecture & Modularization (`N6.0`):**
  - Split `executor.rs` (`8,336` lines), `pager.rs` (`4,650` lines), and `transaction.rs` (`3,630` lines) into focused submodules, and unified exhaustive `Expr` traversal (`try_visit_expr` / `visit_expr`) and shared `LIMIT`/`OFFSET` clamping.
- **Write-Path CPU & `PageCache` Scaling (`N6.1`):**
  - Added cached `CacheFrame` freeblock validation (`parse_with_usable_trusted`), zero-alloc `encode_record_refs_into` / `encode_index_cell_refs_with_overflow_into`, `WriteTransaction::max_rowids` cache hits, zero-clone single-row `VALUES`, and Halloween-safe streaming `INSERT INTO ... SELECT`.
  - Added `PatchRanges` clean-page promotion and unequal-length in-place `replace_in_staged` (`UndoCopy` `14 -> 6` / `1,023` `PatchOp`s on `prepared_update_500_indexed`), reusable `PagerBatchWorkspace` scratch buffers, `O(1)` slot-indexed `CleanLru`, `max_dirty_pages` (`4,096`) lifting the 64-page transaction ceiling, `FileWalStore` cached length, `O(delta_frames)` `WalIndex`, and streaming `recover_hot_journal`.
- **API Encapsulation & `crates.io` Readiness (`N6.3`):**
  - Reduced the `sqlite-core` root public API (`pub(crate)` internals, `#[non_exhaustive]` enums, MSRV `1.89`, `cargo package --list` ready) and expanded `sqlite-sim` differential fuzzing across `v0.6.0` SQL features.

### Fixed
- **Validation & Hardening (`N6.4`):**
  - Fixed WAL `PRAGMA wal_checkpoint(RESTART)` + `VACUUM` frame-wrap guard, `TransactionSession` `ROLLBACK` schema-cookie invalidation, live-handle WAL `VACUUM` I/O-fault atomicity, and Format 3 `gap <= 3` freeblock coalescing.

## [0.5.1] - 2026-12-08

### Fixed
- **Storage, WAL, Locking & Pager (`v0.5.1-A`):**
  - Released L1 (`<db>-wal-lck`) on `DELETE -> WAL` `upgrade_to_write()` `BusySnapshot` errors, and acquired/released L1 in strict `L1 -> L2` order during WAL `VACUUM`.
  - Unified Unix `(dev, ino)` revalidation across all `FileWalStore` operations, and mapped Windows delete-pending `PermissionDenied` cleanly to `Busy`.
  - Fixed `lock.rs` `Exclusive -> Shared` downgrade failure and checkpoint-suspension escalation desyncs, cleared L1 owner on unlock error, capped `retry_on_busy` sleep, and propagated `acquire_lock` `refresh_header` (tolerating transient `<db>-journal`/`<db>-wal` pre-recovery states).
  - Fixed `rollback_statement_undo` re-inserting newly allocated pages into `PageCache::dirty`, guarded nested `begin_statement_undo`, restored hint/change-counter state, and fixed `recover_hot_journal` truncation when `record_count == 0`.
  - Guarded `IndexSeekComparator::classify_base_range` bounds, `assemble_overflow_tail` final pointer `== 0`, overflow page `< 2` / length checks, `usable_size` in `read_table_leaf_page`/`visit_index_page`, and serial-type 7 `NaN -> NULL` normalization.
  - Rolled back unclosed `BEGIN` transactions on EOF in `sqlite-cli`.
- **SQL, Planner, Executor, API & Fuzzing (`v0.5.1-B`):**
  - Wired `SESSION_COUNTERS` into streaming `Rows`/`MappedRows` so `last_insert_rowid()`/`changes()` work in `query_row`/`query_rows` (and reset `changes()` on failed DML).
  - Propagated correlated `OuterFrame` through `HashJoinStream` and `IndexNestedLoopJoinStream`.
  - Included `GROUP BY`, `HAVING`, and correlated subquery columns in covering-index detection, and propagated multi-level `is_correlated` upward across nested subqueries.
  - Allowed `excluded.*` inside scalar functions/expressions in `UPSERT DO UPDATE`, and rejected duplicate `ON CONFLICT` target columns and duplicate `PRIMARY KEY` table constraints.
  - Validated `CHECK` on `ALTER TABLE ADD COLUMN` (including existing rows) and rewrote table-qualified `CHECK` on `ALTER TABLE RENAME`.
  - Matched SQLite `3.55.0` on `ORDER BY`/`HAVING` ambiguity, `WITH RECURSIVE` > 2 `UNION ALL` arms, and contextual keywords.
  - Rejected finite `f64 -> f32` overflow in `FromSql` and added `u64`/`usize` `FromSql` implementations.
  - Replaced `O(N^2)` `DISTINCT` scan with `O(1)` amortized `DistinctSet` + compensated float summation (`i128` + Neumaier error tracking).
  - Expanded `sqlite-sim` differential fuzzing across `v0.5.0` SQL features (`50,000` dual-mode steps passing with `0` failures).

## [0.5.0] - 2026-12-08

### Added
- **WAL Concurrency & Multi-Process Coordination (`crates/sqlite-storage`, `crates/sqlite-core`, Milestone N5.2)**:
  - Implemented deadlock-free 3-tier `L1 (<db>-wal-lck) -> L2 (<db>) -> L3` locking, Unix `(dev, ino)` unlink-race checks, `PRAGMA busy_timeout`, RAII `WalCheckpointLockGuard`, same-tick checkpoint epoch detection, and multi-process + `Child::kill()` recovery tests.
  - Documented the explicit `#![forbid(unsafe_code)]` concurrency boundary: `sqlite-rs <-> sqlite-rs` live multi-process concurrency in both `DELETE` and `WAL` modes vs. quiescent/serialized `sqlite-rs <-> sqlite3` Format 3 `.db` + `-wal` interoperability (no `unsafe` `-shm` mmap or POSIX `fcntl` claim).
- **SQL Compatibility Expansion (Milestones N5.4 + N5.4-H)**:
  - Added `CREATE TABLE` `UNIQUE` and composite `PRIMARY KEY` `sqlite_autoindex_*` enforcement, `CHECK` constraints, statement-atomic `UPSERT` (`ON CONFLICT ... DO NOTHING | DO UPDATE` via `BatchUndoOp`), Halloween-safe `INSERT ... SELECT`, `CASE`/`CAST`/linear `LIKE`/`GLOB`, Tier-1 scalar functions, `TOTAL`/`GROUP_CONCAT`/`FILTER`, compound `SELECT` (`UNION`/`UNION ALL`/`INTERSECT`/`EXCEPT`), subqueries (`FROM`, 3-valued `IN`/`NOT IN`, `EXISTS`, scalar, correlated), and `WITH` / `WITH RECURSIVE` CTEs.
- **Ergonomic & Safe Rust API (`crates/sqlite-core`, Milestone N5.5-B)**:
  - Added `OpenOptions`, `Database::open_in_memory`, `Params` / `params![]`, strict `FromSql` (`try_from` bounds checks rejecting integer truncation), `Row`, lending `Rows<'tx, S, J>` + `MappedRows` iterators with `Drop`-safe lock/snapshot release, `ReadSession`, closure `transaction()` / `read_transaction()` with drop-based cleanup on unwind, structured `EngineError` / `ConstraintKind` / `ErrorCode` with `Error::source()`, and [`examples/api_quickstart.rs`](crates/sqlite-core/examples/api_quickstart.rs).
- **Release Validation & Benchmark Baseline (`benchmarks/baseline-v0.5.0.md`, Milestone N5.6)**:
  - Verified `120,000` dual-mode differential steps (`50,000` `DELETE` disk + `50,000` `WAL` disk + `20,000` `DELETE` memory), `5,172` CLI `--fault-sweep` boundary cases (`DELETE` + `WAL`), `15/15` `sim_ci` tests, `6/6` exhaustive fault-sweep tests (`live_unusable = 0`), and full `v0.5.0` scorecard vs. SQLite `3.55.0`.

### Changed
- **WAL Performance Optimization (`crates/sqlite-journal`, `crates/sqlite-core`, Milestone N5.1)**:
  - Added persistent `FileWalStore` handle reuse (`WOpen = 0`), unified `inspect_header`, base-header consolidation, zero-copy WAL snapshot validation, and backfill buffer reuse (`WAL + NORMAL` `prepared_insert_2000_0idx` improved `3.25x` from `6.081` to `1.871 ms`, `wal_checkpoint_truncate` improved `4.95x` from `8.338` to `1.685 ms` in `WAL + NORMAL` and `8.23x` from `8.440` to `1.026 ms` in `WAL + FULL`).
- **Query Engine & Pull-Based Streaming Execution (Milestones N5.3 + N5.5-A)**:
  - Added streaming covering-index & rowid scans, `IS NULL` / `IN (...)` index seeks, collation-aware sorting, bounded Top-N `LIMIT`, streaming `HashJoin` (SQLite affinity, `< 2^63` float canonicalization, collation hashing, `LEFT JOIN` residual `ON`), streaming join aggregates, single-column borrowed `table_scan_count`, expanded `EXPLAIN QUERY PLAN`, pull-based `RowStream` with `LIMIT`/`EXISTS`/scalar early stop, and resumable chunked leaf scans (`IndexSeekComparator::with_resume_after`).
  - Improved `table_scan_count` (`0.254 -> 0.086 ms`, `1.15x` vs. C), `indexed_range_between` (`0.157 -> 0.091 ms`, `1.30x` vs. C), `inner_join_indexed` (`0.048 -> 0.023 ms`, `0.66x` of C), `aggregate_group_by` (`0.60x` of C in `DELETE`, `0.82x` in `WAL + NORMAL`, `0.95x` in `WAL + FULL`), and `prepared_indexed_point_x200` (`0.59x` of C in `DELETE`).

### Fixed
- **Static-Audit & Differential Hardening (Milestones N5.4-H + N5.6)**:
  - Enforced `usable_size` across all `validate_freeblocks` boundary checks, added 3-state `QualifierRefs` to prevent predicate pushdown from hiding ambiguous unqualified columns, added `CommitPhase::Committed` so post-commit snapshot bookkeeping failures never roll back a durable commit, and added explicit `WalDiskState` classification matching `wal.c:1422–1652` with 8-scenario `recover_wal` vs. `recover_wal_incremental` equivalence.
  - Released `<db>-wal-lck` (L1) on no-op WAL commits (`dirty.is_empty() && !grew`) so peer handles can immediately write and `PRAGMA wal_checkpoint(TRUNCATE)` (`seed=0x25`), and gated `NULL`-rowid fallback generation after `i64::MAX - 1024` in `sqlite-sim` (`seed=0x22`).

## [0.4.0] - 2026-12-03

### Added
- **SQLite Format 3 WAL File Format & Recovery (`crates/sqlite-journal`, Milestone N4.2)**:
  - Implemented byte-compatible 32-byte `-wal` header, 24-byte frame header, both LE (`0x377F_0682`) and BE (`0x377F_0683`) cumulative checksums, `WalStore` (`FileWalStore` / `MemoryWalStore`), safe in-process snapshot `WalIndex`, and streaming `recover_wal` matching upstream `wal.c` (`PRAGMA integrity_check == "ok"` in bidirectional SQLite `3.55.0` interop).
- **WAL Pager, MVCC Snapshots & `PRAGMA journal_mode = WAL` (Milestone N4.3)**:
  - Implemented Page 1 format bytes `[18, 19]` validation (`(1, 1)` / `(2, 2)` / read-only `> 2`), snapshot-keyed `PageCache` (`(PageId, wal_frame, generation)` with isolated uncommitted dirty buffers), pinned `ReadTransaction` / `BusySnapshot` upgrade detection, `PRAGMA journal_mode = WAL | DELETE`, `PRAGMA synchronous = OFF | NORMAL | FULL`, shrink-safe `WAL -> DELETE` backfill, and WAL-mode `VACUUM`.
- **WAL Checkpointing & Dual-Mode Fault Simulation (Milestone N4.4)**:
  - Added `PRAGMA wal_checkpoint(PASSIVE | FULL | RESTART | TRUNCATE)`, `PRAGMA wal_autocheckpoint` (default `1000`), reader-pinned partial backfill, `RESTART` frame-1 salt rotation without truncation, `FaultInjectingWal<W>` with 4-outcome partial-write modeling, and dual-mode `--journal-mode delete|wal` differential & crash sweeps (`120,000` differential steps, `6,808` CLI fault-sweep boundary cases, `15` `sim_ci` tests, and `6` exhaustive fault-sweep tests with `0` failures).
- **Dual-Mode C-API Scorecard (`benchmarks/baseline-v0.4.0.md`, Milestone N4.5)**:
  - Extended [`sqlite_c_bench.c`](benchmarks/sqlite_c_bench.c) and added [`scorecard_v040.rs`](crates/sqlite-core/examples/scorecard_v040.rs) to measure Suite A (`DELETE + FULL`, 15 workloads), Suite B (`WAL + NORMAL`, 16 workloads), and Suite C (`WAL + FULL`, 16 workloads) on `4096`-byte pages (`warmup = 3`, `measured = 11`).

### Changed
- **In-Place Borrowed Binary-Search Index Cursor (`crates/sqlite-types`, Milestone N4.1)**:
  - Replaced eager per-page payload copying and `Vec<Vec<Value>>` decoding in [`cursor.rs`](crates/sqlite-types/src/btree/cursor.rs) with `BtreePageView` binary search and a shared `IndexSeekComparator` over `BorrowedRecord` / `RecordScratch` (`256,434 -> 0` non-matching decodes, `258,434 -> 0` payload heap allocations per `1,000` lookups; `prepared_point_x1000_in_tx` dropped `21.0x` from `35.387 ms / 86.52x` in `v0.3.0` to `1.684 ms / 5.00x` in `DELETE + FULL`).
- **Verified `v0.4.0` Scorecard & Known Limitations (Milestone N4.5)**:
  - **Suite A (`DELETE + FULL`, [`benchmarks/baseline-v0.4.0.md`](benchmarks/baseline-v0.4.0.md)):** `prepared_insert_2000_0idx` `2.108 ms` (`1.30x` vs. C), `prepared_insert_2000_2idx` `8.170 ms` (`2.76x`), `prepared_indexed_point_x200` `5.029 ms` (`0.83x`), `prepared_point_x1000_in_tx` `1.684 ms` (`5.00x`), `aggregate_group_by` `0.216 ms` (`0.67x`).
  - **Suites B & C (`WAL + NORMAL` / `WAL + FULL`):** In-tx point lookups (`1.856 ms / 6.01x` NORMAL, `1.630 ms / 5.29x` FULL) and `aggregate_group_by` (`0.99x` NORMAL, `0.98x` FULL) perform cleanly.
  - **Known WAL v1 boundary & latency:** `v0.4.0`'s initial `#![forbid(unsafe_code)]` WAL implementation prioritizes Format 3 byte-compatibility, in-process MVCC snapshot isolation (`WalIndex` without `unsafe` `mmap`-backed `-shm`), and crash safety over peak WAL latency. Without `mmap` `-shm` or persistent `-wal` handle reuse, WAL autocommit reads (`prepared_indexed_point_x200`: `18.239 ms` vs. C `0.360 ms`) and WAL writes/checkpoints (`wal_checkpoint_truncate`: `8.338 ms` vs. C `0.740 ms`) carry higher per-transaction file validation/handle overhead than `DELETE` mode and are targeted for `v0.5.0` optimization.

### Fixed
- **Schema Collation Inheritance & `Expr::Collate` Parity (Milestone N4.5)**:
  - Preserved table column `COLLATE` clauses (`BINARY`, `NOCASE`, `RTRIM`) in `ColumnDef` / `ColumnSchema`, updated `IndexSchema::from_create_index` in [`table.rs`](crates/sqlite-core/src/schema/table.rs) to inherit the underlying column's collation when unannotated while honoring explicit `COLLATE` overrides, and added `Expr::Collate` + planner `col_is_index_compatible` parity verified bidirectionally with SQLite `3.55.0` in both `DELETE` and `WAL` modes.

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
