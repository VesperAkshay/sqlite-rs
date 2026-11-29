# SQLite Compatibility Matrix

This matrix reflects capabilities verified in `sqlite-rs` `v0.2.0` (`199` passing workspace tests). `sqlite-rs` is a Rust-native, SQLite-compatible embedded relational database engine—compatible with SQLite Format 3 files and `DELETE` rollback journals—not a drop-in replacement for upstream `libsqlite3`'s complete SQL dialect or C API. Items below are categorized strictly by what is implemented and tested today.

## SQL, DDL & Maintenance

| Feature | Status | Notes & Test Coverage |
|---|---|---|
| `CREATE TABLE` (`INTEGER PRIMARY KEY`, column types, `NOT NULL`, constant `DEFAULT`, `PRIMARY KEY` / `UNIQUE`) | Implemented | Supports numeric, signed numeric, string, `NULL`, and `X'...'` blob `DEFAULT`s, plus unique/composite PK `sqlite_autoindex_*` constraints (`sql_vertical_slice`, `differential_sql`, `vacuum`). |
| `CREATE INDEX` / `CREATE UNIQUE INDEX` (composite, `ASC`/`DESC`, `BINARY`/`NOCASE`/`RTRIM`) | Implemented | Populates existing rows atomically; multiple `NULL`s permitted in `UNIQUE` indexes (`differential_sql`, `index_reader`). |
| `DROP TABLE [IF EXISTS]` & `DROP INDEX [IF EXISTS]` | Implemented | Removes schema/stats entries cleanly and reclaims table, index, and overflow pages into Format 3 multi-trunk freelist chains (`drop_and_freelist`, `differential_sql`). |
| `ALTER TABLE` (`RENAME TO`, `RENAME COLUMN`, `ADD COLUMN ... DEFAULT ...`) | Implemented | Rewrites schema DDL, explicit indexes, table-level `PK`/`UNIQUE` clauses, `sqlite_autoindex_*`, and `sqlite_stat1`; preserves short-record `DEFAULT` materialization (`alter_table`). |
| `INSERT` (`VALUES`, multi-row, column lists) | Implemented | Statement-level pre-validation for atomicity (`differential_sql`). |
| `UPDATE ... SET ... WHERE ...` | Implemented | Atomic table + secondary index updates (`differential_sql`, `release_correctness`). |
| `DELETE FROM ... WHERE ...` | Implemented | Reclaims overflow pages onto freelist and shrinks empty trees (`differential_sql`). |
| `ANALYZE [table]` | Implemented | Computes and persists `sqlite_stat1` across reopen (`stats_and_cost_audit`, `differential_sql`). |
| `EXPLAIN QUERY PLAN` | Implemented | Emits `SCAN TABLE`, `SEARCH TABLE ... USING [COVERING] INDEX`, joins, and sorts (`differential_sql`, `cli_integration`). |
| `PRAGMA` diagnostics & metadata (`table_info`, `index_list`, `index_info`, `page_size`, `page_count`, `freelist_count`, `schema_version`, `user_version`, `application_id`, `journal_mode`, `synchronous`, `integrity_check`, `quick_check`) | Implemented | Includes 1-based composite PK ordinals, reverse-creation `index_list` order, `sql IS NULL` auto-indexes, mutable `i32` `user_version`/`application_id`, empty result on unknown PRAGMA names, and structural B-tree/record/unique-index checks (`pragma`, `cli_integration`). |
| `VACUUM [schema]` | Implemented | Lock-first validation, compacted in-memory shadow rebuild preserving rowids/overflow/defaults/`sqlite_stat1`/metadata/explicit & derived auto-indexes, zeroed freelist/auto-vacuum header fields, rollback-journal copy-back + file truncation (`vacuum`). Rejects `:memory:`, `--readonly`, open transactions, and `VACUUM INTO`. |
| Views, triggers, foreign keys, `CHECK` constraints, CTEs (`WITH`), subqueries, window functions, `VACUUM INTO` | Not yet implemented | Rejected cleanly by SQL parser/planner. |

## Query Execution, Prepared Statements & Optimization

| Feature | Status | Notes & Test Coverage |
|---|---|---|
| Prepared statements (`Database::prepare`, `TransactionSession::prepare`, `PreparedStatement`, `ToSql`) | Implemented | Supports `?`, `?NNN`, `:name`, `@name`, `$name` placeholders, plan reuse, and dual schema invalidation (`schema_cookie` + `Catalog` version/generation) across DDL and peer handles (`prepared_statements`, `alter_table`, `drop_and_freelist`, `vacuum`). |
| Single-table `SELECT`, `WHERE`, `ORDER BY`, `LIMIT`, `OFFSET`, `DISTINCT` | Implemented | Affinity propagation, zero-copy borrowed projection, and 3-valued NULL semantics verified against SQLite 3.55.0 (`differential_sql`, `streaming_projection`). |
| Operators & predicates (`=`, `!=`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `NOT`, `IS NULL`, `IS NOT NULL`, `BETWEEN`, `NOT BETWEEN`, `IN (...)`, `NOT IN (...)`) | Implemented | Index-accelerated equality/range bounds and `DESC`-aware ordering (`differential_sql`, `prepared_statements`). |
| `INNER JOIN` & `LEFT JOIN` (including multiway joins) | Implemented | Cost-based reordering, indexed nested-loop probes, `ON` vs `WHERE` scoping (`compatibility_hardening`, `differential_sql`). |
| Aggregates (`COUNT(*)`, `COUNT(expr)`, `COUNT(DISTINCT expr)`, `SUM`, `AVG`, `MIN`, `MAX`) | Implemented | Overflow/text coercion parity and borrowed streaming aggregation (`compatibility_hardening`, `differential_sql`, `streaming_projection`). |
| `GROUP BY` & `HAVING` | Implemented | Alias precedence, non-grouped column validation, and borrowed probing (`compatibility_hardening`, `streaming_projection`). |
| Covering index scans & sort elimination | Implemented | Includes multiway join column-liveness tracking (`compatibility_hardening`, `differential_sql`). |
| `RIGHT JOIN`, `FULL OUTER JOIN`, `UNION`/`INTERSECT`/`EXCEPT`, scalar functions (`COALESCE`, etc.) | Not yet implemented | Rejected cleanly by parser/planner. |

## Storage, Transactions & CLI

| Feature | Status | Notes & Test Coverage |
|---|---|---|
| SQLite Format 3 B-trees (interior & leaf table/index pages, overflow chains, multi-trunk freelist & page reuse) | Implemented | Cross-checked by `sqlite3` `PRAGMA integrity_check` (`sqlite_interop`, `index_reader`, `drop_and_freelist`, `vacuum`). |
| Rollback journal (`DELETE` mode) & crash recovery | Implemented | Multi-stage fault injection, hot-journal interop, randomized truncation, and post-truncation/post-growth mid-`VACUUM` recovery (`crash_recovery`, `release_correctness`, `vacuum`, `sqlite_journal`). |
| 5-state file locking (`Unlocked` → `Exclusive`) & `busy_timeout` | Implemented | Multi-thread & cross-process `sqlite-rs` OS locks via `std::fs::File` (`LockFileEx` on Windows, `flock` on Unix); Windows also interoperates with `sqlite3` (`locking_and_recovery`, `release_correctness`). |
| `:memory:` databases & read-only disk mode | Implemented | Byte-preservation verified under `--readonly`; `PRAGMA journal_mode` reports `"delete"` on disk and `"memory"` for `:memory:` (`cli_integration`, `pragma`). |
| `sqlite-rs` CLI shell (`sqlite-cli` crate: REPL, batch `-f`, piped stdin, 5 output modes, dot commands, diagnostics) | Implemented | Cross-line `BEGIN`..`COMMIT`/`ROLLBACK`, `PRAGMA`/`VACUUM`, and line/col caret errors (`cli_integration`). |
| Cross-handle / external-SQLite cache validation (`[24..44)` change counter & `schema_cookie`) | Implemented | Warm clean-cache retention on read-only paths with immediate invalidation/catalog reload on external DML, DDL, `PRAGMA`, or `VACUUM` (`cache_coherence`, `pragma`, `vacuum`). |
| WAL mode (`journal_mode=WAL`) & upstream C ABI (`libsqlite3`) | Not yet implemented | Uses standard rollback journal (`DELETE`) on disk and `:memory:` in memory; C ABI is out of scope for `v0.2.0`. |
