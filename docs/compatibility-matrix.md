# SQLite Compatibility Matrix

This matrix reflects capabilities verified in `sqlite-rs` `v0.1.0` (`148` passing workspace tests). `sqlite-rs` is a Rust-native, SQLite-compatible embedded relational database engine—compatible with SQLite Format 3 files and `DELETE` rollback journals—not a drop-in replacement for upstream `libsqlite3`'s complete SQL dialect or C API. Items below are categorized strictly by what is implemented and tested today.

## SQL & DDL / DML

| Feature | Status | Notes & Test Coverage |
|---|---|---|
| `CREATE TABLE` (`INTEGER PRIMARY KEY`, column types, `NOT NULL`, `DEFAULT`) | Implemented | Verified in `sql_vertical_slice`, `differential_sql`; inline column-level `UNIQUE` keyword is not parsed—use `CREATE UNIQUE INDEX`. |
| `CREATE INDEX` / `CREATE UNIQUE INDEX` (composite, `ASC`/`DESC`, `BINARY`/`NOCASE`/`RTRIM`) | Implemented | Populates existing rows atomically; multiple `NULL`s permitted in `UNIQUE` indexes (`differential_sql`, `index_reader`). |
| `INSERT` (`VALUES`, multi-row, column lists) | Implemented | Statement-level pre-validation for atomicity (`differential_sql`). |
| `UPDATE ... SET ... WHERE ...` | Implemented | Atomic table + secondary index updates (`differential_sql`, `release_correctness`). |
| `DELETE FROM ... WHERE ...` | Implemented | Reclaims overflow pages onto freelist and shrinks empty trees (`differential_sql`). |
| `ANALYZE [table]` | Implemented | Computes and persists `sqlite_stat1` across reopen (`stats_and_cost_audit`, `differential_sql`). |
| `EXPLAIN QUERY PLAN` | Implemented | Emits `SCAN TABLE`, `SEARCH TABLE ... USING [COVERING] INDEX`, joins, and sorts (`differential_sql`, `cli_integration`). |
| `ALTER TABLE`, `DROP TABLE`, `DROP INDEX`, `VACUUM`, `PRAGMA` | Not yet implemented | Rejected cleanly by SQL parser/planner. |
| Views, triggers, foreign keys, `CHECK` constraints, CTEs (`WITH`), subqueries, window functions | Not yet implemented | Planned post-v0.1.0 freeze. |

## Query Execution & Optimization

| Feature | Status | Notes & Test Coverage |
|---|---|---|
| Single-table `SELECT`, `WHERE`, `ORDER BY`, `LIMIT`, `OFFSET`, `DISTINCT` | Implemented | Affinity propagation and 3-valued NULL semantics verified against SQLite 3.55.0 (`differential_sql`). |
| Operators & predicates (`=`, `!=`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `NOT`, `IS NULL`, `IS NOT NULL`, `BETWEEN`, `NOT BETWEEN`) | Implemented | Index-accelerated equality/range bounds and `DESC`-aware ordering (`differential_sql`). |
| `INNER JOIN` & `LEFT JOIN` (including multiway joins) | Implemented | Cost-based reordering, indexed nested-loop probes, `ON` vs `WHERE` scoping (`compatibility_hardening`, `differential_sql`). |
| Aggregates (`COUNT(*)`, `COUNT(expr)`, `COUNT(DISTINCT expr)`, `SUM`, `AVG`, `MIN`, `MAX`) | Implemented | Overflow/text coercion parity with SQLite (`compatibility_hardening`, `differential_sql`). |
| `GROUP BY` & `HAVING` | Implemented | Alias precedence and non-grouped column validation (`compatibility_hardening`). |
| Covering index scans & sort elimination | Implemented | Includes multiway join column-liveness tracking (`compatibility_hardening`, `differential_sql`). |
| `RIGHT JOIN`, `FULL OUTER JOIN`, `UNION`/`INTERSECT`/`EXCEPT`, scalar functions (`COALESCE`, etc.) | Not yet implemented | Rejected cleanly by parser/planner. |

## Storage, Transactions & CLI

| Feature | Status | Notes & Test Coverage |
|---|---|---|
| SQLite Format 3 B-trees (interior & leaf table/index pages, overflow chains, freelist) | Implemented | Cross-checked by `sqlite3` `PRAGMA integrity_check` (`sqlite_interop`, `index_reader`). |
| Rollback journal (`DELETE` mode) & crash recovery | Implemented | Multi-stage fault injection, hot-journal interop, and randomized truncation (`crash_recovery`, `release_correctness`). |
| 5-state file locking (`Unlocked` → `Exclusive`) & `busy_timeout` | Implemented | Multi-thread & cross-process `sqlite-rs` OS locks via `std::fs::File` (`LockFileEx` on Windows, `flock` on Unix); Windows also interoperates with `sqlite3` (`locking_and_recovery`, `release_correctness`). |
| `:memory:` databases & read-only disk mode | Implemented | Byte-preservation verified under `--readonly` (`cli_integration`). |
| `sqlite-rs` CLI shell (`sqlite-cli` crate: REPL, batch `-f`, piped stdin, 5 output modes, dot commands, diagnostics) | Implemented | Cross-line `BEGIN`..`COMMIT`/`ROLLBACK` and line/col caret errors (`cli_integration`). |
| Cross-handle / external-SQLite cache validation (`[24..44)` change counter & `schema_cookie`) | Implemented | Warm clean-cache retention on read-only paths with immediate invalidation/catalog reload on external DML/DDL (`cache_coherence`). |
| WAL mode (`journal_mode=WAL`), prepared-statement C/public API (`Database::prepare`) | Not yet implemented | Rollback journal mode (`DELETE`) and SQL-script execution only in `v0.1.0`. |
