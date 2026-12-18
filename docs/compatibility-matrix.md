# SQLite Compatibility Matrix

This matrix reflects capabilities verified in `sqlite-rs` `v0.8.0`. `sqlite-rs` is a Rust-native, SQLite-compatible embedded relational database engine—compatible with SQLite Format 3 files, `DELETE` rollback journals, and `WAL` mode—not a drop-in replacement for upstream `libsqlite3`'s complete SQL dialect or C API. Items below are categorized strictly by what is implemented and tested today against SQLite `3.54.1`.

## SQL, DDL & Maintenance

| Feature | Status | Notes & Test Coverage |
|---|---|---|
| `CREATE TABLE [IF NOT EXISTS]` (`INTEGER PRIMARY KEY [AUTOINCREMENT]`, `STRICT`, `WITHOUT ROWID`, `GENERATED ALWAYS AS` `VIRTUAL`/`STORED`, `CHECK`, `FOREIGN KEY`, `DEFAULT`, `PRIMARY KEY` / `UNIQUE`) | Implemented | Supports `sqlite_sequence` persistence, `rowid`/`_rowid_`/`oid` aliases, numeric/string/`NULL`/`X'...'` `DEFAULT`s, `STRICT` 6-type enforcement, DAG generated columns, clustered `WITHOUT ROWID` B-trees, and `sqlite_autoindex_*` constraints (`n71_*`, `n83_*`, `sqltest_runner`). |
| `CREATE [UNIQUE] INDEX [IF NOT EXISTS]` (composite, partial `WHERE`, expression indexes, `ASC`/`DESC`, `BINARY`/`NOCASE`/`RTRIM`) & `REINDEX` | Implemented | Populates existing rows atomically; supports structural expression-index and partial-index planner matching, and `REINDEX` rebuilds (`n63a_*`, `n71_*`). |
| `DROP TABLE [IF EXISTS]`, `DROP INDEX [IF EXISTS]`, `DROP VIEW [IF EXISTS]`, `DROP TRIGGER [IF EXISTS]` | Implemented | Removes schema/stats entries cleanly, cascades view/table triggers, and reclaims table, index, and overflow pages into Format 3 multi-trunk freelist chains (`drop_and_freelist`, `n72_triggers`, `sqltest_runner`). |
| `ALTER TABLE` (`RENAME TO`, `RENAME COLUMN`, `ADD COLUMN ... DEFAULT ...`, `DROP [COLUMN]`) | Implemented | Rewrites schema DDL, explicit/expression/partial indexes, table-level `PK`/`UNIQUE` clauses, views, triggers, `WITHOUT ROWID` records, and `sqlite_stat1` (`alter_table`, `alter_drop_column.sqltest`). |
| `INSERT` (`VALUES`, `SELECT`, `DEFAULT VALUES`, `OR ...`, `REPLACE`, `ON CONFLICT`, `RETURNING`, `WITH`) | Implemented | Statement-level atomicity, persistent `TableWriteCursor`/`IndexWriteCursor`, and `WITH` CTE support (`n62_*`, `dml_ctes.sqltest`). |
| `UPDATE ... SET ... [FROM ...] [WHERE ...] [RETURNING ...]` | Implemented | Atomic table + secondary/expression index updates, `UPDATE ... FROM` joins/CTEs/aliases, row-by-row `UNIQUE` enforcement (`n70a_*`, `n84_fuzz_fixes`). |
| `DELETE FROM ... [WHERE ...] [RETURNING ...]` (with `WITH` / `WITH RECURSIVE`) | Implemented | Reclaims overflow pages onto freelist, shrinks empty trees, and supports `WITH` CTEs (`differential_sql`, `dml_ctes.sqltest`). |
| Views (`CREATE VIEW`), Triggers (`BEFORE`/`AFTER` on tables, `INSTEAD OF` on views, `RAISE(...)`), `FOREIGN KEY`s, `SAVEPOINT` | Implemented | Format 3 `sqlite_schema` persistence, `PRAGMA recursive_triggers`, `PRAGMA foreign_keys`, nested `SAVEPOINT` / `ROLLBACK TO` (`n62_*`, `n72_triggers`, `instead_of_triggers.sqltest`). |
| `ANALYZE [table]` & `EXPLAIN QUERY PLAN` | Implemented | Computes/persists `sqlite_stat1` and emits `SCAN`, `SEARCH ... USING [COVERING] INDEX`, `HASH JOIN`, and `SORT` plans. |
| `PRAGMA` diagnostics & configuration (`table_info`, `table_xinfo`, `index_list`, `index_info`, `index_xinfo`, `database_list`, `encoding`, `query_only`, `auto_vacuum`, `incremental_vacuum`, `temp_store`, `cache_size`, `journal_mode`, `wal_checkpoint`, `synchronous`, `foreign_keys`, `recursive_triggers`, `integrity_check`, `quick_check`) | Implemented | Full Format 3 header/ptrmap/B-tree/unique-index verification, UTF-8-only `encoding` check, and `query_only` write-guard (`pragma`, `n71_*`, `n81_*`, `n82_*`, `n83_*`). |
| `VACUUM [schema]` | Implemented | Lock-first validation, compacted rebuild preserving rowids/overflow/defaults/`sqlite_stat1`/`sqlite_sequence`/views/triggers/`WITHOUT ROWID`/`auto_vacuum`, and file truncation (`vacuum`). `:memory:` is a no-op (exit-0 parity); rejects `--readonly`, open transactions, and `VACUUM INTO`. |
| `JSON1`, `ATTACH DATABASE` / `TEMP`, `VACUUM INTO`, Rust UDFs/collations, `RIGHT`/`FULL OUTER JOIN` | Not yet implemented | Rejected cleanly by SQL parser/planner (targeted for `v0.9.0`). |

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
| Window functions (`OVER`, `WINDOW`, `ROWS`/`RANGE`/`GROUPS`, `EXCLUDE`), CTEs (`WITH` / `WITH RECURSIVE`), subqueries (`EXISTS`, `IN`, scalar, row-value), compound queries (`UNION`/`INTERSECT`/`EXCEPT`) | Implemented | Full SQLite `3.54.1` parity, outer-bound index seeks, and external spill (`n70b_*`, `sqltest_runner`, `tpch_bench`). |
| `||` concat, row values, date/time (`date`, `time`, `datetime`, `julianday`, `unixepoch`, `strftime`, `timediff`, `CURRENT_*`), core scalars (`printf`/`format`, `unicode`, `char`, `hex`, `unhex`, `iif`, `sign`, `concat`, `concat_ws`, `octet_length`) | Implemented | Byte-for-byte parity verified against SQLite `3.54.1` (`sqltest_runner`). |
| External operator spill (`Sort`, Grace `HashJoin`, `GROUP BY`, `DISTINCT`, `Window`) & `max_operator_memory` | Implemented | Bounded-memory temp-file spill controlled via `OpenOptions::max_operator_memory` and `PRAGMA temp_store` (`n81_external_spill`, `tpch_bench`). |

## Storage, Transactions & CLI

| Feature | Status | Notes & Test Coverage |
|---|---|---|
| SQLite Format 3 B-trees (interior & leaf table/index pages, overflow chains, multi-trunk freelist & page reuse) | Implemented | Cross-checked by `sqlite3` `PRAGMA integrity_check` (`sqlite_interop`, `index_reader`, `drop_and_freelist`, `vacuum`). |
| Rollback journal (`DELETE`), Format 3 `WAL` mode (`-wal`), unbounded dirty-page spill, & crash recovery | Implemented | Multi-stage fault injection, hot-journal & WAL interop, `SubjournalSpill`, randomized truncation, and crash-boundary sweeps (`fault_exhaustive`, `n82_spill_and_cursors`, `wal_concurrency`). |
| 5-state file locking (`Unlocked` → `Exclusive`), sidecar locks & `busy_timeout` | Implemented | Multi-thread & cross-process `sqlite-rs` OS locks via `std::fs::File` (`LockFileEx` on Windows, `flock` on Unix) + `<db>-lck`/`<db>-wal-lck` sidecars and Unix directory `fsync` durability; `sqlite-rs <-> sqlite3` interop is quiescent/serialized (`locking_and_recovery`, `release_correctness`). |
| `:memory:` databases, UTF-8 encoding, & read-only disk mode | Implemented | Byte-preservation verified under `--readonly`; strictly validates UTF-8 (`PRAGMA encoding`), rejecting UTF-16 files without modification; `PRAGMA journal_mode` reports `"delete"` on disk and `"memory"` for `:memory:` (`cli_integration`, `pragma`, `pass1_regressions`). |
| `sqlite-rs` CLI shell (`sqlite-cli` crate: REPL, batch `-f`, piped stdin, 5 output modes, dot commands, diagnostics) | Implemented | Cross-line `BEGIN`..`COMMIT`/`ROLLBACK`, `PRAGMA`/`VACUUM`, and line/col caret errors (`cli_integration`). |
| Cross-handle / external-SQLite cache validation (`[24..44)` change counter & `schema_cookie`) | Implemented | Warm clean-cache retention on read-only paths with immediate invalidation/catalog reload on external DML, DDL, `PRAGMA`, or `VACUUM` (`cache_coherence`, `pragma`, `vacuum`). |
| Upstream C ABI (`libsqlite3`) & `JSON1`/`ATTACH` | Not yet implemented | Pure-Rust safe API (`OpenOptions`, `PreparedStatement`, `Savepoint`); C ABI is out of scope, `JSON1`/`ATTACH` targeted for `v0.9.0`. |
