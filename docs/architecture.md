# Architecture Overview

`sqlite-rs` is organized as a six-crate layered workspace where each layer enforces `#![forbid(unsafe_code)]` and exposes explicit invariants upward.

## Layered crate stack

```text
+-------------------------------------------------------------------+
|                     sqlite-cli (`sqlite-rs`)                      |
|  CLI flags, REPL loop, dot commands, table/csv/json/list output   |
+---------------------------------+---------------------------------+
                                  | public Database / TransactionSession
+---------------------------------v---------------------------------+
|                            sqlite-core                            |
|  sql (lexer, AST, parser) -> schema (Catalog, sqlite_stat1)       |
|  -> planner (logical, cost model, physical) -> execution          |
|  -> transaction (TransactionManager, WriteTransaction)            |
+----------------+----------------------------------+---------------+
                 |                                  |
     +-----------v------------+          +----------v-----------+
     |      sqlite-pager      |          |    sqlite-journal    |
     |  LRU cache, RAII pins, |          | Rollback journal     |
     |  atomic multi-tree     |          | headers, records,    |
     |  execute_mutations     |          | hot-journal recovery |
     +-----------+------------+          +----------+-----------+
                 |                                  |
                 +----------------+-----------------+
                                  |
                 +----------------v-----------------+
                 |          sqlite-storage          |
                 |  DatabaseFile, MemoryPageStore,  |
                 |  5-state locks & OS byte locks   |
                 +----------------+-----------------+
                                  |
                 +----------------v-----------------+
                 |           sqlite-types           |
                 |  DB header, B-tree pages/cells,  |
                 |  records, varints, collations,   |
                 |  table & index B-tree mutators   |
                 +----------------------------------+
```

## Query execution pipeline (`sqlite-core`)

1. **Lexer & recursive-descent parser** (`sqlite_core::sql`): Tokenizes SQL text, tracks byte offsets (`SqlError { position, message }`), and builds typed `Statement` ASTs.
2. **Schema catalog & statistics** (`sqlite_core::schema`): Decodes `sqlite_schema` (page 1) and loads `sqlite_stat1` table/index distributions on open and after `ANALYZE`.
3. **Logical planner** (`PlanBuilder`): Validates tables, columns, aliases, joins (`INNER`, `LEFT`), `GROUP BY` / `HAVING`, aggregates, `ORDER BY`, `LIMIT` / `OFFSET`, and `UPDATE` / `DELETE` targets.
4. **Cost-based physical planner** (`PhysicalPlanner`):
   - Evaluates access paths using `CostModel` and loaded `DatabaseStats`: full `TableScan` vs `IndexRangeScan` (equality prefix, range bounds, reverse direction, `COVERING INDEX` elimination, sort elimination).
   - Orders joins by estimated cost and selects indexed nested-loop probes when beneficial.
   - Emits `EXPLAIN QUERY PLAN` descriptions directly from physical operators.
5. **Executor** (`Database` / `TransactionSession`):
   - Runs reads under shared-locked validation (`with_shared_read_validated`), checking Page 1 offsets `[24..44)` (`db_file_vers` + separate `schema_cookie`) and physical length to keep clean cache frames warm across transactions while automatically invalidating/reloading `Catalog` and `DatabaseStats` after external writes or DDL.
   - Uses zero-copy `RecordScratch` / `BorrowedRecord` views and `StreamingAggregator` for lazy column projection, filtered `COUNT(*)`, and borrowed `GROUP BY` probing, and collects `ExecutionStats` (`table_pages_visited`, `index_pages_visited`, `overflow_pages_read`, `rows_examined`, `rows_returned`, `sort_comparisons`, `cache_hits`, `cache_misses`, `values_decoded`, `owned_values_allocated`, `rows_materialized`).
   - Executes table + secondary index mutations atomically in a single `Pager::execute_mutations` batch inside an active `WriteTransaction` (incrementing Page 1 `[24..28)`/`[92..96)` on every non-empty commit and `[40..44)` on DDL).

## Transaction & crash-recovery lifecycle

- Every write transaction acquires `Unlocked -> Shared -> Reserved`.
- Dirty pages stay isolated in the pager cache and original pre-image pages are journaled and synced (`sync`) before mutating database pages (`Pending -> Exclusive`).
- `ROLLBACK` or dropping an uncommitted write transaction restores original pages and deletes the journal.
- Opening a database with a leftover hot journal replays the journaled pre-images back onto the database file under an `Exclusive` lock (while `open_read_only` refuses hot-journal mutation with `StorageError::ReadOnly`).
