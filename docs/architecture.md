# Architecture Overview

`sqlite-rs` is organized as a seven-crate layered workspace (`sqlite-rs-cli`, `sqlite-rs-core`, `sqlite-rs-pager`, `sqlite-rs-journal`, `sqlite-rs-storage`, `sqlite-rs-types`, plus the `sqlite-sim` simulation/differential oracle crate) where each layer enforces `#![forbid(unsafe_code)]` and exposes explicit invariants upward.

## Layered crate stack

```text
+-------------------------------------------------------------------+
|                  sqlite-rs-cli (`sqlite-rs`)                      |
|  CLI flags, REPL loop, dot commands, table/csv/json/list output   |
+---------------------------------+---------------------------------+
                                  | public Database / TransactionSession / PreparedStatement
+---------------------------------v---------------------------------+
|                         sqlite-rs-core                            |
|  sql (lexer, AST, parser) -> schema (Catalog, sqlite_stat1)       |
|  -> planner (logical, cost model, physical)                       |
|  -> execution (PreparedStatement, PRAGMA, VACUUM, streaming)      |
|  -> transaction (TransactionManager, WriteTransaction)            |
+----------------+----------------------------------+---------------+
                 |                                  |
     +-----------v------------+          +----------v-----------+
     |   sqlite-rs-pager      |          | sqlite-rs-journal    |
     |  O(1) LRU, WAL MVCC,   |          | Rollback journal,    |
     |  dirty-page spill,     |          | Format 3 -wal,       |
     |  execute_mutations     |          | subjournal & recov.  |
     +-----------+------------+          +----------+-----------+
                 |                                  |
                 +----------------+-----------------+
                                  |
                 +----------------v-----------------+
                 |       sqlite-rs-storage          |
                 |  DatabaseFile, MemoryPageStore,  |
                 |  dir-fsync, 5-state & sidecar    |
                 +----------------+-----------------+
                                  |
                 +----------------v-----------------+
                 |        sqlite-rs-types           |
                 |  DB header, B-tree pages/cells,  |
                 |  records, varints, collations,   |
                 |  mutators & Format 3 freelist    |
                 +----------------------------------+
```

## Query & statement pipeline (`sqlite-rs-core`)

1. **Lexer & recursive-descent parser** (`sqlite_core::sql`): Tokenizes SQL text (including `DROP`, `ALTER`, `PRAGMA`, `VACUUM`, `[NOT] IN`, and `?`/`?NNN`/`:name`/`@name`/`$name` parameter slots), tracks byte offsets (`SqlError { position, message }`), and builds typed `Statement` ASTs.
2. **Schema catalog & statistics** (`sqlite_core::schema`): Decodes `sqlite_schema` (page 1) and loads `sqlite_stat1` distributions on open, after `ANALYZE`, and across DDL (`CREATE`/`DROP`/`ALTER`). Tracks local `Catalog` version and generation numbers for invalidation.
3. **Logical & cost-based physical planner** (`PlanBuilder`, `PhysicalPlanner`): Validates tables, columns, aliases, joins (`INNER`, `LEFT`), `[NOT] IN`, `GROUP BY` / `HAVING`, aggregates, `ORDER BY`, `LIMIT` / `OFFSET`, and DML/DDL targets; evaluates `TableScan` vs `IndexRangeScan` (`COVERING INDEX` & sort elimination) using `CostModel` and `DatabaseStats`; and emits `EXPLAIN QUERY PLAN` output directly from physical operators.
4. **Prepared statements & plan invalidation** (`PreparedStatement`, `ToSql`):
   - `Database::prepare` and `TransactionSession::prepare` parse once into an owned `PreparedStatement` with no borrow of `Database` or `TransactionSession`, so callers can hold and interleave multiple prepared statements across transactions and DDL boundaries.
   - `CompiledPreparedPlan` caches the compiled `PhysicalPlan` stamped with `(schema_cookie, catalog_version, catalog_generation)`. Before executing via `execute_prepared`, `query_prepared`, or `query_prepared_with_stats`, if either Page 1 `schema_cookie` changed externally or local DDL bumped `Catalog` version/generation, the statement transparently re-plans against the fresh schema while preserving bound `ToSql` parameters.
5. **Executor (`Database` / `TransactionSession`), `PRAGMA`, & `VACUUM`**:
   - **Reads & shared-read PRAGMAs** run under `with_shared_read_validated`, validating Page 1 `[24..44)` (`change_counter` + `schema_cookie`) and physical length to keep clean cache frames warm while reloading `Catalog` and `DatabaseStats` when external writers commit.
   - **Mutating `PRAGMA`s** (`user_version = N`, `application_id = N`) route through `WriteTransaction` so changes participate in rollback journals, `BEGIN`/`COMMIT`/`ROLLBACK`, `--readonly` checks, and `[24..28)`/`[92..96)` `change_counter` bumps for peer cache coherence.
   - **Structural `PRAGMA integrity_check` / `quick_check`** walk `sqlite_schema`, B-tree page invariants, interior key bounds, rowid sorting, record payloads, and (for full `integrity_check`) secondary & `sqlite_autoindex_*` index-to-table cross-consistency.
   - **Streaming execution**: Uses zero-copy `RecordScratch` / `BorrowedRecord` views (supporting short-record constant `DEFAULT` materialization from `ColumnSchema`), `StreamingAggregator`, and collects `ExecutionStats` (`table_pages_visited`, `index_pages_visited`, `overflow_pages_read`, `rows_examined`, `rows_returned`, `sort_comparisons`, `cache_hits`, `cache_misses`, `values_decoded`, `owned_values_allocated`, `rows_materialized`).
   - **Atomic multi-tree mutations & freelist reuse**: Table + secondary index writes and `DROP`/`ALTER` page reclamations commit in `Pager::execute_mutations`, returning freed pages to SQLite Format 3 freelist trunk/leaf chains for priority reuse before extending the file.

## Transaction, `VACUUM`, & crash-recovery lifecycle

- **Normal writes**: Acquires `Unlocked -> Shared -> Reserved`, captures original pre-image pages into `<db>-journal` (or appends frames to `<db>-wal` in `WAL` mode), syncs with directory `fsync` durability on creation/deletion, acquires `Pending -> Exclusive`, writes & syncs dirty DB pages, deletes the journal, updates the warm cache snapshot, and releases locks. `ROLLBACK` or dropping an uncommitted write transaction/session (`Drop`) restores original pages and deletes the journal (errors during `Drop` are absorbed after best-effort cleanup).
- **`VACUUM` compaction**: Acquires exclusive write access after lock-first validation (`recover_hot_journal`, `validate_cache`, `Catalog` reload), treats `:memory:` as a no-op (exit-0 parity), rejects `--readonly` and open transactions (`BEGIN` / `TransactionSession`), rebuilds a compacted in-memory shadow database (preserving rowids, overflow payloads, short-record `DEFAULT`s, `sqlite_stat1`, `sqlite_sequence`, views, triggers, `WITHOUT ROWID`, explicit indexes, and derived `sqlite_autoindex_*` constraints), patches Page 1 metadata (`change_counter`, `schema_cookie`, `version_valid_for`, freelist and `auto_vacuum` fields), journals pre-images of modified/truncated pages, copies compacted pages back, and truncates trailing pages cleanly via `truncate_pages`.
- **Hot-journal recovery**: On open (for read-write handles), leftover hot journals are validated and replayed under an `Exclusive` lock (`open_read_only` rejects hot-journal mutation with `StorageError::ReadOnly`). If a crash interrupted a shrinking `VACUUM` after `truncate_pages`, `recover_hot_journal` grows the store back to `initial_db_pages` from the journal header before replaying pre-images and restores Page 1 last.
