# Benchmarks

Reproducible performance suite comparing `sqlite-rs` against the SQLite 3.55.0 reference engine across writes, sequential scans, indexed lookups, joins, and aggregations under equivalent `DELETE` journal + `synchronous = FULL` durability semantics.

## Running the suite

Ensure a `sqlite3` reference binary is available (`upstream/sqlite-build/sqlite3.exe` on Windows, `SQLITE3_BIN`, or `sqlite3` on `PATH`), then run:

```sh
cargo run --locked --release -p sqlite-core --example bench_suite
```

The harness executes warmup iterations, measures repeated trials to compute **median** and **p95** latency, **throughput (ops/sec)**, page/cache counters (`ExecutionStats`), cumulative journal writes/syncs and DB page flushes (`TransactionIoStats`), and deltas against stored `v0.1.0` baselines.

## Methodology & caveats

- **`sqlite-rs` timing**: Measured around in-process `Database::execute` and `Database::query_with_stats` calls on a 4096-byte-page disk database (`25` category rows, `2000` indexed item rows, `ANALYZE` statistics populated).
- **SQLite 3.55.0 timing**: Measured via `.timer on` (`Run Time: real ...`) under explicit `PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL;` on the same schema, dataset, and queries. For result-returning queries, `.timer on` includes SQLite shell row formatting to piped stdout, whereas `sqlite-rs` measures `QueryResult` construction in memory.
- **Baselines**:
  - [v0.1.0 Milestone K baseline](baseline-v0.1.0.md)
  - [Milestone L optimization baseline](baseline-milestone-l.md)
  - [Milestone M release baseline](baseline-milestone-m.md)
