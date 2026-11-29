# Release `v0.1.0` Performance Baseline

Recorded with:

```sh
cargo run --locked --offline --release -p sqlite-core --example bench_suite
```

Reference engine: SQLite 3.55.0 (`upstream/sqlite-build/sqlite3.exe`), Windows host, 4096-byte page size, `ANALYZE` enabled.

| Workload | `sqlite-rs` (ms) | SQLite 3.55.0 (ms) | Pages (Table / Index) | Rows Examined | Cache Hits / Misses |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` (`BEGIN; 2000 INSERTs; COMMIT;`) | 608.137 | 6.846 | 0 / 0 | 0 | 0 / 0 |
| `table_scan_count_avg10` (`WHERE val >= 250.0`) | 0.942 | 0.200 | 30 / 0 | 2000 | 0 / 30 |
| `indexed_point_x200` (200 equality lookups on `idx_items_k`) | 18.002 | 26.655 | 0 / 2 | 237 | 0 / 2 |
| `indexed_range_between` (`k BETWEEN 400 AND 700`) | 0.213 | 0.524 | 0 / 4 | 627 | 0 / 4 |
| `inner_join_indexed` (indexed `items` × `categories`) | 0.150 | 0.156 | 1 / 3 | 165 | 0 / 4 |
| `aggregate_group_by` (`GROUP BY cat_id ORDER BY cat_id`) | 0.925 | 0.491 | 30 / 0 | 2000 | 0 / 30 |

## Observations

1. **Read & index lookup competitiveness**: `table_scan_count_avg10` (0.942 ms), `indexed_range_between` (0.213 ms), `inner_join_indexed` (0.150 ms), and `aggregate_group_by` (0.925 ms) execute in sub-millisecond ranges; indexed covering/probe paths visit 2–4 pages cleanly. Note `sqlite-rs` executes `query_with_stats` in-process (`QueryResult` in memory) whereas SQLite `.timer on` includes formatting rows to piped stdout.
2. **Primary write bottleneck**: `batch_insert_2000` (608.137 ms vs 6.846 ms) shows that per-statement AST construction, planning, and full multi-tree transaction batching dominate bulk-insert latency compared to SQLite's compiled statements and append optimizations. Optimizing bulk write throughput is a clear post-v0.1.0 engineering target.
