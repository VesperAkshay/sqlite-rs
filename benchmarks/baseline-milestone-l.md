# Milestone L Performance Baseline

Recorded with:

```sh
cargo run --locked --offline --release -p sqlite-core --example bench_suite
```

Reference engine: SQLite 3.55.0 (`upstream/sqlite-build/sqlite3.exe`), Windows host, 4096-byte page size, `ANALYZE` enabled, `PRAGMA journal_mode = DELETE`, `PRAGMA synchronous = FULL`.

| Workload | Median (ms) | P95 (ms) | Throughput (ops/s) | SQLite 3.55.0 (ms) | Delta vs v0.1.0 | Pages (Tbl/Idx) | Rows Examined | Cache Hit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 32.428 | 32.428 | 61674.5 | 1.461 | **18.75x faster** | 0/0 | 0 | 0.0% |
| `table_scan_count` | 0.759 | 0.961 | 1317.5 | 0.174 | **1.24x faster** | 30/0 | 2000 | 0.0% |
| `indexed_point_x200` | 19.473 | 20.323 | 10270.6 | 22.531 | 0.92x | 0/2 | 237 | 0.0% |
| `indexed_range_between` | 0.254 | 0.305 | 3933.9 | 0.438 | 0.84x | 0/4 | 627 | 0.0% |
| `inner_join_indexed` | 0.157 | 0.210 | 6369.4 | 0.215 | 0.96x | 1/3 | 165 | 0.0% |
| `aggregate_group_by` | 0.765 | 1.052 | 1306.7 | 0.425 | **1.21x faster** | 30/0 | 2000 | 0.0% |

Batch write I/O telemetry (`batch_insert_2000`):
- `commits`: `1`
- `journal_writes`: `6` (`17,440` bytes)
- `journal_syncs`: `2`
- `db_pages_written`: `49`
- `db_syncs`: `1`

## Implemented Optimizations & Attribution

1. **Eliminated `O(N²)` full-table scan per `INSERT` (`608.1 ms -> 214.7 ms`, 2.83×)**: Added `O(height)` rightmost-branch `max_table_rowid` (`sqlite-types` / `sqlite-pager` / `sqlite-core`) and switched `execute_insert` to skip table existence probes when `rowid > max_rowid` (and use `O(log N)` `lookup_table_row` otherwise).
2. **In-place leaf page insertion & binary-search B-tree descent (`214.7 ms -> 32.4 ms`, additional 6.6×; 18.75× cumulative)**: Added `try_insert_leaf_cell_in_place` + `O(log K)` binary-search cell positioning on contiguous free space in `mutate.rs` and `index_mutate.rs`, and binary-search descent on `InteriorIndex` pages, eliminating per-statement `extract_*_cells` heap `Vec` allocations and full-page repacks outside splits/defragmentation.
3. **Owned row materialization, in-place `Filter`, & `GROUP BY` tuning (`0.94 ms -> 0.76 ms` scan, `0.93 ms -> 0.77 ms` aggregate)**: Added `materialize_row_owned` moving `TableLeafCell.values` instead of cloning, in-place compaction in `Filter`, single-column `GroupKey::Single(Value)` without `Vec` allocation, and pre-resolved `BoundColumn` indices in `eval_aggregate`.
