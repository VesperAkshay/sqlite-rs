# Milestone M Release Performance Baseline (`v0.1.0-rc`)

Recorded with:

```sh
cargo run --locked --offline --release -p sqlite-core --example bench_suite
cargo run --locked --offline --release -p sqlite-core --example profile_insert
```

Host: `windows`, `x86_64`, `10` CPUs (`Intel64 Family 6 Model 191 Stepping 2, GenuineIntel`), `4096`-byte page size, `ANALYZE` enabled, `PRAGMA journal_mode = DELETE`, `PRAGMA synchronous = FULL`, reference engine SQLite `3.55.0` (`upstream/sqlite-build/sqlite3.exe`).

## End-to-End Suite (`bench_suite`)

| Workload | n | Median (ms) | P95 (ms) | Throughput (ops/s) | SQLite 3.55.0 Med / P95 (ms) | Ratio (rs/SQLite) | Delta vs v0.1.0 | Pages (Tbl/Idx) | Rows Examined | Cache Hit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 10 | 16.914 | 23.980 | 118243.1 | 1.703 / 2.011 | 9.93x | **35.95x faster** | 0/0 | 0 | 0.0% |
| `table_scan_count` | 20 | 0.425 | 0.700 | 2354.0 | 0.249 / 0.276 | 1.71x | **2.22x faster** | 30/0 | 2000 | 100.0% |
| `indexed_point_x200` | 10 | 31.824 | 51.257 | 6284.5 | 30.153 / 31.675 | 1.06x | 0.57x | 0/2 | 237 | 100.0% |
| `indexed_range_between` | 20 | 0.408 | 0.433 | 2450.4 | 0.396 / 0.425 | 1.03x | 0.52x | 0/4 | 627 | 100.0% |
| `inner_join_indexed` | 20 | 0.227 | 0.237 | 4399.5 | 0.157 / 0.199 | 1.45x | 0.66x | 1/3 | 165 | 100.0% |
| `aggregate_group_by` | 20 | 0.372 | 0.399 | 2688.2 | 0.574 / 0.618 | **0.65x** | **2.49x faster** | 30/0 | 2000 | 100.0% |

## I/O & Streaming Telemetry

- **Batch write I/O (`batch_insert_2000`)**: `commits=1`, `journal_writes=6`, `journal_bytes=17440`, `journal_syncs=2`, `db_pages_written=49`, `db_syncs=1`
- **Decode & allocation telemetry**:
  - `table_scan_count`: `decoded=3332`, `owned_allocs=0`, `rows_materialized=0`
  - `aggregate_group_by`: `decoded=6025`, `owned_allocs=0`, `rows_materialized=0`
  - `indexed_point_x200`: `—`
  - `indexed_range_between`: `—`
  - `inner_join_indexed`: `—`

## Write Stage Breakdown (`profile_insert`, `n=7`, `warmup=2`, fresh DB per sample)

| Stage | Median (ms) | P95 (ms) |
|---|---:|---:|
| `batch_insert_2000` end-to-end | 18.287 | 22.791 |
| 1. SQL parse (`2002` statements) | 4.355 | 4.571 |
| 2. Logical + physical plan | 0.562 | 0.664 |
| 3. `max_table_rowid` (`x2000`) | 0.089 | 0.093 |
| 4. `tx.execute_mutations(tbl+2idx)` (`x2000`) | 8.540 | 8.926 |
| &nbsp;&nbsp;&nbsp;&nbsp;_(table-only `x2000` baseline)_ | _2.048_ | _2.091_ |
| 5. `tx.commit` (`journal+sync+db`) | 3.088 | 3.143 |

## Milestone M Summary

1. **M2.1–M2.3 (Write Path & Planning)**: Pooled mutable B-tree workspaces, `ValueRef` / binary-search index probing, reused scratch encoders, `InsertPlanCache`, and tx-local `max_rowid` tracking lifted batch insert throughput to `118.2K rows/sec` (`35.95×` faster than `v0.1.0` Milestone K).
2. **M2.4 (Read-Cache Validation)**: SQLite-compatible Page 1 `[24..44)` + file-length validation raised warm-cache hit rates from `0.0%` to `100.0%` across all read workloads with immediate invalidation and catalog reload on cross-handle/external writes and DDL.
3. **M2.5 (Streaming & Lazy Projection)**: Borrowed `RecordScratch` / `BorrowedRecord` evaluation and `StreamingAggregator` with borrowed `GROUP BY` probing eliminated full intermediate `Vec<Vec<Value>>` row materialization (`0`) and per-row heap `Value` allocations (`0`), bringing `aggregate_group_by` (`0.372 ms`) to `0.65×` vs SQLite `3.55.0`.
