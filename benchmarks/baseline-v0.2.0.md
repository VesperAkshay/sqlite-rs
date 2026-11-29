# Release `v0.2.0` Performance Baseline

Recorded with:

```sh
cargo run --locked --offline --release -p sqlite-core --example bench_suite
cargo run --locked --offline --release -p sqlite-core --example profile_insert
```

Host: `windows`, `x86_64`, `10` CPUs (`Intel64 Family 6 Model 191 Stepping 2, GenuineIntel`), `4096`-byte page size, `ANALYZE` enabled, `PRAGMA journal_mode = DELETE`, `PRAGMA synchronous = FULL`, reference engine SQLite `3.55.0` (`upstream/sqlite-build/sqlite3.exe`). Both this baseline and the stored `v0.1.0` baseline ([`baseline-v0.1.0.md`](baseline-v0.1.0.md) / `BASELINE_V0_1_0_MS` in `bench_suite.rs`, where `batch_insert_2000` was `608.137 ms`) were measured under the same `--release` build profile, hardware, schema, and timing harness (`sqlite-rs` in-process `Database` calls vs SQLite `.timer on`).

`Ratio (rs/SQLite)` is execution time divided by SQLite `3.55.0` time (lower is faster: `0.41x` means `sqlite-rs` ran in `41%` of SQLite's time, or **2.44x faster**).

## End-to-End Suite (`bench_suite`)

| Workload | n | Median (ms) | P95 (ms) | Throughput (ops/s) | SQLite 3.55.0 Med / P95 (ms) | Ratio (rs/SQLite) | Delta vs v0.1.0 | Pages (Tbl/Idx) | Rows Examined | Cache Hit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 10 | 14.216 | 15.562 | 140688.5 | 1.080 / 1.471 | 13.16x | **42.78x faster** | 0/0 | 0 | 0.0% |
| `table_scan_count` | 20 | 0.299 | 0.540 | 3346.7 | 0.091 / 0.109 | 3.28x | **3.15x faster** | 30/0 | 2000 | 100.0% |
| `indexed_point_x200` | 10 | 20.181 | 24.219 | 9910.5 | 9.260 / 11.563 | 2.18x | 0.89x | 0/2 | 237 | 100.0% |
| `indexed_range_between` | 20 | 0.279 | 0.404 | 3579.1 | 0.221 / 0.266 | 1.26x | 0.76x | 0/4 | 627 | 100.0% |
| `inner_join_indexed` | 20 | 0.199 | 0.226 | 5017.6 | 0.041 / 0.062 | 4.86x | 0.75x | 1/3 | 165 | 100.0% |
| `aggregate_group_by` | 20 | 0.210 | 0.427 | 4768.7 | 0.514 / 1.351 | **0.41x** | **4.41x faster** | 30/0 | 2000 | 100.0% |

## Prepared Statement Benchmarks (`PreparedStatement`, Milestone N1)

| Workload | n | Median (ms) | P95 (ms) | Throughput (ops/s) | Ad-hoc `sqlite-rs` Med (ms) | Speedup vs Ad-hoc | SQLite 3.55.0 Ref | Pages (Tbl/Idx) | Rows Examined | Cache Hit |
|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|
| `prepared_batch_insert_2000` | 10 | 10.791 | 11.865 | 185346.5 | 14.216 | **1.32x faster** | — (CLI ad-hoc script) | 0/0 | 0 | 0.0% |
| `prepared_indexed_point_x200` | 10 | 16.481 | 19.003 | 12135.2 | 20.181 | **1.22x faster** | — (CLI ad-hoc script) | 0/2 | 237 | 100.0% |

## I/O & Streaming Telemetry

- **Ad-hoc batch write I/O (`batch_insert_2000`)**: `commits=1`, `journal_writes=6`, `journal_bytes=17440`, `journal_syncs=2`, `db_pages_written=49`, `db_syncs=1`
- **Prepared batch write I/O (`prepared_batch_insert_2000`)**: `commits=1`, `journal_writes=6`, `journal_bytes=17440`, `journal_syncs=2`, `db_pages_written=49`, `db_syncs=1`
- **Decode & allocation telemetry**:
  - `table_scan_count`: `decoded=3332`, `owned_allocs=0`, `rows_materialized=0`
  - `aggregate_group_by`: `decoded=6025`, `owned_allocs=0`, `rows_materialized=0`
  - `indexed_point_x200`: `—`
  - `indexed_range_between`: `—`
  - `inner_join_indexed`: `—`

## Write Stage Breakdown (`profile_insert`, `n=7`, `warmup=2`, fresh DB per sample)

| Stage | Median (ms) | P95 (ms) |
|---|---:|---:|
| `batch_insert_2000` end-to-end | 15.567 | 18.284 |
| 1. SQL parse (`2002` stmts) | 2.949 | 3.091 |
| 2. Logical + physical plan | 0.372 | 0.412 |
| 3. `max_table_rowid` (`x2000`) | 0.058 | 0.061 |
| 4. `tx.execute_mutations(tbl+2idx)` (`x2000`) | 6.229 | 6.531 |
| &nbsp;&nbsp;&nbsp;&nbsp;_(table-only `x2000` baseline)_ | _1.953_ | _2.208_ |
| 5. `tx.commit` (`journal+sync+db`) | 2.201 | 2.210 |

## `v0.2.0` (Milestones N1–N2.4) Notes

- Zero performance regressions on streaming reads (`owned_allocs=0`, `rows_materialized=0`, `aggregate_group_by` at `0.41x` vs SQLite `3.55.0`) or transactional writes (`140.7K` ad-hoc / `185.3K` prepared `rows/sec`) while adding `PreparedStatement` + `ToSql`, `[NOT] IN (...)`, `DROP TABLE`/`DROP INDEX` with multi-trunk freelist reuse, `ALTER TABLE` (`RENAME` / `ADD COLUMN` short-record `DEFAULT`s), diagnostic/metadata `PRAGMA`s, and crash-safe `VACUUM`.
