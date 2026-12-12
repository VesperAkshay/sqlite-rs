# Release Candidate `v0.6.0` (`0.6.0-dev` / N6.4) Dual-Mode Scorecard & Verification Baseline

Recorded for Milestone N6.4 release-validation across writes, reads, point lookups, joins, aggregations, `CREATE INDEX`, `VACUUM`, `PRAGMA wal_checkpoint(TRUNCATE)`, and N5.3–N6.3 query-engine workloads using identical SQL, schemas, transaction boundaries, prepared-statement reuse, and `4096`-byte pages across both `sqlite-rs` (uninstrumented `--release`) and SQLite `3.54.1` C API ([`sqlite_c_bench.c`](sqlite_c_bench.c)).

> **Status Note (N6.4 Release Gate):** Measured on `0.6.0-dev` after all N6.0–N6.3 changes (`v0.5.1` correctness fixes, N6.0 modularization, N6.1 write-path CPU & `PageCache` `O(1)` LRU optimizations, N6.2 `SAVEPOINT` / `OR IGNORE|REPLACE` / `RETURNING` / `VIEW` / `FOREIGN KEY`, and N6.3 partial indexes / DP join ordering / operator memory budgets / API encapsulation). Earlier archives ([`baseline-v0.1.0.md`](baseline-v0.1.0.md) through [`baseline-v0.5.0.md`](baseline-v0.5.0.md)) remain strictly unmodified byte-for-byte.

---

## 1. Environment & Build Configuration

- **OS:** Microsoft Windows NT (`x86_64`)
- **CPU:** `13th Gen Intel(R) Core(TM) i5-13500HX`
- **Rust build flags:** `--locked --offline --release` (`Cargo.toml`: `lto = "thin"`, `codegen-units = 1`, `panic = "abort"`)
- **C compiler & flags:** `gcc.exe` (MSYS2 UCRT64) with `-O2 -lsqlite3 -lm`
- **Reference C SQLite:** `3.54.1` (`3.54.1 2026-10-16 14:45:20 555e07ef33f69a0957d24d8e555b702464a131d6f1607f4c3c1e4551e8e6alt1`, installed via MSYS2 UCRT64 `C:\msys64\ucrt64\bin`).
- **Sampling protocol:** `warmup = 3`, `measured = 11` per workload. From the sorted `11`-sample array: `Min = s[0]`, `Q1 = s[2]`, `Median = s[5]`, `Q3 = s[8]`, `Max = s[10]`, `IQR = Q3 - Q1`.

---

## 2. Suite A — `DELETE` + `synchronous = FULL` (`warmup = 3`, `measured = 11`)

`Ratio` = `sqlite-rs Median / SQLite 3.54.1 C Median` (`< 1.00x` means `sqlite-rs` is faster). All timings in milliseconds (`ms`).

| Workload | `v0.5.0` Med | `v0.6.0` Med | `rs` Min / Max | `rs` IQR | SQLite 3.54.1 C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | 13.329 | **13.910** | 12.624 / 19.949 | 2.462 | 5.107 | 4.705 / 7.116 | 0.315 | **2.72x** |
| `prepared_batch_insert_2000` | 8.749 | **9.208** | 7.965 / 12.686 | 3.940 | 2.968 | 2.789 / 4.380 | 0.317 | **3.10x** |
| `prepared_insert_2000_0idx` | 2.575 | **2.625** | 2.104 / 3.494 | 1.045 | 1.559 | 1.486 / 1.902 | 0.151 | **1.68x** |
| `prepared_insert_2000_1idx` | 5.877 | **6.370** | 5.065 / 8.781 | 2.181 | 2.228 | 2.078 / 2.845 | 0.376 | **2.86x** |
| `prepared_insert_2000_2idx` | 9.130 | **8.848** | 7.713 / 13.399 | 1.305 | 2.827 | 2.697 / 3.121 | 0.274 | **3.13x** |
| `prepared_update_500_indexed` | 5.286 | **4.401** | 3.995 / 4.831 | 0.474 | 1.529 | 1.452 / 1.841 | 0.282 | **2.88x** |
| `prepared_delete_500_indexed` | 4.046 | **4.064** | 3.599 / 5.180 | 0.842 | 1.734 | 1.505 / 2.264 | 0.247 | **2.34x** |
| `prepared_indexed_point_x200` | 4.104 | **4.079** | 3.950 / 5.862 | 0.981 | 6.864 | 6.013 / 13.700 | 2.801 | **`0.59x`** |
| `prepared_point_x1000_in_tx` | 1.645 | **1.658** | 1.614 / 1.695 | 0.057 | 0.320 | 0.313 / 0.330 | 0.009 | **5.18x** |
| `table_scan_count` | 0.086 | **0.093** | 0.091 / 0.094 | 0.001 | 0.080 | 0.077 / 0.084 | 0.001 | **1.16x** |
| `indexed_range_between` | 0.091 | **0.102** | 0.100 / 0.105 | 0.002 | 0.066 | 0.066 / 0.091 | 0.001 | **1.55x** |
| `inner_join_indexed` | 0.023 | **0.026** | 0.026 / 0.032 | 0.001 | 0.031 | 0.030 / 0.034 | 0.001 | **`0.84x`** |
| `aggregate_group_by` | 0.181 | **0.205** | 0.204 / 0.212 | 0.002 | 0.298 | 0.292 / 0.337 | 0.007 | **`0.69x`** |
| `create_index_2000` | 5.297 | **4.616** | 4.224 / 6.579 | 2.011 | 1.258 | 1.205 / 1.892 | 0.160 | **3.67x** |
| `vacuum_after_50pct_delete` | 5.215 | **5.572** | 5.217 / 8.244 | 0.582 | 1.549 | 1.428 / 1.873 | 0.230 | **3.60x** |

---

## 3. Suite B — `WAL` + `synchronous = NORMAL` (`warmup = 3`, `measured = 11`)

| Workload | `v0.5.0` Med | `v0.6.0` Med | `rs` Min / Max | `rs` IQR | SQLite 3.54.1 C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | 12.648 | **12.999** | 12.101 / 20.314 | 1.929 | 3.770 | 3.672 / 4.366 | 0.254 | **3.45x** |
| `prepared_batch_insert_2000` | 7.819 | **7.968** | 7.426 / 13.032 | 1.048 | 1.955 | 1.865 / 2.286 | 0.038 | **4.08x** |
| `prepared_insert_2000_0idx` | 1.871 | **1.433** | 1.360 / 2.215 | 0.277 | 0.650 | 0.646 / 1.000 | 0.014 | **2.20x** |
| `prepared_insert_2000_1idx` | 4.941 | **4.820** | 4.576 / 6.740 | 0.511 | 1.316 | 1.250 / 1.409 | 0.069 | **3.66x** |
| `prepared_insert_2000_2idx` | 7.984 | **7.858** | 7.702 / 10.809 | 0.450 | 1.993 | 1.936 / 2.721 | 0.109 | **3.94x** |
| `prepared_update_500_indexed` | 4.034 | **3.764** | 3.227 / 5.493 | 1.776 | 0.435 | 0.396 / 0.463 | 0.033 | **8.65x** |
| `prepared_delete_500_indexed` | 2.801 | **3.084** | 2.936 / 4.810 | 1.317 | 0.437 | 0.346 / 0.707 | 0.073 | **7.06x** |
| `prepared_indexed_point_x200` | 9.700 | **7.901** | 6.299 / 10.270 | 3.441 | 0.359 | 0.353 / 0.375 | 0.007 | **22.01x** |
| `prepared_point_x1000_in_tx` | 1.583 | **1.564** | 1.534 / 1.719 | 0.074 | 0.314 | 0.289 / 0.432 | 0.035 | **4.98x** |
| `table_scan_count` | 0.120 | **0.096** | 0.095 / 0.102 | 0.001 | 0.051 | 0.050 / 0.051 | 0.000 | **1.88x** |
| `indexed_range_between` | 0.148 | **0.106** | 0.105 / 0.115 | 0.004 | 0.038 | 0.038 / 0.038 | 0.000 | **2.79x** |
| `inner_join_indexed` | 0.056 | **0.037** | 0.036 / 0.038 | 0.000 | 0.003 | 0.003 / 0.003 | 0.000 | **12.33x** |
| `aggregate_group_by` | 0.335 | **0.203** | 0.198 / 0.226 | 0.019 | 0.271 | 0.269 / 0.284 | 0.003 | **`0.75x`** |
| `create_index_2000` | 3.846 | **3.854** | 3.424 / 6.398 | 0.574 | 0.448 | 0.405 / 0.912 | 0.029 | **8.60x** |
| `vacuum_after_50pct_delete` | 3.813 | **3.944** | 3.691 / 6.033 | 0.656 | 0.452 | 0.419 / 0.595 | 0.115 | **8.73x** |
| `wal_checkpoint_truncate` | 1.685 | **1.574** | 1.179 / 2.024 | 0.738 | 0.607 | 0.554 / 0.823 | 0.079 | **2.59x** |

---

## 4. Suite C — `WAL` + `synchronous = FULL` (`warmup = 3`, `measured = 11`)

| Workload | `v0.5.0` Med | `v0.6.0` Med | `rs` Min / Max | `rs` IQR | SQLite 3.54.1 C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | 13.014 | **13.129** | 12.399 / 18.384 | 1.016 | 4.032 | 3.839 / 6.818 | 0.430 | **3.26x** |
| `prepared_batch_insert_2000` | 8.301 | **7.962** | 7.615 / 9.398 | 0.726 | 2.141 | 2.015 / 3.142 | 0.213 | **3.72x** |
| `prepared_insert_2000_0idx` | 1.972 | **1.566** | 1.455 / 1.688 | 0.161 | 0.835 | 0.717 / 1.011 | 0.129 | **1.88x** |
| `prepared_insert_2000_1idx` | 4.893 | **4.918** | 4.671 / 6.976 | 0.417 | 1.461 | 1.376 / 1.607 | 0.104 | **3.37x** |
| `prepared_insert_2000_2idx` | 8.524 | **8.486** | 7.773 / 14.386 | 1.254 | 2.194 | 2.067 / 2.828 | 0.528 | **3.87x** |
| `prepared_update_500_indexed` | 4.382 | **3.602** | 3.405 / 3.903 | 0.240 | 0.584 | 0.471 / 0.934 | 0.256 | **6.17x** |
| `prepared_delete_500_indexed` | 2.998 | **3.364** | 3.036 / 4.474 | 0.297 | 0.516 | 0.462 / 0.861 | 0.088 | **6.52x** |
| `prepared_indexed_point_x200` | 7.054 | **6.570** | 6.263 / 6.873 | 0.301 | 0.371 | 0.369 / 0.379 | 0.006 | **17.71x** |
| `prepared_point_x1000_in_tx` | 2.492 | **1.775** | 1.691 / 2.067 | 0.073 | 0.303 | 0.302 / 0.319 | 0.004 | **5.86x** |
| `table_scan_count` | 0.155 | **0.104** | 0.103 / 0.120 | 0.004 | 0.052 | 0.051 / 0.052 | 0.001 | **2.00x** |
| `indexed_range_between` | 0.162 | **0.112** | 0.109 / 0.118 | 0.005 | 0.040 | 0.039 / 0.043 | 0.001 | **2.80x** |
| `inner_join_indexed` | 0.060 | **0.039** | 0.038 / 0.049 | 0.003 | 0.003 | 0.003 / 0.003 | 0.000 | **13.00x** |
| `aggregate_group_by` | 0.269 | **0.217** | 0.213 / 0.224 | 0.005 | 0.279 | 0.275 / 0.283 | 0.005 | **`0.78x`** |
| `create_index_2000` | 3.961 | **3.818** | 3.707 / 4.284 | 0.151 | 0.604 | 0.493 / 0.983 | 0.437 | **6.32x** |
| `vacuum_after_50pct_delete` | 4.109 | **4.205** | 3.918 / 5.067 | 0.419 | 0.765 | 0.612 / 0.901 | 0.181 | **5.50x** |
| `wal_checkpoint_truncate` | 1.026 | **1.153** | 0.880 / 1.722 | 0.265 | 0.468 | 0.438 / 0.865 | 0.099 | **2.46x** |

---

## 5. Query Engine Microbenchmarks (`n5_3_query_bench --release`)

`page_size = 4096`, `rows = 2000`, `warmup = 3`, `measured = 11`:

| Workload | `v0.5.0` Med ms | `v0.6.0` Med ms | `v0.6.0` Min / Max | IQR ms | Verification |
|---|---:|---:|---|---:|---|
| `1_compound_prefix_range_tbl` | 0.056 | **0.056** | 0.054 / 0.068 | 0.007 | `rows=40 sum=44480` |
| `2_covering_index_scan` | 0.028 | **0.084** | 0.073 / 0.105 | 0.008 | `rows=40 sum=44480` |
| `3a_order_by_index_asc` | 0.036 | **0.037** | 0.036 / 0.045 | 0.002 | `rows=100 sum_b=9100` |
| `3b_order_by_index_desc` | 0.035 | **0.106** | 0.089 / 0.121 | 0.020 | `rows=100 sum_b=9100` |
| `4_topn_order_by_limit_10` | 0.318 | **0.340** | 0.318 / 0.765 | 0.376 | `rows=10 sum_val=9975.0` |
| `5_hash_join_2000x2000_inner` | 1.291 | **1.319** | 1.283 / 1.441 | 0.034 | `cnt=1615 sum=1610619.0` |
| `6a_left_join_indexed_2000` | 3.637 | **1.291** | 1.195 / 1.406 | 0.113 | `cnt=2000 sum=808543.5` |
| `6b_left_join_hash_2000` | 1.350 | **1.354** | 1.235 / 1.541 | 0.122 | `cnt=2000 sum=808543.5` |

All post-benchmark `PRAGMA integrity_check` assertions returned `"ok"`.

---

## 6. Write-Stage & WAL API Call Telemetry (`--features write-profile`, Suite B `WAL + NORMAL`)

| Workload | `UndoCopy` | `PatchOp` | `IdxCmp` | `WOpen` | `WStat` | `WRead` | `WWrite` | `WSync` | `WBytes` | `WriteUs` | `SyncUs` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `prepared_batch_insert_2000` | 84 | 5968 | 37159 | 0 | 3 | 2 | 1 | 0 | 160680 | 103.7 | 0.0 |
| `prepared_insert_2000_0idx` | 20 | 1990 | 0 | 0 | 3 | 2 | 1 | 0 | 53560 | 66.3 | 0.1 |
| `prepared_insert_2000_2idx` | 84 | 5968 | 37159 | 0 | 3 | 2 | 1 | 0 | 160680 | 134.9 | 0.0 |
| `prepared_update_500_indexed` | **6** | **1023** | 10277 | 0 | 3 | 2 | 1 | 0 | 70040 | 56.0 | 0.0 |
| `prepared_delete_500_indexed` | **7** | **1498** | 9933 | 0 | 3 | 2 | 1 | 0 | 82400 | 37.4 | 0.0 |
| `prepared_indexed_point_x200` | — | — | — | 0 | 200 | 200 | 0 | 0 | 0 | — | — |
| `table_scan_count` | — | — | — | 0 | 1 | 1 | 0 | 0 | 0 | — | — |
| `wal_checkpoint_truncate` | 0 | 0 | 0 | 0 | 7 | 40 | 0 | 2 | 0 | 0.0 | 0.0 |

---

## 7. `v0.5.0 -> v0.6.0` Progression Highlights

- **Write-Path & `PatchRanges` Gains (N6.1):** `UndoCopy` page clones dropped from `14 -> 6` (`1,023` `PatchOp`s) on `prepared_update_500_indexed` (`DELETE+FULL` `5.286 -> 4.401 ms`; `WAL+FULL` `4.382 -> 3.602 ms`) and `20 -> 7` (`1,498` `PatchOp`s) on `prepared_delete_500_indexed`; `prepared_insert_2000_0idx` improved to `1.433 ms` (`WAL+NORMAL`) and `1.566 ms` (`WAL+FULL`, `1.88x` vs C).
- **Cost-Based Join & WAL Read Gains (N6.3-A):** `6a_left_join_indexed_2000` dropped **2.82x** (`3.637 -> 1.291 ms`) via cost-based `HashJoin` vs `IndexNestedLoopJoin` selection; `aggregate_group_by` improved in WAL mode (`0.335 -> 0.203 ms`, **`0.75x` of C**), `table_scan_count` (`0.120 -> 0.096 ms`), and `inner_join_indexed` (`0.056 -> 0.037 ms`).
- **Real-App OLTP SQL & `crates.io` Encapsulation (N6.2 / N6.3-B):** Nested `SAVEPOINT`/`RELEASE`/`ROLLBACK TO` + RAII `Savepoint`, `INSERT`/`UPDATE OR IGNORE|REPLACE|FAIL|ROLLBACK`, DML `RETURNING`, `CREATE/DROP VIEW`, full `FOREIGN KEY` enforcement, partial indexes (`WHERE`), bounded DP join ordering, `max_operator_memory` budgets, and sealed `sqlite-core` public API (`#[non_exhaustive]`).
