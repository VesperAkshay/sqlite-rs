# Release Candidate `v0.7.0` (`0.7.0-dev` / N7.3) Dual-Mode Scorecard & Verification Baseline

Recorded for Milestone N7.3 release-validation across writes, reads, point lookups, joins, aggregations, `CREATE INDEX`, `VACUUM`, `PRAGMA wal_checkpoint(TRUNCATE)`, and N5.3–N7.2 query-engine workloads using identical SQL, schemas, transaction boundaries, prepared-statement reuse, and `4096`-byte pages across both `sqlite-rs` (uninstrumented `--release`) and SQLite `3.54.1` C API ([`sqlite_c_bench.c`](sqlite_c_bench.c)).

> **Status Note (N7.3 Release Gate):** Measured on `0.7.0-dev` after all N7.0–N7.2 changes (`ORDER BY ... NULLS FIRST/LAST`, aggregate `FILTER (WHERE ...)`, `UPDATE ... FROM`, full SQL Window Functions, `STRICT` tables, `GENERATED ALWAYS AS` `VIRTUAL`/`STORED` columns, expression indexes, `CREATE`/`DROP TRIGGER` with `OLD.*`/`NEW.*`, `WHEN`, `RAISE(...)`, and `PRAGMA recursive_triggers`, plus N7.3 `INTEGER PRIMARY KEY AUTOINCREMENT` and `ALTER TABLE RENAME` fixes). Earlier archives ([`baseline-v0.1.0.md`](baseline-v0.1.0.md) through [`baseline-v0.6.0.md`](baseline-v0.6.0.md)) remain strictly unmodified byte-for-byte.

---

## 1. Environment & Build Configuration

- **OS:** Microsoft Windows NT (`x86_64`)
- **Rust build flags:** `--locked --offline --release` (`Cargo.toml`: `lto = "thin"`, `codegen-units = 1`, `panic = "abort"`)
- **C compiler & flags:** `gcc.exe` (MSYS2 UCRT64) with `-O2 -lsqlite3 -lm`
- **Reference C SQLite:** `3.54.1` (`3.54.1 2026-10-16 14:45:20 555e07ef33f69a0957d24d8e555b702464a131d6f1607f4c3c1e4551e8e6alt1`, installed via MSYS2 UCRT64 `C:\msys64\ucrt64\bin`).
- **Sampling protocol:** `warmup = 3`, `measured = 11` per workload. From the sorted `11`-sample array: `Min = s[0]`, `Q1 = s[2]`, `Median = s[5]`, `Q3 = s[8]`, `Max = s[10]`, `IQR = Q3 - Q1`.

---

## 2. Suite A — `DELETE` + `synchronous = FULL` (`warmup = 3`, `measured = 11`)

`Ratio` = `sqlite-rs Median / SQLite 3.54.1 C Median` (`< 1.00x` means `sqlite-rs` is faster). All timings in milliseconds (`ms`).

| Workload | `v0.6.0` Med | `v0.7.0` Med | `rs` Min / Max | `rs` IQR | SQLite 3.54.1 C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | 13.910 | **19.468** | 13.815 / 24.612 | 4.221 | 8.034 | 4.934 / 8.909 | 1.890 | **2.42x** |
| `prepared_batch_insert_2000` | 9.208 | **9.459** | 8.678 / 12.583 | 1.998 | 4.336 | 3.286 / 5.847 | 1.499 | **2.18x** |
| `prepared_insert_2000_0idx` | 2.625 | **2.560** | 2.292 / 3.689 | 0.922 | 2.566 | 2.345 / 3.128 | 0.271 | **`1.00x`** |
| `prepared_insert_2000_1idx` | 6.370 | **6.373** | 5.601 / 15.928 | 3.836 | 3.342 | 2.864 / 6.702 | 1.091 | **1.91x** |
| `prepared_insert_2000_2idx` | 8.848 | **11.563** | 9.467 / 14.664 | 2.287 | 4.934 | 3.492 / 6.809 | 1.875 | **2.34x** |
| `prepared_update_500_indexed` | 4.401 | **5.985** | 4.406 / 13.673 | 2.068 | 2.138 | 1.826 / 2.926 | 0.367 | **2.80x** |
| `prepared_delete_500_indexed` | 4.064 | **4.742** | 3.671 / 7.438 | 1.212 | 2.114 | 1.754 / 3.845 | 0.187 | **2.24x** |
| `prepared_indexed_point_x200` | 4.079 | **4.617** | 3.905 / 6.753 | 0.956 | 9.425 | 7.851 / 12.873 | 1.236 | **`0.49x`** |
| `prepared_point_x1000_in_tx` | 1.658 | **3.034** | 2.445 / 5.016 | 1.388 | 0.606 | 0.353 / 0.734 | 0.268 | **5.01x** |
| `table_scan_count` | 0.093 | **0.105** | 0.095 / 0.129 | 0.012 | 0.092 | 0.088 / 0.143 | 0.025 | **1.14x** |
| `indexed_range_between` | 0.102 | **0.196** | 0.182 / 0.294 | 0.020 | 0.074 | 0.073 / 0.098 | 0.012 | **2.65x** |
| `inner_join_indexed` | 0.026 | **0.025** | 0.025 / 0.064 | 0.001 | 0.034 | 0.034 / 0.035 | 0.001 | **`0.74x`** |
| `aggregate_group_by` | 0.205 | **0.200** | 0.191 / 0.561 | 0.186 | 0.525 | 0.481 / 0.673 | 0.073 | **`0.38x`** |
| `create_index_2000` | 4.616 | **7.576** | 4.713 / 9.792 | 4.184 | 1.952 | 1.749 / 2.300 | 0.223 | **3.88x** |
| `vacuum_after_50pct_delete` | 5.572 | **6.893** | 5.835 / 10.256 | 1.081 | 2.239 | 1.993 / 2.875 | 0.256 | **3.08x** |

---

## 3. Suite B — `WAL` + `synchronous = NORMAL` (`warmup = 3`, `measured = 11`)

| Workload | `v0.6.0` Med | `v0.7.0` Med | `rs` Min / Max | `rs` IQR | SQLite 3.54.1 C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | 12.999 | **14.378** | 11.900 / 22.144 | 3.174 | 6.642 | 3.937 / 9.628 | 2.150 | **2.16x** |
| `prepared_batch_insert_2000` | 7.968 | **8.301** | 7.744 / 10.546 | 0.926 | 3.366 | 2.330 / 4.562 | 0.350 | **2.47x** |
| `prepared_insert_2000_0idx` | 1.433 | **1.625** | 1.454 / 1.942 | 0.169 | 1.313 | 0.672 / 1.433 | 0.660 | **1.24x** |
| `prepared_insert_2000_1idx` | 4.820 | **5.045** | 4.606 / 7.607 | 0.616 | 2.502 | 1.331 / 3.442 | 1.299 | **2.02x** |
| `prepared_insert_2000_2idx` | 7.858 | **11.695** | 8.499 / 16.175 | 6.318 | 3.432 | 2.152 / 4.296 | 1.001 | **3.41x** |
| `prepared_update_500_indexed` | 3.764 | **4.435** | 3.170 / 6.741 | 1.877 | 0.605 | 0.394 / 1.923 | 0.331 | **7.33x** |
| `prepared_delete_500_indexed` | 3.084 | **3.337** | 2.730 / 6.782 | 1.182 | 0.617 | 0.363 / 0.948 | 0.250 | **5.41x** |
| `prepared_indexed_point_x200` | 7.901 | **7.457** | 6.280 / 12.397 | 2.330 | 0.889 | 0.402 / 1.280 | 0.604 | **8.39x** |
| `prepared_point_x1000_in_tx` | 1.564 | **1.678** | 1.599 / 3.293 | 0.662 | 0.334 | 0.328 / 0.389 | 0.017 | **5.02x** |
| `table_scan_count` | 0.096 | **0.109** | 0.097 / 0.333 | 0.042 | 0.054 | 0.054 / 0.075 | 0.012 | **2.02x** |
| `indexed_range_between` | 0.106 | **0.107** | 0.102 / 0.124 | 0.010 | 0.043 | 0.042 / 0.048 | 0.002 | **2.49x** |
| `inner_join_indexed` | 0.037 | **0.105** | 0.099 / 0.130 | 0.005 | 0.003 | 0.003 / 0.003 | 0.000 | **35.00x** |
| `aggregate_group_by` | 0.203 | **0.211** | 0.202 / 0.462 | 0.090 | 0.304 | 0.294 / 0.314 | 0.008 | **`0.69x`** |
| `create_index_2000` | 3.854 | **4.355** | 3.462 / 6.508 | 1.468 | 0.756 | 0.489 / 1.205 | 0.290 | **5.76x** |
| `vacuum_after_50pct_delete` | 3.944 | **3.784** | 3.649 / 5.346 | 0.206 | 0.645 | 0.522 / 0.918 | 0.189 | **5.87x** |
| `wal_checkpoint_truncate` | 1.574 | **1.904** | 1.326 / 5.315 | 0.509 | 1.434 | 0.958 / 1.851 | 0.751 | **1.33x** |

---

## 4. Suite C — `WAL` + `synchronous = FULL` (`warmup = 3`, `measured = 11`)

| Workload | `v0.6.0` Med | `v0.7.0` Med | `rs` Min / Max | `rs` IQR | SQLite 3.54.1 C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | 13.129 | **14.695** | 12.012 / 20.720 | 3.513 | 7.008 | 4.258 / 10.836 | 2.634 | **2.10x** |
| `prepared_batch_insert_2000` | 7.962 | **8.705** | 7.990 / 10.967 | 1.189 | 3.076 | 2.520 / 3.924 | 0.892 | **2.83x** |
| `prepared_insert_2000_0idx` | 1.566 | **1.804** | 1.478 / 5.287 | 0.847 | 1.462 | 0.812 / 2.535 | 0.375 | **1.23x** |
| `prepared_insert_2000_1idx` | 4.918 | **4.864** | 4.731 / 8.387 | 1.120 | 2.579 | 1.608 / 3.988 | 0.912 | **1.89x** |
| `prepared_insert_2000_2idx` | 8.486 | **11.715** | 8.712 / 16.597 | 3.433 | 3.476 | 2.134 / 5.881 | 0.807 | **3.37x** |
| `prepared_update_500_indexed` | 3.602 | **4.838** | 3.425 / 7.596 | 1.900 | 0.931 | 0.558 / 1.753 | 0.487 | **5.20x** |
| `prepared_delete_500_indexed` | 3.364 | **3.844** | 3.046 / 4.625 | 0.725 | 0.747 | 0.515 / 0.920 | 0.159 | **5.15x** |
| `prepared_indexed_point_x200` | 6.570 | **6.638** | 6.384 / 10.302 | 0.597 | 0.390 | 0.386 / 0.443 | 0.027 | **17.02x** |
| `prepared_point_x1000_in_tx` | 1.775 | **2.317** | 1.595 / 5.175 | 1.714 | 0.337 | 0.324 / 0.408 | 0.026 | **6.88x** |
| `table_scan_count` | 0.104 | **0.099** | 0.094 / 0.110 | 0.009 | 0.055 | 0.054 / 0.060 | 0.002 | **1.80x** |
| `indexed_range_between` | 0.112 | **0.103** | 0.099 / 0.289 | 0.011 | 0.041 | 0.041 / 0.045 | 0.000 | **2.51x** |
| `inner_join_indexed` | 0.039 | **0.035** | 0.035 / 0.049 | 0.001 | 0.003 | 0.003 / 0.003 | 0.000 | **11.67x** |
| `aggregate_group_by` | 0.217 | **0.209** | 0.193 / 0.465 | 0.053 | 0.293 | 0.287 / 0.324 | 0.030 | **`0.71x`** |
| `create_index_2000` | 3.818 | **4.157** | 3.546 / 8.258 | 2.302 | 0.874 | 0.610 / 1.732 | 0.246 | **4.76x** |
| `vacuum_after_50pct_delete` | 4.205 | **4.229** | 3.550 / 10.383 | 1.337 | 0.975 | 0.841 / 1.454 | 0.448 | **4.34x** |
| `wal_checkpoint_truncate` | 1.153 | **1.085** | 0.841 / 2.744 | 0.368 | 0.844 | 0.489 / 2.906 | 0.187 | **1.29x** |

---

## 5. Query Engine Microbenchmarks (`n5_3_query_bench --release`)

`page_size = 4096`, `rows = 2000`, `warmup = 3`, `measured = 11`:

| Workload | `v0.6.0` Med ms | `v0.7.0` Med ms | `v0.7.0` Min / Max | IQR ms | Verification |
|---|---:|---:|---|---:|---|
| `1_compound_prefix_range_tbl` | 0.056 | **0.179** | 0.113 / 0.391 | 0.164 | `rows=40 sum=44480` |
| `2_covering_index_scan` | 0.084 | **0.051** | 0.049 / 0.094 | 0.011 | `rows=40 sum=44480` |
| `3a_order_by_index_asc` | 0.037 | **0.074** | 0.064 / 0.324 | 0.035 | `rows=100 sum_b=9100` |
| `3b_order_by_index_desc` | 0.106 | **0.063** | 0.060 / 0.082 | 0.003 | `rows=100 sum_b=9100` |
| `4_topn_order_by_limit_10` | 0.340 | **0.716** | 0.594 / 1.028 | 0.341 | `rows=10 sum_val=9975.0` |
| `5_hash_join_2000x2000_inner` | 1.319 | **1.420** | 1.310 / 1.743 | 0.235 | `cnt=1615 sum=1610619.0` |
| `6a_left_join_indexed_2000` | 1.291 | **2.417** | 1.351 / 3.283 | 0.931 | `cnt=2000 sum=808543.5` |
| `6b_left_join_hash_2000` | 1.354 | **1.311** | 1.187 / 1.630 | 0.320 | `cnt=2000 sum=808543.5` |

All post-benchmark `PRAGMA integrity_check` assertions returned `"ok"`.

---

## 6. Write-Stage & WAL API Call Telemetry (`--features write-profile`, Suite B `WAL + NORMAL`)

| Workload | `UndoCopy` | `PatchOp` | `IdxCmp` | `WOpen` | `WStat` | `WRead` | `WWrite` | `WSync` | `WBytes` | `WriteUs` | `SyncUs` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `prepared_batch_insert_2000` | 84 | 5968 | 37159 | 0 | 3 | 2 | 1 | 0 | 160680 | 147.5 | 0.0 |
| `prepared_insert_2000_0idx` | 20 | 1990 | 0 | 0 | 3 | 2 | 1 | 0 | 53560 | 111.9 | 0.1 |
| `prepared_insert_2000_2idx` | 84 | 5968 | 37159 | 0 | 3 | 2 | 1 | 0 | 160680 | 294.8 | 0.0 |
| `prepared_update_500_indexed` | **6** | **1023** | 10277 | 0 | 3 | 2 | 1 | 0 | 70040 | 75.6 | 0.1 |
| `prepared_delete_500_indexed` | **7** | **1498** | 9933 | 0 | 3 | 2 | 1 | 0 | 82400 | 61.7 | 0.0 |
| `prepared_indexed_point_x200` | — | — | — | 0 | 200 | 200 | 0 | 0 | 0 | — | — |
| `table_scan_count` | — | — | — | 0 | 1 | 1 | 0 | 0 | 0 | — | — |
| `wal_checkpoint_truncate` | 0 | 0 | 0 | 0 | 7 | 40 | 0 | 2 | 0 | 0.0 | 0.0 |
