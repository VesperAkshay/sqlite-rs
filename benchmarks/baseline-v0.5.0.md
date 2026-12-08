# Release Candidate `v0.5.0` (`0.5.0-dev` / N5.6) Dual-Mode Scorecard & Verification Baseline

Recorded for Milestone N5.6 release-validation across writes, reads, point lookups, joins, aggregations, `CREATE INDEX`, `VACUUM`, `PRAGMA wal_checkpoint(TRUNCATE)`, and N5.3/N5.5 query-engine workloads using identical SQL, schemas, transaction boundaries, prepared-statement reuse, and `4096`-byte pages across both `sqlite-rs` (uninstrumented `--release`) and SQLite `3.55.0` C API ([`sqlite_c_bench.c`](sqlite_c_bench.c)).

> **Status Note (N5.6 Release Gate):** Measured on `0.5.0-dev` after all N5.1–N5.5 code changes. Earlier archives ([`baseline-v0.1.0.md`](baseline-v0.1.0.md), [`baseline-v0.2.0.md`](baseline-v0.2.0.md), [`baseline-n3.3-write-path.md`](baseline-n3.3-write-path.md), [`n3.4a-index-raw-cells.md`](n3.4a-index-raw-cells.md), [`n3.4b-statement-undo.md`](n3.4b-statement-undo.md), [`n3.5a-table-append-seek.md`](n3.5a-table-append-seek.md), [`n3.5b-commit-coalescing.md`](n3.5b-commit-coalescing.md), [`baseline-v0.3.0.md`](baseline-v0.3.0.md), [`n4.1-index-seek-cursor.md`](n4.1-index-seek-cursor.md), [`baseline-v0.4.0.md`](baseline-v0.4.0.md), [`n5.1-wal-perf.md`](n5.1-wal-perf.md), [`n5.3-query-engine.md`](n5.3-query-engine.md)) remain strictly unmodified byte-for-byte.

---

## 1. Environment & Build Configuration

- **OS:** Microsoft Windows NT (`x86_64`)
- **CPU:** `13th Gen Intel(R) Core(TM) i5-13500HX`
- **Rust toolchain:** `rustc 1.100.0`
- **Rust build flags:** `--locked --offline --release` (`Cargo.toml`: `lto = "thin"`, `codegen-units = 1`, `panic = "abort"`)
- **C compiler & flags:** `gcc.exe` (MSYS2 UCRT64) with `-O2 -Iupstream/sqlite-build -lm`
- **Reference C SQLite:** `3.55.0` compiled directly from `upstream/sqlite-build/sqlite3.o` (`3.55.0 2026-11-28`, matching `upstream/sqlite-build/sqlite3.exe --version`). *(Note: N5.3-B's C bench header briefly showed `3.54.1` due to linking the system DLL; N5.6 pins the exact bundled `3.55.0` amalgamation object.)*
- **Sampling protocol:** `warmup = 3`, `measured = 11` per workload. From the sorted `11`-sample array: `Min = s[0]`, `Q1 = s[2]`, `Median = s[5]`, `Q3 = s[8]`, `Max = s[10]`, `IQR = Q3 - Q1`.

---

## 2. Concurrency & Locking Scope (`#![forbid(unsafe_code)]`)

- **`sqlite-rs <-> sqlite-rs`:** Concurrent multi-process and multi-handle reads and writes are supported safely in both `DELETE` and `WAL` modes (`std::fs::File` whole-file locking + `-wal-lck` L1 writer serialization + in-process MVCC `WalIndex` snapshots).
- **`sqlite-rs <-> sqlite3`:** Bidirectional SQLite Format 3 `.db` + `-wal` interoperability is verified at quiescent/serialized transaction and checkpoint boundaries without `-shm` mmap. Because `sqlite-rs` enforces `#![forbid(unsafe_code)]` with zero third-party dependencies (`Cargo.lock` strictly 7 workspace crates) and avoids `unsafe` `mmap`-backed `-shm`, simultaneous live concurrency between `sqlite-rs` and external C `sqlite3` on the same database is out of scope by design.

---

## 3. Suite A — `DELETE` + `synchronous = FULL` (`warmup = 3`, `measured = 11`)

`Ratio` = `sqlite-rs Median / SQLite 3.55.0 C Median` (`< 1.00x` means `sqlite-rs` is faster). All timings in milliseconds (`ms`).

| Workload | `v0.4.0` Med | `v0.5.0` Med | `rs` Min / Max | `rs` IQR | SQLite 3.55.0 C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | 12.704 | **13.329** | 12.166 / 14.474 | 0.780 | 5.273 | 4.901 / 5.853 | 0.628 | **2.53x** |
| `prepared_batch_insert_2000` | 8.894 | **8.749** | 8.100 / 9.785 | 0.576 | 3.102 | 2.702 / 3.551 | 0.312 | **2.82x** |
| `prepared_insert_2000_0idx` | 2.108 | **2.575** | 2.167 / 3.074 | 0.521 | 1.668 | 1.403 / 1.975 | 0.363 | **1.54x** |
| `prepared_insert_2000_1idx` | 5.051 | **5.877** | 5.398 / 6.539 | 0.620 | 2.324 | 2.061 / 3.650 | 0.392 | **2.53x** |
| `prepared_insert_2000_2idx` | 8.170 | **9.130** | 8.129 / 14.976 | 3.069 | 3.259 | 2.776 / 3.968 | 0.430 | **2.80x** |
| `prepared_update_500_indexed` | 5.249 | **5.286** | 4.817 / 6.079 | 0.896 | 1.593 | 1.324 / 1.937 | 0.336 | **3.32x** |
| `prepared_delete_500_indexed` | 3.499 | **4.046** | 3.291 / 4.506 | 0.842 | 1.549 | 1.363 / 2.022 | 0.246 | **2.61x** |
| `prepared_indexed_point_x200` | 5.029 | **4.104** | 3.806 / 5.582 | 0.182 | 6.908 | 5.854 / 9.713 | 1.650 | **`0.59x`** |
| `prepared_point_x1000_in_tx` | 1.684 | **1.645** | 1.431 / 3.274 | 0.501 | 0.328 | 0.318 / 0.350 | 0.013 | **5.02x** |
| `table_scan_count` | 0.254 | **0.086** | 0.082 / 0.097 | 0.007 | 0.075 | 0.075 / 0.172 | 0.002 | **1.15x** |
| `indexed_range_between` | 0.157 | **0.091** | 0.086 / 0.102 | 0.007 | 0.070 | 0.069 / 0.102 | 0.002 | **1.30x** |
| `inner_join_indexed` | 0.048 | **0.023** | 0.022 / 0.032 | 0.001 | 0.035 | 0.030 / 0.081 | 0.010 | **`0.66x`** |
| `aggregate_group_by` | 0.216 | **0.181** | 0.173 / 0.476 | 0.044 | 0.304 | 0.298 / 0.552 | 0.029 | **`0.60x`** |
| `create_index_2000` | 4.330 | **5.297** | 4.040 / 6.288 | 1.353 | 1.313 | 1.169 / 3.864 | 0.253 | **4.03x** |
| `vacuum_after_50pct_delete` | 5.291 | **5.215** | 4.848 / 8.396 | 0.453 | 1.508 | 1.379 / 1.833 | 0.156 | **3.46x** |

---

## 4. Suite B — `WAL` + `synchronous = NORMAL` (`warmup = 3`, `measured = 11`)

| Workload | `v0.4.0` Med | `v0.5.0` Med | `rs` Min / Max | `rs` IQR | SQLite 3.55.0 C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | 16.469 | **12.648** | 11.702 / 16.953 | 2.412 | 4.215 | 3.742 / 4.701 | 0.544 | **3.00x** |
| `prepared_batch_insert_2000` | 14.856 | **7.819** | 7.626 / 8.376 | 0.337 | 2.036 | 1.916 / 2.606 | 0.428 | **3.84x** |
| `prepared_insert_2000_0idx` | 6.081 | **1.871** | 1.752 / 2.147 | 0.243 | 0.682 | 0.648 / 1.160 | 0.074 | **2.74x** |
| `prepared_insert_2000_1idx` | 9.149 | **4.941** | 4.366 / 5.153 | 0.207 | 1.380 | 1.276 / 1.475 | 0.126 | **3.58x** |
| `prepared_insert_2000_2idx` | 13.780 | **7.984** | 7.371 / 9.594 | 0.660 | 2.077 | 1.886 / 2.369 | 0.370 | **3.84x** |
| `prepared_update_500_indexed` | 9.265 | **4.034** | 3.803 / 5.912 | 0.964 | 0.436 | 0.362 / 0.676 | 0.279 | **9.25x** |
| `prepared_delete_500_indexed` | 7.692 | **2.801** | 2.549 / 3.912 | 0.455 | 0.417 | 0.355 / 0.905 | 0.107 | **6.72x** |
| `prepared_indexed_point_x200` | 18.239 | **9.700** | 6.418 / 14.397 | 5.757 | 0.366 | 0.359 / 0.547 | 0.106 | **26.50x** |
| `prepared_point_x1000_in_tx` | 1.856 | **1.583** | 1.424 / 2.552 | 0.410 | 0.306 | 0.304 / 0.329 | 0.003 | **5.17x** |
| `table_scan_count` | 0.307 | **0.120** | 0.115 / 0.127 | 0.009 | 0.050 | 0.050 / 0.051 | 0.000 | **2.40x** |
| `indexed_range_between` | 0.270 | **0.148** | 0.136 / 0.296 | 0.011 | 0.039 | 0.038 / 0.039 | 0.001 | **3.79x** |
| `inner_join_indexed` | 0.111 | **0.056** | 0.053 / 0.157 | 0.004 | 0.003 | 0.003 / 0.003 | 0.000 | **18.67x** |
| `aggregate_group_by` | 0.272 | **0.335** | 0.302 / 0.637 | 0.072 | 0.410 | 0.283 / 0.467 | 0.084 | **`0.82x`** |
| `create_index_2000` | 8.715 | **3.846** | 3.428 / 5.755 | 0.579 | 0.414 | 0.396 / 0.656 | 0.043 | **9.29x** |
| `vacuum_after_50pct_delete` | 9.576 | **3.813** | 3.462 / 5.235 | 0.726 | 0.519 | 0.428 / 0.852 | 0.183 | **7.35x** |
| `wal_checkpoint_truncate` | 8.338 | **1.685** | 1.514 / 2.594 | 0.350 | 0.705 | 0.577 / 1.176 | 0.196 | **2.39x** |

---

## 5. Suite C — `WAL` + `synchronous = FULL` (`warmup = 3`, `measured = 11`)

| Workload | `v0.4.0` Med | `v0.5.0` Med | `rs` Min / Max | `rs` IQR | SQLite 3.55.0 C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | 19.029 | **13.014** | 12.435 / 14.578 | 1.315 | 4.271 | 3.948 / 4.662 | 0.539 | **3.05x** |
| `prepared_batch_insert_2000` | 15.218 | **8.301** | 7.836 / 9.657 | 0.784 | 2.286 | 2.065 / 3.213 | 0.328 | **3.63x** |
| `prepared_insert_2000_0idx` | 6.487 | **1.972** | 1.811 / 2.206 | 0.224 | 0.768 | 0.742 / 1.071 | 0.069 | **2.57x** |
| `prepared_insert_2000_1idx` | 9.909 | **4.893** | 4.602 / 5.733 | 0.367 | 1.512 | 1.403 / 2.583 | 0.251 | **3.24x** |
| `prepared_insert_2000_2idx` | 15.329 | **8.524** | 7.787 / 10.481 | 2.014 | 2.432 | 2.018 / 3.552 | 0.717 | **3.50x** |
| `prepared_update_500_indexed` | 9.254 | **4.382** | 4.088 / 5.526 | 0.528 | 0.567 | 0.526 / 1.113 | 0.166 | **7.73x** |
| `prepared_delete_500_indexed` | 7.585 | **2.998** | 2.781 / 3.687 | 0.604 | 0.511 | 0.458 / 0.575 | 0.079 | **5.87x** |
| `prepared_indexed_point_x200` | 19.183 | **7.054** | 6.579 / 9.465 | 1.661 | 0.378 | 0.360 / 0.450 | 0.046 | **18.66x** |
| `prepared_point_x1000_in_tx` | 1.630 | **2.492** | 1.634 / 4.137 | 0.675 | 0.307 | 0.304 / 0.489 | 0.013 | **8.12x** |
| `table_scan_count` | 0.296 | **0.155** | 0.145 / 0.190 | 0.013 | 0.050 | 0.049 / 0.060 | 0.001 | **3.10x** |
| `indexed_range_between` | 0.228 | **0.162** | 0.148 / 0.412 | 0.078 | 0.039 | 0.038 / 0.040 | 0.001 | **4.15x** |
| `inner_join_indexed` | 0.106 | **0.060** | 0.053 / 0.185 | 0.017 | 0.003 | 0.003 / 0.003 | 0.000 | **20.00x** |
| `aggregate_group_by` | 0.277 | **0.269** | 0.253 / 0.507 | 0.037 | 0.283 | 0.279 / 0.291 | 0.003 | **`0.95x`** |
| `create_index_2000` | 9.966 | **3.961** | 3.660 / 5.395 | 0.268 | 0.555 | 0.483 / 0.634 | 0.064 | **7.14x** |
| `vacuum_after_50pct_delete` | 10.870 | **4.109** | 3.839 / 4.510 | 0.328 | 0.616 | 0.570 / 0.935 | 0.091 | **6.67x** |
| `wal_checkpoint_truncate` | 8.440 | **1.026** | 0.881 / 1.655 | 0.443 | 0.650 | 0.468 / 1.100 | 0.330 | **1.58x** |

---

## 6. N5.3–N5.5 Query Engine Microbenchmarks (`n5_3_query_bench --release`)

`page_size = 4096`, `rows = 2000`, `warmup = 3`, `measured = 11`:

| Workload | Med ms | Min ms | Max ms | IQR ms | Verification |
|---|---:|---:|---:|---:|---|
| `1_compound_prefix_range_tbl` | **0.056** | 0.055 | 0.058 | 0.002 | `rows=40 sum=44480` |
| `2_covering_index_scan` | **0.028** | 0.027 | 0.031 | 0.002 | `rows=40 sum=44480` |
| `3a_order_by_index_asc` | **0.036** | 0.035 | 0.037 | 0.001 | `rows=100 sum_b=9100` |
| `3b_order_by_index_desc` | **0.035** | 0.034 | 0.036 | 0.000 | `rows=100 sum_b=9100` |
| `4_topn_order_by_limit_10` | **0.318** | 0.311 | 0.368 | 0.009 | `rows=10 sum_val=9975.0` |
| `5_hash_join_2000x2000_inner` | **1.291** | 1.194 | 1.445 | 0.137 | `cnt=1615 sum=1610619.0` |
| `6a_left_join_indexed_2000` | **3.637** | 3.228 | 6.004 | 0.842 | `cnt=2000 sum=808543.5` |
| `6b_left_join_hash_2000` | **1.350** | 1.156 | 2.067 | 0.274 | `cnt=2000 sum=808543.5` |

All post-benchmark `PRAGMA integrity_check` assertions returned `"ok"`.

---

## 7. WAL API Call Telemetry (`--features write-profile`, Suite B `WAL + NORMAL`)

| Workload | `WOpen` | `WStat` | `WRead` | `WWrite` | `WSync` | `WHdrV` | `BHdrV` | `WLock` | `WBytes` | `CkptW` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `prepared_batch_insert_2000` | 0 | 3 | 2 | 1 | 0 | 2 | 3 | 3 | 160680 | 0 |
| `prepared_insert_2000_0idx` | 0 | 3 | 2 | 1 | 0 | 2 | 3 | 3 | 53560 | 0 |
| `prepared_insert_2000_2idx` | 0 | 3 | 2 | 1 | 0 | 2 | 3 | 3 | 160680 | 0 |
| `prepared_update_500_indexed` | 0 | 3 | 2 | 1 | 0 | 2 | 3 | 3 | 70040 | 0 |
| `prepared_delete_500_indexed` | 0 | 3 | 2 | 1 | 0 | 2 | 3 | 3 | 82400 | 0 |
| `prepared_indexed_point_x200` | 0 | 200 | 200 | 0 | 0 | 200 | 200 | 200 | 0 | 0 |
| `table_scan_count` | 0 | 1 | 1 | 0 | 0 | 1 | 1 | 1 | 0 | 0 |
| `wal_checkpoint_truncate` | 0 | 7 | 40 | 0 | 2 | 1 | 7 | 0 | 0 | 1 |

---

## 8. `v0.4.0 -> v0.5.0` Progression Highlights

- **WAL Write & Checkpoint Speedups (N5.1):** `prepared_insert_2000_0idx` (`WAL + NORMAL`) improved `3.25x` (`6.081 -> 1.871 ms`), `wal_checkpoint_truncate` improved `4.95x` (`8.338 -> 1.685 ms`) in `WAL + NORMAL` and `8.23x` (`8.440 -> 1.026 ms`) in `WAL + FULL`, and `WOpen = 0` via persistent `FileWalStore`.
- **Query Engine Breakthroughs (N5.3 / N5.5-A):** `table_scan_count` (`0.254 -> 0.086 ms`, `1.15x` vs C), `indexed_range_between` (`0.157 -> 0.091 ms`, `1.30x` vs C), `inner_join_indexed` (`0.048 -> 0.023 ms`, **`0.66x` of C**), `aggregate_group_by` (**`0.60x` of C** in `DELETE`, **`0.82x`** in `WAL + NORMAL`, **`0.95x`** in `WAL + FULL`), and streaming `HashJoin` (`1.291 ms` `INNER`, `1.350 ms` `LEFT` on 2,000×2,000).
- **Full SQL Compatibility & Ergonomic Rust API (N5.4 / N5.5-B):** `sqlite_autoindex_*`, `CHECK`, `UPSERT`, Tier-1 expressions/aggregates, compound `SELECT`, correlated/uncorrelated subqueries, `WITH [RECURSIVE]` CTEs, pull-based `RowStream`, `OpenOptions`, `Params`/`params![]`, strict `FromSql`, `Rows`/`MappedRows`, closure transactions, and structured `EngineError`/`ConstraintKind`/`ErrorCode`.
