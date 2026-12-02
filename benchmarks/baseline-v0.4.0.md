# Release Candidate `v0.4.0` (`0.4.0-dev` / N4.5) Dual-Mode Scorecard & Verification Baseline

Recorded for Milestone N4.5 release-validation across writes, reads, point lookups, joins, aggregations, `CREATE INDEX`, `VACUUM`, and `PRAGMA wal_checkpoint(TRUNCATE)` using identical SQL, schemas, transaction boundaries, prepared-statement reuse, and `4096`-byte pages across both `sqlite-rs` (uninstrumented `--release`) and SQLite `3.55.0` C API ([`sqlite_c_bench.c`](sqlite_c_bench.c)).

> **Status Note (N4.5 Release Gate):** Measured on `0.4.0-dev` after all N4.1–N4.5 code changes. Earlier archives ([`baseline-v0.1.0.md`](baseline-v0.1.0.md), [`baseline-v0.2.0.md`](baseline-v0.2.0.md), [`baseline-n3.3-write-path.md`](baseline-n3.3-write-path.md), [`n3.4a-index-raw-cells.md`](n3.4a-index-raw-cells.md), [`n3.4b-statement-undo.md`](n3.4b-statement-undo.md), [`n3.5a-table-append-seek.md`](n3.5a-table-append-seek.md), [`n3.5b-commit-coalescing.md`](n3.5b-commit-coalescing.md), [`baseline-v0.3.0.md`](baseline-v0.3.0.md), [`n4.1-index-seek-cursor.md`](n4.1-index-seek-cursor.md)) remain strictly unmodified byte-for-byte.

---

## 1. Environment & Build Configuration

- **OS:** Microsoft Windows NT `10.0.26300.0` (`Win32NT`, `x86_64`)
- **CPU:** `13th Gen Intel(R) Core(TM) i5-13500HX`
- **Rust toolchain:** `rustc 1.100.0 (0ef1bc386 2026-11-09)`
- **Rust build flags:** `--locked --offline --release` (`Cargo.toml`: `lto = "thin"`, `codegen-units = 1`, `panic = "abort"`)
- **C compiler & flags:** `gcc.exe (Rev7, Built by MSYS2 project) 16.2.0` with `-O2 -Iupstream/sqlite-build -lm`
- **Reference C SQLite:** `3.55.0` compiled from `upstream/sqlite-build/sqlite3.o`
- **Sampling protocol:** `warmup = 3`, `measured = 11` per workload. From the sorted `11`-sample array: `Min = s[0]`, `Q1 = s[2]`, `Median = s[5]`, `Q3 = s[8]`, `Max = s[10]`, `IQR = Q3 - Q1`.
- **Execution harnesses:**
  - Rust uninstrumented: `cargo run --locked --offline --release -p sqlite-core --example scorecard_v040 -- --journal-mode <delete|wal> --synchronous <full|normal>`
  - C API: `target/sqlite_c_bench.exe --journal-mode <delete|wal> --synchronous <full|normal>`
  - Rust API telemetry: `cargo run --locked --offline --release -p sqlite-core --features write-profile --example scorecard_v040 -- --journal-mode <delete|wal> --synchronous <full|normal>`

---

## 2. Equivalence Audit & WAL Multi-Process Boundary

1. **Durability & Page Geometry:** Both engines run on disk files in temp storage with `page_size = 4096`:
   - **Suite A:** `PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL;` (15 workloads).
   - **Suite B:** `PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA wal_autocheckpoint = 1000;` (16 workloads).
   - **Suite C:** `PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA wal_autocheckpoint = 1000;` (16 workloads).
2. **Identical SQL & Prepared-Statement Lifecycle:**
   - **Schema A (Workloads 1–7, 14–16):** `items (id INTEGER PRIMARY KEY, category_id INTEGER NOT NULL, score INTEGER NOT NULL, name TEXT NOT NULL)` with `0`, `1` (`idx_items_cat_score`), or `2` (`+ idx_items_name`) indexes. Fresh database per run.
   - **Schema B (Workloads 8–13):** `categories (25 rows)` + `items (2,000 rows)` + `ANALYZE;` on a single seeded DB kept open across `warmup = 3` + `measured = 11`. Statements are prepared once outside the timed window and stepped/reset inside the timed loop.
   - **`wal_checkpoint_truncate` (Suites B & C):** Seeds `2,000` rows in `items` with `2` indexes (leaving committed frames uncheckpointed in `-wal`), then times `PRAGMA wal_checkpoint(TRUNCATE);` and verifies `(busy=0, log=0, checkpointed=0)`, `wal_len == 0`, `2,000` rows, and `PRAGMA integrity_check == "ok"`. Both Rust and C backfill the same logical database (`2,000` rows; `39` pages in Rust, equivalent page count in C). Rust measures `8.338 ms` (Suite B) / `8.440 ms` (Suite C) vs. C's `0.740 ms` / `0.591 ms` because `sqlite-rs` issues contiguous `.db` writes followed by explicit `sync_data()` + `-wal` truncation (`set_len(0)`) + `-wal` `sync_all()` under NTFS, whereas SQLite C batches/defers `-wal` truncation sync differently in `synchronous=NORMAL` and avoids extra handle/sync overhead.
3. **WAL Multi-Process Boundary Note (N4.2 5-Case Contract):**
   - `sqlite-rs` implements 100% SQLite Format 3 byte-level `-wal` compatibility (`0x377F_0682` LE / `0x377F_0683` BE) and in-process MVCC snapshot isolation via `WalIndex` under `#![forbid(unsafe_code)]`, `std`-only, with zero third-party dependencies and without `unsafe` `mmap`-backed `-shm` shared memory.
   - Cross-process handoff with external `sqlite3.exe` is supported cleanly at transaction/checkpoint boundaries when `-shm` is absent (e.g., `sqlite-rs` uncheckpointed `-wal` -> `sqlite3.exe`, `sqlite3.exe` -> `sqlite-rs` WAL recovery, `RESTART` salt wrap, and `TRUNCATE` checkpoints); concurrent multi-process simultaneous WAL readers/writers sharing `-shm` remain out of scope by design.

---

## 3. Suite A — `DELETE` + `synchronous = FULL` (`warmup = 3`, `measured = 11`)

`Ratio` = `sqlite-rs Median / SQLite 3.55.0 C Median` (`< 1.00x` means `sqlite-rs` is faster). All timings in milliseconds (`ms`).

| Workload | `sqlite-rs` Med | `rs` Min / Max | `rs` IQR | SQLite C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | **12.704** | 11.924 / 16.181 | 1.259 | 4.768 | 4.570 / 5.144 | 0.275 | **2.66x** |
| `prepared_batch_insert_2000` | **8.894** | 7.419 / 10.391 | 1.857 | 2.848 | 2.689 / 4.249 | 0.510 | **3.12x** |
| `prepared_insert_2000_0idx` | **2.108** | 1.987 / 2.365 | 0.302 | 1.626 | 1.433 / 5.127 | 0.447 | **1.30x** |
| `prepared_insert_2000_1idx` | **5.051** | 4.873 / 5.842 | 0.257 | 2.238 | 2.104 / 3.183 | 0.406 | **2.26x** |
| `prepared_insert_2000_2idx` | **8.170** | 7.498 / 11.291 | 1.223 | 2.961 | 2.683 / 5.472 | 1.845 | **2.76x** |
| `prepared_update_500_indexed` | **5.249** | 4.778 / 6.957 | 1.392 | 1.593 | 1.389 / 4.011 | 0.422 | **3.30x** |
| `prepared_delete_500_indexed` | **3.499** | 3.311 / 4.598 | 0.568 | 1.487 | 1.350 / 1.877 | 0.085 | **2.35x** |
| `prepared_indexed_point_x200` | **5.029** | 4.883 / 5.945 | 0.383 | 6.054 | 5.674 / 8.746 | 1.419 | **`0.83x`** |
| `prepared_point_x1000_in_tx` | **1.684** | 1.533 / 2.964 | 0.298 | 0.337 | 0.325 / 0.585 | 0.120 | **5.00x** |
| `table_scan_count` | **0.254** | 0.241 / 0.689 | 0.037 | 0.075 | 0.074 / 0.080 | 0.001 | **3.39x** |
| `indexed_range_between` | **0.157** | 0.155 / 0.220 | 0.006 | 0.064 | 0.063 / 0.082 | 0.001 | **2.45x** |
| `inner_join_indexed` | **0.048** | 0.048 / 0.050 | 0.000 | 0.029 | 0.029 / 0.036 | 0.001 | **1.66x** |
| `aggregate_group_by` | **0.216** | 0.197 / 0.301 | 0.048 | 0.321 | 0.298 / 0.496 | 0.157 | **`0.67x`** |
| `create_index_2000` | **4.330** | 3.820 / 7.093 | 0.988 | 1.300 | 1.192 / 1.820 | 0.305 | **3.33x** |
| `vacuum_after_50pct_delete` | **5.291** | 4.597 / 6.608 | 0.784 | 1.473 | 1.407 / 1.987 | 0.150 | **3.59x** |

---

## 4. Suite B — `WAL` + `synchronous = NORMAL` (`warmup = 3`, `measured = 11`)

| Workload | `sqlite-rs` Med | `rs` Min / Max | `rs` IQR | SQLite C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | **16.469** | 15.630 / 20.702 | 4.050 | 3.825 | 3.707 / 5.980 | 0.201 | **4.31x** |
| `prepared_batch_insert_2000` | **14.856** | 11.431 / 33.137 | 6.713 | 1.940 | 1.820 / 3.376 | 0.442 | **7.66x** |
| `prepared_insert_2000_0idx` | **6.081** | 5.276 / 12.925 | 4.125 | 0.665 | 0.643 / 0.724 | 0.018 | **9.14x** |
| `prepared_insert_2000_1idx` | **9.149** | 7.795 / 15.451 | 5.250 | 1.365 | 1.274 / 1.946 | 0.451 | **6.70x** |
| `prepared_insert_2000_2idx` | **13.780** | 10.792 / 17.937 | 4.268 | 2.027 | 1.922 / 3.424 | 0.975 | **6.80x** |
| `prepared_update_500_indexed` | **9.265** | 8.290 / 22.212 | 5.958 | 0.385 | 0.364 / 4.944 | 0.120 | **24.06x** |
| `prepared_delete_500_indexed` | **7.692** | 6.434 / 14.085 | 3.953 | 0.369 | 0.357 / 0.406 | 0.017 | **20.85x** |
| `prepared_indexed_point_x200` | **18.239** | 17.065 / 19.100 | 0.602 | 0.360 | 0.359 / 0.401 | 0.010 | **50.66x** |
| `prepared_point_x1000_in_tx` | **1.856** | 1.747 / 2.777 | 0.199 | 0.309 | 0.295 / 0.558 | 0.198 | **6.01x** |
| `table_scan_count` | **0.307** | 0.295 / 0.417 | 0.024 | 0.048 | 0.047 / 0.048 | 0.000 | **6.40x** |
| `indexed_range_between` | **0.270** | 0.220 / 0.447 | 0.172 | 0.037 | 0.036 / 0.051 | 0.002 | **7.30x** |
| `inner_join_indexed` | **0.111** | 0.107 / 0.113 | 0.001 | 0.003 | 0.003 / 0.003 | 0.000 | **37.00x** |
| `aggregate_group_by` | **0.272** | 0.253 / 0.519 | 0.217 | 0.274 | 0.269 / 0.399 | 0.118 | **`0.99x`** |
| `create_index_2000` | **8.715** | 7.055 / 14.867 | 3.230 | 0.429 | 0.376 / 0.472 | 0.047 | **20.31x** |
| `vacuum_after_50pct_delete` | **9.576** | 7.811 / 19.108 | 5.607 | 0.441 | 0.411 / 0.494 | 0.043 | **21.71x** |
| `wal_checkpoint_truncate` | **8.338** | 7.392 / 12.825 | 2.873 | 0.740 | 0.570 / 1.217 | 0.337 | **11.27x** |

---

## 5. Suite C — `WAL` + `synchronous = FULL` (`warmup = 3`, `measured = 11`)

| Workload | `sqlite-rs` Med | `rs` Min / Max | `rs` IQR | SQLite C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | **19.029** | 15.683 / 21.790 | 3.237 | 4.088 | 3.780 / 4.334 | 0.244 | **4.65x** |
| `prepared_batch_insert_2000` | **15.218** | 11.238 / 18.290 | 6.137 | 2.078 | 2.007 / 2.346 | 0.136 | **7.32x** |
| `prepared_insert_2000_0idx` | **6.487** | 5.399 / 9.912 | 1.946 | 0.799 | 0.743 / 0.981 | 0.045 | **8.12x** |
| `prepared_insert_2000_1idx` | **9.909** | 8.979 / 16.866 | 3.040 | 1.653 | 1.386 / 2.932 | 0.513 | **5.99x** |
| `prepared_insert_2000_2idx` | **15.329** | 11.385 / 23.217 | 5.621 | 2.183 | 2.029 / 2.534 | 0.263 | **7.02x** |
| `prepared_update_500_indexed` | **9.254** | 8.438 / 15.126 | 4.936 | 0.540 | 0.481 / 0.740 | 0.151 | **17.14x** |
| `prepared_delete_500_indexed` | **7.585** | 6.794 / 14.356 | 2.792 | 0.548 | 0.456 / 1.568 | 0.582 | **13.84x** |
| `prepared_indexed_point_x200` | **19.183** | 16.924 / 21.971 | 2.730 | 0.359 | 0.357 / 0.373 | 0.003 | **53.43x** |
| `prepared_point_x1000_in_tx` | **1.630** | 1.584 / 2.860 | 0.386 | 0.308 | 0.303 / 0.389 | 0.018 | **5.29x** |
| `table_scan_count` | **0.296** | 0.279 / 0.497 | 0.028 | 0.050 | 0.049 / 0.050 | 0.001 | **5.92x** |
| `indexed_range_between` | **0.228** | 0.205 / 0.444 | 0.182 | 0.039 | 0.038 / 0.039 | 0.001 | **5.85x** |
| `inner_join_indexed` | **0.106** | 0.104 / 0.127 | 0.008 | 0.003 | 0.003 / 0.003 | 0.000 | **35.33x** |
| `aggregate_group_by` | **0.277** | 0.242 / 0.558 | 0.184 | 0.284 | 0.280 / 0.289 | 0.006 | **`0.98x`** |
| `create_index_2000` | **9.966** | 7.408 / 15.764 | 3.442 | 0.517 | 0.486 / 0.666 | 0.050 | **19.28x** |
| `vacuum_after_50pct_delete` | **10.870** | 8.303 / 16.348 | 5.881 | 0.593 | 0.576 / 2.481 | 0.152 | **18.33x** |
| `wal_checkpoint_truncate` | **8.440** | 6.639 / 16.682 | 6.000 | 0.591 | 0.463 / 2.266 | 0.561 | **14.28x** |

---

## 6. Post-Benchmark Verification & API Call Telemetry

All 15 Suite A, 16 Suite B, and 16 Suite C workloads passed every post-benchmark assertion outside the timed span on both `sqlite-rs` and SQLite `3.55.0` C:
- `PRAGMA journal_mode` verified (`delete` in Suite A, `wal` in Suites B & C).
- `PRAGMA integrity_check` returned `"ok"` on every run.
- `create_index_2000` verified `idx_items_cat_score` in `sqlite_schema` and `PRAGMA index_list(items)` plus indexed lookup `(50, 49200, 37400)`.
- `vacuum_after_50pct_delete` verified `PRAGMA freelist_count == 0`, page shrinkage (`40 -> 23` in Rust, `32 -> 19` in C), and `1,000` remaining rows.
- `wal_checkpoint_truncate` verified `(0, 0, 0)`, `wal_len == 0`, and `2,000` intact rows.

### Opt-In `--features write-profile` API Call Telemetry (Median Runs)

*(API call counts within `sqlite-core` / `sqlite-pager`, not OS syscalls.)*

| Workload (Suite A `DELETE + FULL`) | `DirtyP` | `WrCalls` | `ContigR` | `JAppndC` | `JSync` | `DBSync` | `UndoCopy` | `PatchOp` | `IdxCmp` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 39 | 1 | 1 | 1 | 2 | 1 | 87 | 5965 | 37159 |
| `prepared_batch_insert_2000` | 39 | 1 | 1 | 1 | 2 | 1 | 87 | 5965 | 37159 |
| `prepared_insert_2000_0idx` | 13 | 1 | 1 | 1 | 2 | 1 | 21 | 1989 | 0 |
| `prepared_insert_2000_1idx` | 22 | 1 | 1 | 1 | 2 | 1 | 42 | 3981 | 19169 |
| `prepared_insert_2000_2idx` | 39 | 1 | 1 | 1 | 2 | 1 | 87 | 5965 | 37159 |
| `prepared_update_500_indexed` | 17 | 7 | 7 | 1 | 2 | 1 | 14 | 0 | 10277 |
| `prepared_delete_500_indexed` | 20 | 3 | 3 | 1 | 2 | 1 | 20 | 0 | 9933 |
| `create_index_2000` | 10 | 2 | 2 | 1 | 2 | 1 | 2 | 357 | 19169 |
| `vacuum_after_50pct_delete` | 23 | 1 | 1 | 1 | 2 | 1 | 6 | 778 | 16599 |

In Suite B (`WAL + NORMAL`), normal transactions append frames to `-wal` without extending `.db` (`WrCalls = 0`, `DBSync = 0`, `JAppndC = 0` for rollback journal), while `vacuum_after_50pct_delete` writes `23` pages (`WrCalls = 1`, `ContigR = 1`).

---

## 7. `v0.3.0 -> v0.4.0` Progression Summary

- **Indexed Point Lookup Breakthrough (N4.1):** `prepared_point_x1000_in_tx` (`DELETE + FULL`) dropped from **`35.387 ms` (`86.52x`)** in `v0.3.0` to **`1.684 ms` (`5.00x`)** in `v0.4.0` (**`21.0x` faster**) via `IndexSeekComparator` + `BtreePageView` binary-search index cursor.
- **WAL Mode + Checkpointing (N4.2–N4.4):** Added full SQLite Format 3 `-wal` support, snapshot-isolated MVCC `WalIndex`, `PRAGMA journal_mode = WAL`, `PASSIVE`/`FULL`/`RESTART`/`TRUNCATE` checkpointing, and `wal_autocheckpoint`.
- **No `DELETE`-Mode Regressions:** Write-path coalescing (`1` write call for `0/1/2` index bulk inserts) and `prepared_indexed_point_x200` (`0.83x` vs C) / `aggregate_group_by` (`0.67x` vs C) remain intact.
