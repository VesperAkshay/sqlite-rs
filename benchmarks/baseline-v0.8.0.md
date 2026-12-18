# Release Candidate `v0.8.0` (`0.8.0-dev` / N8.4) Verification & Benchmark Baseline

Date: `2026-12-18`

Recorded for Milestone N8.4 release-validation across differential simulation, exhaustive crash/I/O fault sweeps, `DELETE` + `synchronous = FULL` write/read scorecard (`scorecard_v040`), N5.3 query-engine microbenchmarks (`n5_3_query_bench`), and TPC-H `SF=0.01` analytical benchmarks (`tpch_bench`, unlimited and `64 KiB` `--work-mem` spill) using `4096`-byte pages and `sqlite3` `3.54.1` oracle verification.

> **Status Note (N8.4 Release Gate):** Measured on `0.8.0-dev` after all N8.1–N8.4 changes (`WITHOUT ROWID`, `auto_vacuum = FULL | INCREMENTAL`, `PRAGMA incremental_vacuum`, `ALTER TABLE DROP COLUMN`, external spill-to-disk operators, common-conjunct `OR` factoring + outer-bound `IndexRangeScan`/`RowidScan` planner rewrites, TPC-H `SF=0.01` suite, and N8.4 differential/fault-sweep fixes). Earlier archives ([`baseline-v0.1.0.md`](baseline-v0.1.0.md) through [`baseline-v0.7.0.md`](baseline-v0.7.0.md)) remain strictly unmodified byte-for-byte.

---

## 1. Environment & Build Configuration

- **OS:** Microsoft Windows NT (`x86_64`)
- **Rust build flags:** `--locked --offline --release` (`Cargo.toml`: `lto = "thin"`, `codegen-units = 1`, `panic = "abort"`)
- **Reference C SQLite:** `3.54.1 2026-10-16 14:45:20 555e07ef33f69a0957d24d8e555b702464a131d6f1607f4c3c1e4551e8e6alt1 (64-bit)` (installed via MSYS2 UCRT64 `C:\msys64\ucrt64\bin`).
- **Sampling protocol (`scorecard_v040` / `n5_3_query_bench`):** `warmup = 3`, `measured = 11` per workload. From the sorted `11`-sample array: `Min = s[0]`, `Q1 = s[2]`, `Median = s[5]`, `Q3 = s[8]`, `Max = s[10]`, `IQR = Q3 - Q1`.
- **Methodology, synthetic data & caveats:**
  - **Synthetic datasets:** `scorecard_v040` and `n5_3_query_bench` use synthetic `2000`-row tables/indexes (`4096`-byte pages), and `tpch_bench` uses an in-crate synthetic `SF=0.01` generator (not official TPC-H `dbgen` output).
  - **Timing & subprocess caveats:** `scorecard_v040` and `n5_3_query_bench` measure in-process `sqlite-rs` calls; `tpch_bench --verify-sqlite` compares in-process `sqlite-rs` execution (`QueryResult` materialization) against `sqlite3` CLI subprocess `.timer on` (`Run Time: real ...`), which includes CLI stdout row formatting.
  - **Host provenance:** All numbers below were measured on a quiet native Windows `x86_64` host against SQLite `3.54.1` C API ([`sqlite_c_bench.c`](sqlite_c_bench.c), `gcc.exe -O2 -lsqlite3 -lm`) and `sqlite3.exe 3.54.1`. `VACUUM INTO` is not part of `v0.8.0` (deferred to `v0.9.0`); only `VACUUM;` and `PRAGMA incremental_vacuum` are covered here.

---

## 2. Correctness, Differential & Fault-Injection Gates

- **`sqltest_runner`:** **8/8 passed**, 0 failed, `oracle-version-skip = 0` against `sqlite3 3.54.1`.
- **Stage 2 Differential Campaign (`sqlite-sim --differential --shrink`, 150,000 / 150,000 steps, 0 failures):**
  - `DELETE` memory (`20` seeds × `250` steps × 4 profiles): `80/80` seeds (`20,000` steps) OK.
  - `DELETE` disk (`50` seeds × `250` steps × 4 profiles): `200/200` seeds (`50,000` steps) OK.
  - `DELETE` disk `--swarm` (`full-mix`, `50` seeds × `250` steps): `50/50` seeds (`12,500` steps) OK.
  - `DELETE` disk `--swarm --doublecheck --check-properties` (`full-mix`, `10` seeds × `250` steps): `10/10` seeds (`2,500` steps) OK.
  - `WAL` disk (`50` seeds × `250` steps × 4 profiles): `200/200` seeds (`50,000` steps) OK.
  - `WAL` disk `--swarm` (`full-mix`, `50` seeds × `250` steps): `50/50` seeds (`12,500` steps) OK.
  - `WAL` disk `--swarm --doublecheck --check-properties` (`full-mix`, `10` seeds × `250` steps): `10/10` seeds (`2,500` steps) OK.
- **Stage 3 Exhaustive CLI Fault Sweep (`--fault-sweep --fault-sweep-io --differential --shrink --seed 1 --steps 60`, 4,648 boundary cases, 0 failures):**
  - `DELETE` `dml-heavy`: `1200` boundary cases (`rolled_back=1138, committed=62, external_sqlite=true`) OK.
  - `DELETE` `ddl-churn`: `796` boundary cases (`rolled_back=596, committed=200, external_sqlite=true`) OK.
  - `DELETE` `prepared-and-schema`: `136` boundary cases (`rolled_back=130, committed=6, external_sqlite=true`) OK.
  - `DELETE` `full-mix`: `708` boundary cases (`rolled_back=664, committed=44, external_sqlite=true`) OK.
  - `WAL` `dml-heavy`: `680` boundary cases (`rolled_back=388, committed=292, external_sqlite=true`) OK.
  - `WAL` `ddl-churn`: `548` boundary cases (`rolled_back=164, committed=384, external_sqlite=true`) OK.
  - `WAL` `prepared-and-schema`: `140` boundary cases (`rolled_back=60, committed=80, external_sqlite=true`) OK.
  - `WAL` `full-mix`: `440` boundary cases (`rolled_back=200, committed=240, external_sqlite=true`) OK.
- **Exhaustive Fault Test Suite (`cargo test --locked --offline --release -p sqlite-sim --test fault_exhaustive -- --ignored --nocapture`):** **7/7 passed**, `live_unusable = 0` on all boundary sweeps.

---

## 3. Suite A — `DELETE` + `synchronous = FULL` (`scorecard_v040 --release`, `warmup = 3`, `measured = 11`)

`Ratio` = `sqlite-rs Median / SQLite 3.54.1 C Median` (`< 1.00x` means `sqlite-rs` is faster). All timings in milliseconds (`ms`), `page_size = 4096`.

| Workload | `rs` Med | `rs` Min / Max | `rs` IQR | `C` Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) | Verification |
|---|---:|---|---:|---:|---|---:|---:|---|
| `batch_insert_2000` | **19.672** | 18.214 / 30.749 | 5.012 | 6.069 | 4.957 / 8.007 | 2.593 | **3.24x** | `rows=2000 integrity=ok` |
| `prepared_batch_insert_2000` | **20.982** | 13.395 / 36.383 | 9.043 | 4.482 | 3.294 / 4.896 | 0.381 | **4.68x** | `rows=2000 integrity=ok` |
| `prepared_insert_2000_0idx` | **9.446** | 7.710 / 16.031 | 4.793 | 2.448 | 1.726 / 3.101 | 0.398 | **3.86x** | `rows=2000 integrity=ok` |
| `prepared_insert_2000_1idx` | **11.888** | 10.902 / 18.057 | 5.829 | 3.788 | 2.530 / 4.840 | 1.244 | **3.14x** | `rows=2000 integrity=ok` |
| `prepared_insert_2000_2idx` | **18.354** | 13.471 / 23.787 | 7.611 | 3.739 | 2.794 / 5.490 | 1.346 | **4.91x** | `rows=2000 integrity=ok` |
| `prepared_update_500_indexed` | **5.197** | 4.503 / 7.205 | 1.040 | 1.964 | 1.650 / 3.274 | 0.178 | **2.65x** | `rows=2000 sum_score=1499000 integrity=ok` |
| `prepared_delete_500_indexed` | **5.275** | 4.049 / 9.485 | 1.774 | 1.758 | 1.569 / 2.609 | 0.565 | **3.00x** | `rows=1500 sum_score=747750 integrity=ok` |
| `prepared_indexed_point_x200` | **6.605** | 6.368 / 9.182 | 0.894 | 6.424 | 5.810 / 11.887 | 1.632 | **1.03x** | `rows=400 sum_id=397800 sum_k=184600` |
| `prepared_point_x1000_in_tx` | **1.902** | 1.808 / 3.145 | 0.324 | 0.315 | 0.312 / 0.328 | 0.005 | **6.04x** | `rows=2000 sum_id=2001000 sum_k=999000` |
| `table_scan_count` | **0.095** | 0.094 / 0.106 | 0.002 | 0.077 | 0.076 / 0.079 | 0.001 | **1.23x** | `cnt=1332 sum_val=665334.0` |
| `indexed_range_between` | **0.219** | 0.196 / 0.236 | 0.022 | 0.063 | 0.063 / 0.098 | 0.005 | **3.48x** | `rows=602 sum_id=599300 sum_k=331100` |
| `inner_join_indexed` | **0.036** | 0.036 / 0.052 | 0.003 | 0.029 | 0.029 / 0.036 | 0.000 | **1.24x** | `cnt=80` |
| `aggregate_group_by` | **0.210** | 0.200 / 0.229 | 0.010 | 0.304 | 0.287 / 0.432 | 0.064 | **`0.69x`** | `groups=25 sum_cnt=2000 sum_val=748500.0 sum_avg=9356.250` |
| `create_index_2000` | **6.993** | 4.797 / 8.042 | 2.704 | 1.778 | 1.281 / 3.041 | 0.582 | **3.93x** | `idx=ok lookup=(50,49200,37400) integrity=ok` |
| `vacuum_after_50pct_delete` | **6.418** | 5.873 / 7.955 | 1.095 | 1.834 | 1.643 / 2.221 | 0.184 | **3.50x** | `freelist=13->0 pages=40->23 rows=1000 integrity=ok` |

---

## 3b. Suite B — `WAL` + `synchronous = NORMAL` (`wal_autocheckpoint = 1000`, `warmup = 3`, `measured = 11`)

| Workload | `rs` Med | `rs` Min / Max | `rs` IQR | `C` Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | **21.700** | 16.953 / 27.897 | 5.825 | 5.071 | 3.854 / 7.487 | 2.124 | **4.28x** |
| `prepared_batch_insert_2000` | **16.799** | 12.866 / 29.289 | 5.588 | 3.108 | 1.900 / 3.275 | 0.740 | **5.41x** |
| `prepared_insert_2000_0idx` | **7.613** | 6.621 / 14.981 | 7.256 | 1.233 | 0.658 / 1.355 | 0.635 | **6.17x** |
| `prepared_insert_2000_1idx` | **17.503** | 9.851 / 24.576 | 10.617 | 2.199 | 1.326 / 4.915 | 1.999 | **7.96x** |
| `prepared_insert_2000_2idx` | **14.351** | 12.652 / 26.011 | 3.338 | 3.201 | 1.939 / 8.070 | 2.022 | **4.48x** |
| `prepared_update_500_indexed` | **3.609** | 3.462 / 5.322 | 0.403 | 0.569 | 0.376 / 1.160 | 0.294 | **6.34x** |
| `prepared_delete_500_indexed` | **3.015** | 2.918 / 4.945 | 0.919 | 0.377 | 0.343 / 0.773 | 0.187 | **8.00x** |
| `prepared_indexed_point_x200` | **19.044** | 9.064 / 23.054 | 9.637 | 0.381 | 0.357 / 0.514 | 0.023 | **49.98x** |
| `prepared_point_x1000_in_tx` | **2.044** | 1.906 / 4.792 | 1.617 | 0.305 | 0.288 / 0.807 | 0.269 | **6.70x** |
| `table_scan_count` | **0.110** | 0.102 / 0.114 | 0.006 | 0.053 | 0.052 / 0.055 | 0.000 | **2.08x** |
| `indexed_range_between` | **0.122** | 0.118 / 0.149 | 0.013 | 0.039 | 0.039 / 0.063 | 0.007 | **3.13x** |
| `inner_join_indexed` | **0.103** | 0.091 / 0.146 | 0.022 | 0.003 | 0.003 / 0.003 | 0.000 | **34.33x** |
| `aggregate_group_by` | **0.228** | 0.224 / 0.283 | 0.040 | 0.294 | 0.275 / 0.576 | 0.279 | **`0.78x`** |
| `create_index_2000` | **4.056** | 3.884 / 6.892 | 2.634 | 0.688 | 0.385 / 0.940 | 0.193 | **5.90x** |
| `vacuum_after_50pct_delete` | **4.224** | 3.966 / 9.382 | 2.103 | 0.691 | 0.586 / 1.290 | 0.247 | **6.11x** |
| `wal_checkpoint_truncate` | **2.369** | 1.677 / 3.433 | 1.396 | 1.548 | 0.863 / 2.398 | 0.631 | **1.53x** |

---

## 3c. Suite C — `WAL` + `synchronous = FULL` (`wal_autocheckpoint = 1000`, `warmup = 3`, `measured = 11`)

| Workload | `rs` Med | `rs` Min / Max | `rs` IQR | `C` Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | **22.286** | 17.580 / 28.232 | 5.435 | 7.100 | 4.046 / 13.475 | 5.118 | **3.14x** |
| `prepared_batch_insert_2000` | **13.330** | 12.843 / 18.636 | 2.715 | 2.934 | 2.005 / 4.379 | 1.367 | **4.54x** |
| `prepared_insert_2000_0idx` | **9.401** | 6.800 / 14.645 | 3.901 | 0.859 | 0.710 / 1.359 | 0.580 | **10.94x** |
| `prepared_insert_2000_1idx` | **12.978** | 9.884 / 25.245 | 8.407 | 1.454 | 1.362 / 1.750 | 0.218 | **8.93x** |
| `prepared_insert_2000_2idx` | **16.242** | 13.370 / 23.552 | 4.259 | 2.223 | 2.078 / 3.968 | 0.355 | **7.31x** |
| `prepared_update_500_indexed` | **4.063** | 3.563 / 5.633 | 1.521 | 0.845 | 0.570 / 1.733 | 0.262 | **4.81x** |
| `prepared_delete_500_indexed` | **4.291** | 3.831 / 5.008 | 0.452 | 1.103 | 0.549 / 1.764 | 0.561 | **3.89x** |
| `prepared_indexed_point_x200` | **12.118** | 9.765 / 14.700 | 3.840 | 0.451 | 0.437 / 0.766 | 0.060 | **26.87x** |
| `prepared_point_x1000_in_tx` | **3.579** | 2.267 / 5.200 | 1.656 | 0.313 | 0.299 / 0.473 | 0.017 | **11.43x** |
| `table_scan_count` | **0.166** | 0.107 / 0.295 | 0.171 | 0.051 | 0.050 / 0.108 | 0.004 | **3.25x** |
| `indexed_range_between` | **0.178** | 0.146 / 0.189 | 0.005 | 0.037 | 0.037 / 0.098 | 0.017 | **4.81x** |
| `inner_join_indexed` | **0.064** | 0.061 / 0.106 | 0.023 | 0.003 | 0.003 / 0.003 | 0.000 | **21.33x** |
| `aggregate_group_by` | **0.343** | 0.317 / 0.362 | 0.028 | 0.362 | 0.360 / 0.377 | 0.007 | **`0.95x`** |
| `create_index_2000` | **5.388** | 4.801 / 7.092 | 0.707 | 0.870 | 0.489 / 1.645 | 0.505 | **6.19x** |
| `vacuum_after_50pct_delete` | **4.297** | 4.084 / 8.412 | 0.980 | 0.854 | 0.660 / 1.403 | 0.116 | **5.03x** |
| `wal_checkpoint_truncate` | **2.245** | 1.851 / 5.039 | 1.147 | 0.740 | 0.604 / 1.624 | 0.333 | **3.03x** |

> **Regression Note:** Compared to `v0.7.0`, `v0.8.0` shows higher latency on autocommit WAL point reads (`prepared_indexed_point_x200` `19.044 ms` / `49.98x` in Suite B, `12.118 ms` / `26.87x` in Suite C) and `prepared_insert_2000_0idx` (`9.446 ms` / `3.86x` in Suite A, `7.613 ms` / `6.17x` in Suite B) due to per-open/per-statement sidecar lock and directory-sync durability hardening.

---

## 4. Query Engine Microbenchmarks (`n5_3_query_bench --release`)

`page_size = 4096`, `rows = 2000`, `warmup = 3`, `measured = 11`:

| Workload | Med ms | Min ms | Max ms | IQR ms | Verification |
|---|---:|---:|---:|---:|---|
| `1_compound_prefix_range_tbl` | 0.141 | 0.126 | 0.163 | 0.013 | `rows=40 sum=44480` |
| `2_covering_index_scan` | 0.071 | 0.067 | 0.085 | 0.007 | `rows=40 sum=44480` |
| `3a_order_by_index_asc` | 0.093 | 0.088 | 0.098 | 0.007 | `rows=100 sum_b=9100` |
| `3b_order_by_index_desc` | 0.067 | 0.051 | 0.093 | 0.021 | `rows=100 sum_b=9100` |
| `4_topn_order_by_limit_10` | 0.531 | 0.476 | 0.599 | 0.055 | `rows=10 sum_val=9975.0` |
| `5_hash_join_2000x2000_inner` | 1.769 | 1.536 | 1.870 | 0.040 | `cnt=1615 sum=1610619.0` |
| `6a_left_join_indexed_2000` | 1.758 | 1.339 | 2.384 | 0.775 | `cnt=2000 sum=808543.5` |
| `6b_left_join_hash_2000` | 1.413 | 1.323 | 1.896 | 0.129 | `cnt=2000 sum=808543.5` |

Post-benchmark `PRAGMA integrity_check`: `ok`.

---

## 5. TPC-H Analytical Benchmark (`tpch_bench --scale 0.01 --mode wal --verify-sqlite`)

Dataset (`SF = 0.0100`): `region=5`, `nation=25`, `supplier=100`, `part=2000`, `partsupp=8000`, `customer=1500`, `orders=15000`, `lineitem=60327`.

### 5.1 Unlimited `work_mem` (`--iters 3`, +1 warmup, `Load + Index = 1874.1 ms`)

| Query | Rows | Median ms | Spill Files | sqlite3 ms | Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q1 | 3 | 63.84 | 0 | 159.91 | 0.40x |
| Q3 | 10 | 235.15 | 0 | 28.42 | 8.27x |
| Q4 | 5 | 16.18 | 0 | 16.40 | 0.99x |
| Q5 | 5 | 121.98 | 0 | 22.20 | 5.50x |
| Q6 | 1 | 61.50 | 0 | 30.28 | 2.03x |
| Q10 | 20 | 184.55 | 0 | 16.63 | 11.10x |
| Q12 | 2 | 87.37 | 0 | 32.52 | 2.69x |
| Q14 | 1 | 9.66 | 0 | 15.91 | 0.61x |
| Q18 | 2 | 210.45 | 0 | 24.52 | 8.58x |
| Q19 | 1 | 77.60 | 0 | 23.03 | 3.37x |

Post-benchmark `PRAGMA integrity_check`: `ok`.

### 5.2 Bounded `work_mem = 65536 B` (`--iters 1`, +1 warmup, `Load + Index = 2003.6 ms`)

| Query | Rows | Median ms | Spill Files | sqlite3 ms | Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q1 | 3 | 37.87 | 0 | 159.71 | 0.24x |
| Q3 | 10 | 2477.95 | 4766 | 50.27 | 49.29x |
| Q4 | 5 | 29.44 | 0 | 18.50 | 1.59x |
| Q5 | 5 | 161.18 | 32 | 22.50 | 7.16x |
| Q6 | 1 | 58.29 | 0 | 30.67 | 1.90x |
| Q10 | 20 | 403.01 | 235 | 22.28 | 18.09x |
| Q12 | 2 | 314.10 | 457 | 37.22 | 8.44x |
| Q14 | 1 | 73.85 | 157 | 15.85 | 4.66x |
| Q18 | 2 | 2229.27 | 4382 | 27.05 | 82.41x |
| Q19 | 1 | 148.43 | 160 | 29.51 | 5.03x |

Post-benchmark `PRAGMA integrity_check`: `ok`.

> **Analytical Notes:** Common-conjunct `OR` factoring (`(A AND B1) OR (A AND B2) -> A AND (B1 OR B2)`) unlocked `HashJoin` for `Q19` (`3.37x`), and pushing outer-scope equality bounds into `IndexRangeScan`/`RowidScan` brought correlated `EXISTS` in `Q4` to `0.99x` (`16.18 ms` vs. `16.40 ms` in `sqlite3` CLI). Remaining multi-x gaps on `Q3` (`8.27x`), `Q10` (`11.10x`), and `Q18` (`8.58x`) in unlimited mode (and `49.3x`/`82.4x` under `64 KiB` spill) reflect owned `Value` tuple cloning in multi-way `HashJoin`/`GroupBy` and aggressive temp-file partitioning under `64 KiB`.
