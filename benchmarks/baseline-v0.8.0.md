# Release Candidate `v0.8.0` (`0.8.0-dev` / N8.4) Verification & Benchmark Baseline

Date: `2026-12-18`

Recorded for Milestone N8.4 release-validation across differential simulation, exhaustive crash/I/O fault sweeps, `DELETE` + `synchronous = FULL` write/read scorecard (`scorecard_v040`), N5.3 query-engine microbenchmarks (`n5_3_query_bench`), and TPC-H `SF=0.01` analytical benchmarks (`tpch_bench`, unlimited and `64 KiB` `--work-mem` spill) using `4096`-byte pages and `sqlite3` `3.54.1` oracle verification.

> **Status Note (N8.4 Release Gate):** Measured on `0.8.0-dev` after all N8.1–N8.4 changes (`WITHOUT ROWID`, `auto_vacuum = FULL | INCREMENTAL`, `PRAGMA incremental_vacuum`, `ALTER TABLE DROP COLUMN`, `VACUUM INTO`, external spill-to-disk operators, TPC-H `SF=0.01` suite, and N8.4 differential/fault-sweep fixes). Earlier archives ([`baseline-v0.1.0.md`](baseline-v0.1.0.md) through [`baseline-v0.7.0.md`](baseline-v0.7.0.md)) remain strictly unmodified byte-for-byte.

---

## 1. Environment & Build Configuration

- **OS:** Microsoft Windows NT (`x86_64`)
- **Rust build flags:** `--locked --offline --release` (`Cargo.toml`: `lto = "thin"`, `codegen-units = 1`, `panic = "abort"`)
- **Reference C SQLite:** `3.54.1 2026-10-16 14:45:20 555e07ef33f69a0957d24d8e555b702464a131d6f1607f4c3c1e4551e8e6alt1 (64-bit)` (installed via MSYS2 UCRT64 `C:\msys64\ucrt64\bin`).
- **Sampling protocol (`scorecard_v040` / `n5_3_query_bench`):** `warmup = 3`, `measured = 11` per workload. From the sorted `11`-sample array: `Min = s[0]`, `Q1 = s[2]`, `Median = s[5]`, `Q3 = s[8]`, `Max = s[10]`, `IQR = Q3 - Q1`.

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

## 3. Release Scorecard (`scorecard_v040 --release`, `DELETE` + `synchronous = FULL`)

`page_size = 4096`, `mode = uninstrumented`, `warmup = 3`, `measured = 11`:

| Workload | Median ms | Min ms | Max ms | IQR ms | Q1 ms | Q3 ms | DBPages | JBytes | Verification |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `batch_insert_2000` | 54.153 | 35.479 | 82.844 | 21.805 | 48.490 | 70.295 | 39 | 17440 | `rows=2000 integrity=ok` |
| `prepared_batch_insert_2000` | 36.493 | 28.190 | 52.398 | 12.469 | 31.001 | 43.470 | 39 | 17440 | `rows=2000 integrity=ok` |
| `prepared_insert_2000_0idx` | 13.489 | 9.513 | 34.244 | 7.499 | 11.516 | 19.015 | 13 | 9232 | `rows=2000 integrity=ok` |
| `prepared_insert_2000_1idx` | 18.367 | 13.208 | 28.571 | 4.977 | 16.739 | 21.716 | 22 | 13336 | `rows=2000 integrity=ok` |
| `prepared_insert_2000_2idx` | 24.387 | 18.123 | 35.845 | 4.367 | 22.848 | 27.215 | 39 | 17440 | `rows=2000 integrity=ok` |
| `prepared_update_500_indexed` | 11.542 | 9.005 | 15.944 | 4.666 | 9.201 | 13.867 | 17 | 58480 | `rows=2000 sum_score=1499000 integrity=ok` |
| `prepared_delete_500_indexed` | 9.805 | 7.356 | 13.732 | 4.415 | 8.380 | 12.795 | 20 | 83104 | `rows=1500 sum_score=747750 integrity=ok` |
| `prepared_indexed_point_x200` | 14.785 | 10.485 | 15.970 | 2.231 | 12.877 | 15.109 | 0 | 0 | `rows=400 sum_id=397800 sum_k=184600` |
| `prepared_point_x1000_in_tx` | 4.288 | 3.785 | 5.008 | 0.530 | 4.111 | 4.642 | 0 | 0 | `rows=2000 sum_id=2001000 sum_k=999000` |
| `table_scan_count` | 0.225 | 0.211 | 0.304 | 0.031 | 0.218 | 0.249 | 0 | 0 | `cnt=1332 sum_val=665334.0` |
| `indexed_range_between` | 0.286 | 0.263 | 0.330 | 0.014 | 0.278 | 0.292 | 0 | 0 | `rows=602 sum_id=599300 sum_k=331100` |
| `inner_join_indexed` | 0.064 | 0.058 | 0.194 | 0.027 | 0.061 | 0.089 | 0 | 0 | `cnt=80` |
| `aggregate_group_by` | 0.687 | 0.555 | 1.549 | 0.151 | 0.622 | 0.772 | 0 | 0 | `groups=25 sum_cnt=2000 sum_val=748500.0 sum_avg=9356.250` |
| `create_index_2000` | 11.373 | 9.825 | 17.254 | 1.019 | 10.980 | 11.999 | 10 | 5128 | `idx=ok lookup=(50,49200,37400) integrity=ok` |
| `vacuum_after_50pct_delete` | 15.394 | 12.356 | 31.860 | 4.838 | 14.269 | 19.107 | 23 | 165184 | `freelist=13->0 pages=40->23 rows=1000 integrity=ok` |

---

## 4. Query Engine Microbenchmarks (`n5_3_query_bench --release`)

`page_size = 4096`, `rows = 2000`, `warmup = 3`, `measured = 11`:

| Workload | Med ms | Min ms | Max ms | IQR ms | Verification |
|---|---:|---:|---:|---:|---|
| `1_compound_prefix_range_tbl` | 0.128 | 0.110 | 0.139 | 0.023 | `rows=40 sum=44480` |
| `2_covering_index_scan` | 0.052 | 0.046 | 0.058 | 0.006 | `rows=40 sum=44480` |
| `3a_order_by_index_asc` | 0.062 | 0.061 | 0.069 | 0.002 | `rows=100 sum_b=9100` |
| `3b_order_by_index_desc` | 0.064 | 0.061 | 0.082 | 0.008 | `rows=100 sum_b=9100` |
| `4_topn_order_by_limit_10` | 0.371 | 0.336 | 0.457 | 0.041 | `rows=10 sum_val=9975.0` |
| `5_hash_join_2000x2000_inner` | 1.645 | 1.422 | 2.544 | 0.890 | `cnt=1615 sum=1610619.0` |
| `6a_left_join_indexed_2000` | 1.457 | 1.400 | 2.366 | 0.774 | `cnt=2000 sum=808543.5` |
| `6b_left_join_hash_2000` | 1.488 | 1.290 | 2.268 | 0.891 | `cnt=2000 sum=808543.5` |

Post-benchmark `PRAGMA integrity_check`: `ok`.

---

## 5. TPC-H Analytical Benchmark (`tpch_bench --scale 0.01 --mode wal --verify-sqlite`)

Dataset (`SF = 0.0100`): `region=5`, `nation=25`, `supplier=100`, `part=2000`, `partsupp=8000`, `customer=1500`, `orders=15000`, `lineitem=60327`.

### 5.1 Unlimited `work_mem` (`--iters 3`, +1 warmup, `Load + Index = 1578.2 ms`)

| Query | Rows | Median ms | Spill Files | sqlite3 ms | Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q1 | 3 | 68.71 | 0 | 178.43 | 0.39x |
| Q3 | 10 | 338.27 | 0 | 38.98 | 8.68x |
| Q4 | 5 | 66643.30 | 0 | 22.42 | 2972.39x |
| Q5 | 5 | 154.09 | 0 | 22.71 | 6.79x |
| Q6 | 1 | 85.65 | 0 | 44.89 | 1.91x |
| Q10 | 20 | 232.23 | 0 | 30.29 | 7.67x |
| Q12 | 2 | 112.02 | 0 | 31.73 | 3.53x |
| Q14 | 1 | 8.62 | 0 | 13.80 | 0.62x |
| Q18 | 2 | 244.73 | 0 | 24.97 | 9.80x |
| Q19 | 1 | 200497.81 | 0 | 22.25 | 9010.45x |

Post-benchmark `PRAGMA integrity_check`: `ok`.

### 5.2 Bounded `work_mem = 65536 B` (`--iters 1`, +1 warmup, `Load + Index = 989.8 ms`)

| Query | Rows | Median ms | Spill Files | sqlite3 ms | Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q1 | 3 | 46.55 | 0 | 125.52 | 0.37x |
| Q3 | 10 | 1925.28 | 4766 | 31.18 | 61.75x |
| Q4 | 5 | 61507.25 | 0 | 21.87 | 2812.12x |
| Q5 | 5 | 125.17 | 32 | 19.14 | 6.54x |
| Q6 | 1 | 54.99 | 0 | 26.32 | 2.09x |
| Q10 | 20 | 390.64 | 235 | 20.89 | 18.70x |
| Q12 | 2 | 312.97 | 457 | 28.91 | 10.83x |
| Q14 | 1 | 72.25 | 157 | 15.87 | 4.55x |
| Q18 | 2 | 2303.22 | 4382 | 25.36 | 90.81x |
| Q19 | 1 | 146152.98 | 0 | 28.40 | 5147.03x |

Post-benchmark `PRAGMA integrity_check`: `ok`.
