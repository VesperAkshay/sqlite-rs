# N3.3 Write-Path Profiling & Immutable Baseline (`0.3.0-dev`)

Recorded at baseline commit `780acd5` (plus N3.3 measurement instrumentation only; zero engine write-path optimizations applied).

## Commands & Environment

- **Host:** `windows`, `x86_64`, `10` CPUs (`Intel64 Family 6 Model 191 Stepping 2, GenuineIntel`)
- **Configuration:** `4096`-byte pages, `PRAGMA journal_mode = DELETE`, `PRAGMA synchronous = FULL`, `warmup = 2`, `measured = 7`, fresh database directory per run
- **Reference C engine:** SQLite `3.55.0` compiled from `upstream/sqlite-build/sqlite3.c` via `gcc -O2 -Wall -Wextra -Iupstream/sqlite-build` ([`sqlite_c_bench.c`](sqlite_c_bench.c))

Executed back-to-back in release mode on the same host session:

```sh
cargo run --locked --release --offline -p sqlite-core --example profile_insert
cargo run --locked --release --offline -p sqlite-core --features write-profile --example profile_insert
gcc -O2 -Wall -Wextra -Iupstream/sqlite-build benchmarks/sqlite_c_bench.c upstream/sqlite-build/sqlite3.c -o sqlite_c_bench.exe
./sqlite_c_bench.exe
cargo run --locked --release --offline -p sqlite-core --example bench_suite
```

> **Primary Baseline Rule:** Uninstrumented `--release` timings (`default` features) are the official performance baseline. The opt-in `write-profile` Cargo feature adds zero runtime or ABI cost when disabled and exhibits measured instrumentation overhead of `+3.7%` to `+19.9%` on 2,000-row inserts (`-4.6%` to `-4.7%` within host variance on 500-row indexed UPDATE/DELETE).

## Table 1: End-to-End Scaling & Phase Breakdown

### 1A. Uninstrumented `sqlite-rs` vs. SQLite `3.55.0` C API (`sqlite_c_bench.c`)

All values are **measured** medians across `7` runs (`warmup = 2`). Ratio column is **derived** (`sqlite-rs median / SQLite C median`; lower is better).

| Workload | `sqlite-rs` Median (ms) | `sqlite-rs` Min / P95 (ms) | SQLite `3.55.0` C Median (ms) | SQLite `3.55.0` C Min / P95 (ms) | Ratio (`rs / C`) |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` (ad-hoc, 2 idx) | 15.531 | 14.465 / 21.492 | 6.475 | 5.224 / 7.027 | **2.40x** |
| `prepared_batch_insert_2000` (2 idx) | 10.111 | 9.138 / 12.634 | 4.224 | 3.892 / 5.033 | **2.39x** |
| `prepared_insert_2000_0idx` (0 idx) | 4.569 | 3.944 / 5.108 | 2.935 | 2.587 / 3.620 | **1.56x** |
| `prepared_insert_2000_1idx` (1 idx) | 7.644 | 6.146 / 9.455 | 3.596 | 3.250 / 4.587 | **2.13x** |
| `prepared_insert_2000_2idx` (2 idx) | 12.683 | 9.293 / 14.119 | 3.845 | 3.490 / 4.207 | **3.30x** |
| `prepared_update_500_indexed` (`WHERE id <= 500`, 2 idx) | 34.247 | 29.865 / 44.777 | 2.116 | 1.887 / 2.545 | **16.18x** |
| `prepared_delete_500_indexed` (`WHERE id <= 500`, 2 idx) | 29.290 | 26.730 / 36.767 | 2.739 | 2.070 / 2.927 | **10.69x** |

**Index Scaling Delta (uninstrumented, derived):**
- `sqlite-rs`: `0 -> 1 idx` adds `+3.075 ms` (`+67.3%`); `0 -> 2 idx` adds `+8.114 ms` (`+177.6%`, using `prepared_insert_2000_2idx`).
- SQLite `3.55.0` C API: `0 -> 1 idx` adds `+0.661 ms` (`+22.5%`); `0 -> 2 idx` adds `+0.910 ms` (`+31.0%`).

### 1B. Instrumented Phase Breakdown (`--features write-profile`)

- **Measured** timers: `SQL FE` (deduplicated: `prepare + bind + reset` when prepared, or `parse + plan` when ad-hoc), `Row Prep / Pre-Mut Scan`, `Record Encode` (`append_record_into`), `Pager Undo Copy` (`record_undo_if_needed`), `Commit` (`WriteTransaction::commit_inner`), and inclusive `table_btree_total` / `index_btree_total`.
- **Derived** exclusive metrics: `Table B-tree (excl) = table_btree_total - record_encode_table - undo_in_table`; `Index B-tree (excl) = index_btree_total - record_encode_index - undo_in_index`; `Unattributed` = loop/dispatch/borrow/drop overhead outside named timers.

| Workload | Prof Wall (ms) | Over Uninst | SQL FE (ms / %) | Row Prep (ms / %) | Record Enc (ms / %) | Table B-tree excl (ms / %) | Index B-tree excl (ms / %) | Undo Copy + Recycle (ms / %) | Commit (ms / %) | Unattr (ms / %) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 17.901 | +15.3% | 4.689 (26.2%) | 0.793 (4.4%) | 0.414 (2.3%) | 1.556 (8.7%) | 5.558 (31.1%) | 0.909 (5.1%) | 2.267 (12.7%) | 1.715 (9.6%) |
| `prepared_batch_insert_2000` | 12.123 | +19.9% | 0.460 (3.8%) | 0.692 (5.7%) | 0.404 (3.3%) | 1.398 (11.5%) | 5.123 (42.3%) | 0.806 (6.6%) | 1.926 (15.9%) | 1.315 (10.8%) |
| `prepared_insert_2000_0idx` | 4.917 | +7.6% | 0.451 (9.2%) | 0.379 (7.7%) | 0.141 (2.9%) | 1.392 (28.3%) | 0.000 (0.0%) | 0.342 (7.0%) | 1.300 (26.4%) | 0.914 (18.6%) |
| `prepared_insert_2000_1idx` | 9.112 | +19.2% | 0.499 (5.5%) | 0.621 (6.8%) | 0.326 (3.6%) | 1.611 (17.7%) | 2.630 (28.9%) | 0.633 (6.9%) | 1.551 (17.0%) | 1.241 (13.6%) |
| `prepared_insert_2000_2idx` | 13.154 | +3.7% | 0.499 (3.8%) | 0.804 (6.1%) | 0.479 (3.6%) | 1.582 (12.0%) | 5.614 (42.7%) | 1.003 (7.6%) | 1.644 (12.5%) | 1.530 (11.6%) |
| `prepared_update_500_indexed` | 32.656 | -4.6% | 0.083 (0.3%) | 1.703 (5.2%) | 0.087 (0.3%) | 2.888 (8.8%) | **24.614 (75.4%)** | 0.055 (0.2%) | 2.686 (8.2%) | 0.541 (1.7%) |
| `prepared_delete_500_indexed` | 27.916 | -4.7% | 0.072 (0.3%) | 1.051 (3.8%) | 0.000 (0.0%) | 1.725 (6.2%) | **22.908 (82.1%)** | 0.062 (0.2%) | 1.770 (6.3%) | 0.328 (1.2%) |

### 1C. `bench_suite` Reference Check (`sqlite-core/examples/bench_suite.rs`)

Current run output on the same host (note host load variance vs `baseline-v0.2.0.md`):
- `batch_insert_2000`: `34.692 ms` median / `48.780 ms` P95 (`SQLite CLI .timer on` reported `3.069 ms`)
- `prepared_batch_insert_2000`: `23.956 ms` median / `27.273 ms` P95
- `prepared_indexed_point_x200`: `50.286 ms` median / `55.632 ms` P95
- `table_scan_count`: `0.693 ms` (`decoded=3332, owned_allocs=0`)
- `aggregate_group_by`: `0.774 ms` (`0.70x` vs SQLite CLI `1.098 ms`, `decoded=6025, owned_allocs=0`)

> **Benchmark Harness Audit (`bench_suite.rs`):** `run_sqlite_timers` in `crates/sqlite-core/examples/bench_suite.rs:417-421` extracts only `.last()` from SQLite CLI `.timer on` output (`if let Some(&last) = times.last()`), which captured only the final `COMMIT;` statement timer (~1 ms) while discarding the preceding `2,000` `INSERT` timers. In addition, `bench_suite.rs` drives SQLite via an ad-hoc CLI script rather than prepared C API bindings. [`sqlite_c_bench.c`](sqlite_c_bench.c) resolves both asymmetries for N3.3+ write comparisons (`bench_suite.rs` itself was left unmodified per N3.3 guardrails).

---

## Table 2: Commit, B-tree Split/Decode & Undo Telemetry (`--features write-profile`)

| Workload | `table_splits` | `index_splits` | `index_cmps` | `index_dec_allocs` | `undo_copies` | `undo_bytes` | `dirty_pages` | `db_write_calls` | `contig_runs` | `j_bytes` | `j_syncs` | `db_syncs` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 20 | 22 | 36,995 | 6,182 | 6,081 | 24,907,776 | 49 | 49 | 1 | 17,440 | 2 | 1 |
| `prepared_batch_insert_2000` | 20 | 22 | 36,995 | 6,182 | 6,081 | 24,907,776 | 49 | 49 | 1 | 17,440 | 2 | 1 |
| `prepared_insert_2000_0idx` | 20 | 0 | 0 | 0 | 2,039 | 8,351,744 | 23 | 23 | 1 | 9,232 | 2 | 1 |
| `prepared_insert_2000_1idx` | 20 | 7 | 19,110 | 2,469 | 4,052 | 16,596,992 | 32 | 32 | 1 | 13,336 | 2 | 1 |
| `prepared_insert_2000_2idx` | 20 | 22 | 36,995 | 6,182 | 6,081 | 24,907,776 | 49 | 49 | 1 | 17,440 | 2 | 1 |
| `prepared_update_500_indexed` | 0 | 4 | 14,653 | **141,756** | 22 | 90,112 | 26 | 26 | 5 | 91,312 | 2 | 1 |
| `prepared_delete_500_indexed` | 0 | 0 | 3,540 | **140,738** | 23 | 94,208 | 23 | 23 | 3 | 95,416 | 2 | 1 |

**Commit Sub-Phase Timing Breakdown (ms):**

| Workload | `commit_total` | `lock` | `j_write` | `j_sync1` | `j_sync2` | `db_alloc` | `db_write` | `db_sync` | `j_rm_unlock` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `prepared_insert_2000_0idx` | 1.300 | 0.035 | 0.453 | 0.117 | 0.073 | 0.127 | 0.073 | 0.108 | 0.306 |
| `prepared_insert_2000_1idx` | 1.551 | 0.042 | 0.457 | 0.262 | 0.116 | 0.143 | 0.093 | 0.131 | 0.298 |
| `prepared_insert_2000_2idx` | 1.644 | 0.055 | 0.588 | 0.143 | 0.075 | 0.218 | 0.145 | 0.137 | 0.273 |
| `prepared_update_500_indexed` | 2.686 | 0.045 | 1.411 | 0.376 | 0.175 | 0.032 | 0.073 | 0.200 | 0.364 |
| `prepared_delete_500_indexed` | 1.770 | 0.044 | 0.658 | 0.226 | 0.218 | 0.000 | 0.072 | 0.160 | 0.383 |

---

## Table 3: Evidence-Based Optimization Ranking (for Milestones N3.4 & N3.5)

| Rank | Target Component & Code Path | Observed Bottleneck Evidence | Estimated Recoverable Budget | Proposed Milestone |
|---:|---|---|---:|---|
| **1** | **Index B-tree leaf rewrite & `decode_record` elimination** (`sqlite-types/src/btree/index_mutate.rs`: `extract_leaf_index_cells` / `decode_staged_index_body`) | **42.7%** (`5.614 ms`, `6,182 dec_allocs`) of 2-idx inserts, **75.4%** (`24.614 ms`, **`141,756 dec_allocs`**) of indexed 500-row UPDATE, and **82.1%** (`22.908 ms`, **`140,738 dec_allocs`**) of indexed 500-row DELETE. Rewrites decode every existing cell payload into owned `Vec<Value>` rather than preserving raw cell slices. | `~4–22 ms` per workload (`40%–80%` of write CPU) | **N3.4** |
| **2** | **Index B-tree zero-alloc key compare & leaf split/repack** (`sqlite-types/src/btree/index_mutate.rs`: `probe_local_index_cell`, `write_or_split_index_leaf`) | Adding 2 secondary indexes scales `sqlite-rs` by `+8.11 ms` vs `+0.91 ms` in SQLite C (`36,995` comparisons, `22` splits). Direct cell-slice comparison without fallback decoding removes per-probe overhead and split churn. | `~2–4 ms` on 2-idx inserts | **N3.4** |
| **3** | **Pager statement-loop undo deduplication** (`sqlite-pager/src/pager.rs`: `PagerBatchWorkspace::record_undo_if_needed`) | Row-at-a-time prepared inserts trigger `2,000` `execute_mutations` batches -> **`6,081` 4KB page copies (`24.91 MB` copied)** for only `49` dirty pages (`124x` copy amplification, `1.003 ms` copy+recycle on 2-idx; `0.342 ms` on 0-idx). Compare `update_500` (`1` statement batch -> `22` undo copies, `0.017 ms`). | `~0.3–0.9 ms` (`~99%` of undo memcpy in tx loops) | **N3.4 / N3.5** |
| **4** | **Table B-tree rightmost-append + indexed PK seek in `UPDATE`/`DELETE`** (`sqlite-types/src/btree/mutate.rs`, `sqlite-core/src/execution/executor.rs`) | Table B-tree (`1.392–2.888 ms`), Row Prep (`0.379–1.703 ms`, where `execute_update`/`execute_delete` call full-table `tx.read_table`), and per-statement dispatch overhead dominate `0idx` (`2.685 ms` / `54.6%`) and scale $O(N)$ with table size on point updates/deletes. | `~0.8–2.0 ms` (larger on big tables) | **N3.4** |
| **5** | **Commit page-run coalescing & buffered journal writes** (`sqlite-pager/src/pager.rs`: `flush_inner`; `sqlite-core/src/transaction.rs`: `commit_inner`) | Commit Phase 1–4 takes `1.300–2.686 ms` (`26.4%` of `0idx`). All `23–49` dirty insert pages form **`1` contiguous run** (`contig_runs=1`), yet `flush_inner` issues `23–49` individual `write_page()` calls (`db_write_calls`), plus unbuffered journal record appends. | `~0.3–0.8 ms` | **N3.5** |
| **—** | **_Explicitly Deprioritized:_ Record encoding (`append_record_into`)** (`sqlite-types/src/record.rs`) | Measured at only **`0.141–0.479 ms` (`2.3%–3.6%`)** across `2,000–6,000` calls. Not a meaningful bottleneck until Ranks 1–4 are addressed. | `< 0.3 ms` | Deferred |
