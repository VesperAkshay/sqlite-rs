# Benchmarks

Reproducible performance suite comparing `sqlite-rs` against the SQLite 3.54.1 reference engine across writes, prepared statements, sequential scans, indexed lookups, joins, and aggregations under equivalent `DELETE` journal + `synchronous = FULL` durability semantics.

See the [v0.12.0 Windows baseline](baseline-v0.12.0.md) for six paired WAL + NORMAL rounds against v0.11.0 with no callbacks registered.

See the [v0.11.0 Windows baseline](baseline-v0.11.0.md) for paired v0.10.0 and v0.11.0 measurements against SQLite 3.54.1, lending reads, exclusive locking and the synthetic TPC-H subset.

## Running the suite

Ensure a `sqlite3` reference binary is available (`upstream/sqlite-build/sqlite3.exe` on Windows, `SQLITE3_BIN`, or `sqlite3` on `PATH`), then run:

```sh
cargo run --locked --release -p sqlite-rs-core --example bench_suite
```

The harness executes warmup iterations, measures repeated trials to compute **median** and **p95** latency, **throughput (ops/sec)**, page/cache counters (`ExecutionStats`), cumulative journal writes/syncs and DB page flushes (`TransactionIoStats`), and deltas against stored `v0.1.0` baselines (plus Milestone N1 `PreparedStatement` comparisons against ad-hoc execution).

## Methodology & caveats

- **Synthetic datasets:** `bench_suite`, `scorecard_v040`, and `n5_3_query_bench` use synthetic `2000`-row tables/indexes (`4096`-byte pages, `25` categories, `ANALYZE` statistics populated), and `tpch_bench` uses a synthetic `SF=0.01` generator rather than official TPC-H `dbgen` output.
- **`sqlite-rs` timing**: Measured around in-process `Database::execute`, `Database::execute_prepared`, `Database::query_with_stats`, and `Database::query_prepared_with_stats` calls (`QueryResult` construction in memory).
- **Reference SQLite timing**: `bench_suite` (and `tpch_bench --verify-sqlite`) invokes a `sqlite3` CLI subprocess (`3.55.0` or `3.54.1` depending on the host/baseline) using `.timer on` (`Run Time: real ...`) under explicit `PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL;` on the same schema, dataset, and queries. For result-returning queries, `.timer on` includes SQLite shell row formatting to piped stdout, whereas `sqlite_c_bench.c` in `scorecard_v040` measures the in-process C API directly.
- **Historical baselines**: [`baseline-v0.1.0.md`](baseline-v0.1.0.md) through [`baseline-v0.7.0.md`](baseline-v0.7.0.md) are immutable archives; `baseline-v0.8.0.md` reflects the Windows `x86_64` N8.4 release-gate run (not re-run on a quiet Windows host during Linux cleanup).
- **Baselines**:
  - [v0.2.0 release baseline](baseline-v0.2.0.md)
  - [v0.1.0 Milestone K baseline](baseline-v0.1.0.md)
  - [Milestone L optimization baseline](baseline-milestone-l.md)
  - [Milestone M release baseline](baseline-milestone-m.md)

- [N3.3 Write-Path Profiling & Immutable Baseline (`0.3.0-dev`)](baseline-n3.3-write-path.md) — opt-in `write-profile` phase breakdown, 0/1/2 secondary-index insert scaling, indexed update/delete profiling, and C API comparison against SQLite 3.55.0 (`sqlite_c_bench.c`).
- [N3.4-A Write-Path Benchmark Archive (`0.3.0-dev`)](n3.4a-index-raw-cells.md) — zero-decode-allocation raw-cell secondary-index mutation deltas against N3.3 and SQLite 3.55.0 C API (`index_dec_allocs = 0`, `repack_allocs`/`repack_bytes` telemetry).
- [N3.4-B Write-Path Benchmark Archive (`0.3.0-dev`)](n3.4b-statement-undo.md) — statement-level intra-transaction undo copy reduction (`PatchRanges` + `undo_arena`), dropping 2-index insert undo copies by `97.9%` (`6,081 -> 126`, `24.91 MB -> 0.52 MB` + `0.11 MB` patch arena).
- [N3.5-A Write-Path Benchmark Archive (`0.3.0-dev`)](n3.5a-table-append-seek.md) — rightmost-leaf table append hint, right-biased `balance_quick` splits (`DBPages 23 -> 13`, `0idx` at `1.22x` vs C), PK/index `UPDATE`/`DELETE` access paths, untouched-index skips, and in-place table leaf mutations (`UPDATE` `41.4%` faster to `2.25x` vs C; `DELETE` `29.5%` faster to `2.08x` vs C).
- [N3.5-B Write-Path Benchmark Archive (`0.3.0-dev`)](n3.5b-commit-coalescing.md) — contiguous dirty-page commit coalescing (`commit_write_calls` `39 -> 1`, `0idx` at `1.13x` vs C), chunked 256 KiB rollback-journal pre-image appends (`journal_append_calls` `20 -> 1` on `DELETE`), growth-safe Page 1 validation, and `FaultOp::StoreWriteContiguous` 4-outcome crash/partial-write parity.
- [v0.3.0 Release Candidate Scorecard (`0.3.0-dev` / N3.6)](baseline-v0.3.0.md) — expanded 15-workload apples-to-apples SQLite `3.55.0` C API scorecard (`warmup=3`, `measured=11`, Median/Min/Max/IQR/Ratio), autocommit vs. in-tx point lookup isolation, `create_index_2000` & `vacuum_after_50pct_delete` state verification, and cumulative N3.3–N3.6 progression.
- [N4.1 In-Place Borrowed Binary-Search Index Cursor (`0.4.0-dev`)](n4.1-index-seek-cursor.md) — `IndexSeekComparator` + `BtreePageView` binary-search index cursor cutting `prepared_point_x1000_in_tx` from `35.387 ms` (`86.52x`) to `2.240 ms` (`5.71x` vs C), eliminating `256,434` non-matching record decodes (`0` non-matching payload copies), and 4-tier T1–T4 attribution.
- [v0.4.0 Release Candidate Dual-Mode Scorecard (`0.4.0-dev` / N4.5)](baseline-v0.4.0.md) — dual-mode (`DELETE + FULL`, `WAL + NORMAL`, `WAL + FULL`) apples-to-apples SQLite `3.55.0` C API scorecard (`warmup=3`, `measured=11`, Median/Min/Max/IQR/Ratio), `wal_checkpoint(TRUNCATE)`, `write-profile` telemetry, and `v0.3.0 -> v0.4.0` progression (`prepared_point_x1000_in_tx` `35.387 ms` / `86.52x` -> `1.684 ms` / `5.00x`).
- [N5.1-A WAL Persistent Handle & Telemetry (`0.5.0-dev`)](n5.1-wal-perf.md) — persistent `FileWalStore` handle, unified `inspect_header`, zero-reopen `read_frame_payload_into`, `+4.0 ms` write-gap stage breakdown, and Suite A/B/C deltas vs. `v0.4.0` and SQLite `3.55.0` C (`wal_open_calls = 0`, `prepared_insert_2000_0idx` `6.081 -> 1.380 ms` `4.41x`, `wal_checkpoint_truncate` `8.338 -> 1.920 ms` `4.34x`).
- [N5.3 Query Engine Optimization & Execution (`0.5.0-dev`)](n5.3-query-engine.md) — streaming index/rowid scans, `IS NULL` & `IN (...)` seeks, collation-aware sort & Top-N `LIMIT`, `HashJoin`, zero-alloc `IndexNestedLoopJoin`, `table_scan_count` single-column fast path (`0.150 ms` `DELETE`, `0.115 ms` `WAL`), `inner_join_indexed` (`0.029 ms` `DELETE`, `0.85x` of C), and `n5_3_query_bench` results.
- [v0.5.0 Release Candidate Dual-Mode Scorecard (`0.5.0-dev` / N5.6)](baseline-v0.5.0.md) — full `v0.5.0` dual-mode (`DELETE + FULL`, `WAL + NORMAL`, `WAL + FULL`) apples-to-apples SQLite `3.55.0` C API scorecard (`warmup=3`, `measured=11`, Median/Min/Max/IQR/Ratio), `n5_3_query_bench`, `write-profile` WAL telemetry, and `v0.4.0 -> v0.5.0` progression (`inner_join_indexed` `0.66x` of C, `aggregate_group_by` `0.60x` of C, `wal_checkpoint_truncate` `8.440 -> 1.026 ms`).
- [v0.6.0 Release Candidate Dual-Mode Scorecard (`0.6.0-dev` / N6.4)](baseline-v0.6.0.md) — `v0.6.0` dual-mode (`DELETE + FULL`, `WAL + NORMAL`, `WAL + FULL`) apples-to-apples SQLite `3.54.1` C API scorecard, `n5_3_query_bench` (`6a_left_join_indexed_2000` `3.637 -> 1.291 ms`), `write-profile` WAL telemetry (`UndoCopy` `14 -> 6` on indexed `UPDATE`), and `v0.5.0 -> v0.6.0` progression.
- [v0.7.0 Release Candidate Dual-Mode Scorecard (`0.7.0-dev` / N7.3)](baseline-v0.7.0.md) — `v0.7.0` dual-mode (`DELETE + FULL`, `WAL + NORMAL`, `WAL + FULL`) apples-to-apples SQLite `3.54.1` C API scorecard, `n5_3_query_bench` (`2_covering_index_scan` `0.084 -> 0.051 ms`, `3b_order_by_index_desc` `0.106 -> 0.063 ms`), and `write-profile` WAL telemetry (`UndoCopy`/`PatchOp`/`WBytes` identical to `v0.6.0`).
- [v0.8.0 Release Candidate Verification & Benchmark Baseline (`0.8.0-dev` / N8.4)](baseline-v0.8.0.md) — `v0.8.0` verification gates (`sqltest_runner` 8/8, `150,000`-step Stage 2 differential campaign, `4,648`-case CLI `--fault-sweep --fault-sweep-io`, `fault_exhaustive` 7/7), `scorecard_v040`, `n5_3_query_bench`, and `tpch_bench` `SF=0.01` (`unlimited` and `65536 B` spill).
