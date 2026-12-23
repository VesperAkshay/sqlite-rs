# sqlite-rs v0.9.0 benchmarks

The [release engine](https://github.com/VesperAkshay/sqlite-rs/commit/f29abed292fa34e0c2576c21ffd0f9a78ec34b78) was measured on Windows x86-64 against SQLite 3.54.1. The [previous build](https://github.com/VesperAkshay/sqlite-rs/commit/8654dae8e2ce0f66542443c4ae4619cf5ac2936c) is Phase 3.2. Package names and versions changed after these measurements.

In a transaction, the engine needed 1.02–1.04 µs per prepared covering lookup. The same query in autocommit mode also pays for locking and snapshot validation. WAL autocommit point reads remain 7.65–8.09× the C API time. In DELETE mode they took 0.52× the C time.

## Method

Each of six rounds ran the two Rust binaries and the C harness in a different order. Each scorecard used three warmups and eleven measured samples per workload, 4,096-byte pages and 2,000 items. WAL autocheckpoint was 1,000 pages. Entries show the median of run medians in milliseconds. Brackets show the lowest and highest run medians. Speedup divides Phase 3.2 by v0.9.0. Rust/C divides v0.9.0 by SQLite. Ratios use the original run medians before rounding the displayed values. Very short C timings have limited precision.

The 16th workload, TRUNCATE checkpoint, applies only to WAL. The point test returns two rows per key. Each UPDATE or DELETE changes 500 rows in a single statement.

## DELETE + FULL

| Workload | Phase 3.2 ms | v0.9.0 ms [range] | C ms | Speedup | Rust/C |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 12.150 | 12.015 [11.548–12.398] | 5.533 | 1.01× | 2.17× |
| `prepared_batch_insert_2000` | 5.556 | 5.527 [5.164–5.833] | 3.279 | 1.01× | 1.69× |
| `prepared_insert_2000_0idx` | 2.646 | 2.530 [2.346–2.722] | 2.011 | 1.05× | 1.26× |
| `prepared_insert_2000_1idx` | 4.530 | 4.608 [4.349–4.976] | 2.620 | 0.98× | 1.76× |
| `prepared_insert_2000_2idx` | 5.652 | 5.579 [5.331–6.412] | 3.375 | 1.01× | 1.65× |
| `prepared_update_500_indexed` | 4.152 | 3.792 [3.713–4.225] | 1.873 | 1.09× | 2.03× |
| `prepared_delete_500_indexed` | 3.593 | 3.383 [3.329–3.494] | 1.926 | 1.06× | 1.76× |
| `prepared_indexed_point_x200` | 12.605 | 12.450 [11.867–13.214] | 23.782 | 1.01× | 0.52× |
| `prepared_point_x1000_in_tx` | 1.947 | 1.018 [0.888–1.234] | 0.410 | 1.91× | 2.48× |
| `table_scan_count` | 0.163 | 0.127 [0.118–0.272] | 0.153 | 1.28× | 0.82× |
| `indexed_range_between` | 0.141 | 0.123 [0.112–0.216] | 0.146 | 1.14× | 0.85× |
| `inner_join_indexed` | 0.060 | 0.054 [0.053–0.064] | 0.132 | 1.10× | 0.41× |
| `aggregate_group_by` | 0.229 | 0.236 [0.222–0.243] | 0.374 | 0.97× | 0.63× |
| `create_index_2000` | 3.945 | 3.764 [3.601–3.892] | 1.685 | 1.05× | 2.23× |
| `vacuum_after_50pct_delete` | 4.568 | 4.473 [4.135–5.051] | 1.859 | 1.02× | 2.41× |

## WAL + NORMAL

| Workload | Phase 3.2 ms | v0.9.0 ms [range] | C ms | Speedup | Rust/C |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 10.228 | 10.316 [9.796–11.436] | 4.028 | 0.99× | 2.56× |
| `prepared_batch_insert_2000` | 4.082 | 4.040 [3.970–4.386] | 1.984 | 1.01× | 2.04× |
| `prepared_insert_2000_0idx` | 1.417 | 1.436 [1.413–1.504] | 0.657 | 0.99× | 2.19× |
| `prepared_insert_2000_1idx` | 3.345 | 3.284 [3.206–3.534] | 1.306 | 1.02× | 2.51× |
| `prepared_insert_2000_2idx` | 4.209 | 4.242 [4.023–4.425] | 1.986 | 0.99× | 2.14× |
| `prepared_update_500_indexed` | 2.703 | 2.345 [2.301–2.431] | 0.403 | 1.15× | 5.82× |
| `prepared_delete_500_indexed` | 2.200 | 1.966 [1.934–2.076] | 0.376 | 1.12× | 5.23× |
| `prepared_indexed_point_x200` | 3.139 | 2.880 [2.805–2.989] | 0.377 | 1.09× | 7.65× |
| `prepared_point_x1000_in_tx` | 1.958 | 1.039 [0.964–1.138] | 0.301 | 1.88× | 3.45× |
| `table_scan_count` | 0.091 | 0.083 [0.078–0.094] | 0.051 | 1.11× | 1.62× |
| `indexed_range_between` | 0.105 | 0.080 [0.073–0.132] | 0.039 | 1.31× | 2.04× |
| `inner_join_indexed` | 0.020 | 0.017 [0.016–0.019] | 0.003 | 1.21× | 5.50× |
| `aggregate_group_by` | 0.217 | 0.186 [0.181–0.223] | 0.273 | 1.17× | 0.68× |
| `create_index_2000` | 2.659 | 2.607 [2.496–2.691] | 0.424 | 1.02× | 6.15× |
| `vacuum_after_50pct_delete` | 2.603 | 2.621 [2.560–2.768] | 0.513 | 0.99× | 5.11× |
| `wal_checkpoint_truncate` | 1.758 | 1.783 [1.557–1.980] | 0.724 | 0.99× | 2.46× |

## WAL + FULL

| Workload | Phase 3.2 ms | v0.9.0 ms [range] | C ms | Speedup | Rust/C |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 10.765 | 10.575 [10.241–10.909] | 4.119 | 1.02× | 2.57× |
| `prepared_batch_insert_2000` | 4.403 | 4.292 [4.114–4.352] | 2.112 | 1.03× | 2.03× |
| `prepared_insert_2000_0idx` | 1.621 | 1.586 [1.559–1.691] | 0.756 | 1.02× | 2.10× |
| `prepared_insert_2000_1idx` | 3.579 | 3.501 [3.398–4.211] | 1.492 | 1.02× | 2.35× |
| `prepared_insert_2000_2idx` | 4.380 | 4.540 [4.297–4.911] | 2.140 | 0.96× | 2.12× |
| `prepared_update_500_indexed` | 2.865 | 2.657 [2.585–2.844] | 0.514 | 1.08× | 5.17× |
| `prepared_delete_500_indexed` | 2.413 | 2.224 [2.133–2.437] | 0.495 | 1.09× | 4.49× |
| `prepared_indexed_point_x200` | 3.082 | 3.032 [2.837–3.712] | 0.374 | 1.02× | 8.09× |
| `prepared_point_x1000_in_tx` | 1.902 | 1.040 [1.012–1.155] | 0.301 | 1.83× | 3.46× |
| `table_scan_count` | 0.083 | 0.085 [0.077–0.150] | 0.051 | 0.98× | 1.65× |
| `indexed_range_between` | 0.085 | 0.079 [0.075–0.144] | 0.037 | 1.09× | 2.09× |
| `inner_join_indexed` | 0.019 | 0.017 [0.016–0.018] | 0.003 | 1.15× | 5.50× |
| `aggregate_group_by` | 0.194 | 0.190 [0.181–0.477] | 0.277 | 1.02× | 0.69× |
| `create_index_2000` | 2.827 | 2.763 [2.726–2.860] | 0.532 | 1.02× | 5.20× |
| `vacuum_after_50pct_delete` | 2.829 | 2.891 [2.711–3.032] | 0.754 | 0.98× | 3.83× |
| `wal_checkpoint_truncate` | 1.431 | 1.513 [1.347–1.682] | 0.492 | 0.95× | 3.07× |

## Synthetic TPC-H subset

Each round used SF 0.01, WAL, one warmup and three measured iterations per query with unlimited work memory. All ten queries matched SQLite and passed integrity checks. These SQLite timings include CLI process startup and result formatting. The scorecards above use the in-process C API.

| Query | Phase 3.2 ms | v0.9.0 ms [range] | SQLite CLI ms | Speedup | Rust/CLI |
|---|---:|---:|---:|---:|---:|
| Q1 | 42.170 | 42.190 [41.180–43.510] | 145.065 | 1.00× | 0.29× |
| Q3 | 239.105 | 240.020 [229.640–247.360] | 35.890 | 1.00× | 6.69× |
| Q4 | 17.555 | 16.925 [16.000–18.000] | 25.910 | 1.04× | 0.65× |
| Q5 | 111.590 | 97.610 [94.840–99.500] | 29.810 | 1.14× | 3.27× |
| Q6 | 59.710 | 58.550 [56.280–61.680] | 36.870 | 1.02× | 1.59× |
| Q10 | 187.675 | 138.175 [135.510–140.530] | 28.190 | 1.36× | 4.90× |
| Q12 | 75.895 | 75.210 [72.950–83.660] | 34.190 | 1.01× | 2.20× |
| Q14 | 8.500 | 7.880 [7.400–9.180] | 23.560 | 1.08× | 0.33× |
| Q18 | 178.690 | 182.060 [175.890–189.340] | 30.960 | 0.98× | 5.88× |
| Q19 | 62.430 | 60.655 [59.140–67.310] | 33.745 | 1.03× | 1.80× |

## Interpreting the results

The transactional point lookup improved in all 18 comparisons. In ten additional alternating runs per mode, DELETE + FULL point lookups in a transaction improved 1.86× and WAL + NORMAL improved 1.76×. DELETE + FULL grouped aggregation took about 3% longer in both sets of runs, winning five of the ten repeats. WAL + FULL table scan time rose from 0.083 to 0.085 ms.

Q10 improved 1.36×. Q19 avoided constructing 2,200 rejected rows, but the baseline spent only about 1.48 ms on those copies. The total improvement was 2.8%. The profiling build was measured separately.

## Reproduction

Use a release build with SQLite 3.54.1 on PATH. Compile the C harness with UCRT64 GCC and link it to the same SQLite version.

```sh
gcc -O3 benchmarks/sqlite_c_bench.c -lsqlite3 -o target/sqlite_c_bench
cargo build --locked --offline --release -p sqlite-rs-core --example scorecard_v040 --example tpch_bench
for args in "--journal-mode delete --synchronous full" "--journal-mode wal --synchronous normal" "--journal-mode wal --synchronous full"; do
    target/release/examples/scorecard_v040 $args
    target/sqlite_c_bench $args
done
target/release/examples/tpch_bench --scale 0.01 --mode wal --iters 3 --verify-sqlite
SQLITE_RS_MICRO=1 cargo run --locked --offline --release -p sqlite-rs-core --features write-profile --example scorecard_v040 -- --journal-mode wal --synchronous normal
```

For the two historical commits above, use the original Cargo package name `sqlite-core`.
