# sqlite-rs v0.10.0 benchmarks

The [v0.10.0 engine](https://github.com/VesperAkshay/sqlite-rs/commit/b7b881f0476ff0d189c5a8deabe957ae6ddce0e6) and the [v0.9.0 tag](https://github.com/VesperAkshay/sqlite-rs/tree/v0.9.0) ran on the same Windows machine against SQLite 3.54.1. The release build includes the 0.10.0 version bump. Fresh v0.9.0 measurements differ from the [original baseline](baseline-v0.9.0.md).

In WAL + NORMAL, 1,000 prepared covering reads in a transaction took 1.1290 ms in v0.9.0, 0.9010 ms in v0.10.0 with owned results and 0.6995 ms with lending callbacks. The C API took 0.4870 ms. With a single exclusive owner the lending run took 0.6295 ms.

## Method

- Windows 11 Home Single Language, build 26300, x86-64. Intel Core i5-13500HX with 5 cores and 10 logical processors visible to Windows, 16,886,128,640 bytes of physical memory reported by CIM. Temporary files for both engines were on the F: NVMe drive (CT500P3SSD8).
- Rust 1.100.0 (0ef1bc386, x86_64-pc-windows-msvc), release profile with thin LTO, one codegen unit, panic abort and default features. MSYS2 UCRT64 GCC 16.2.0 with `-O3`. Both the linked C library and the CLI reported SQLite 3.54.1.
- Six rounds ran the v0.9.0, v0.10.0 and C binaries in all six orders. Suite order alternated A/B/C and C/B/A. Each scorecard used three warmups and eleven measured samples per workload, 4,096-byte pages and 2,000 items. WAL autocheckpoint was 1,000 pages. After the three WAL + NORMAL runs with normal locking, three additional v0.10.0 runs rotated through all six orders for lending, exclusive and exclusive with lending.
- Entries are medians of the six run medians in milliseconds. Brackets show the minimum and maximum run medians. Speedup divides v0.9.0 time by v0.10.0 time. Rust/C divides v0.10.0 time by SQLite time. Ratios use the scorecards’ reported sample medians before rounding the final ratio. Small C timings have limited precision.

The first three suites use normal locking. TRUNCATE checkpoint applies only to WAL. Both point workloads return two rows per key. Each UPDATE or DELETE changes 500 rows in a single statement.

## DELETE + FULL

| Workload | v0.9.0 ms | v0.10.0 ms [range] | C ms | Speedup | Rust/C |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 36.8390 | 34.6030 [22.722–59.153] | 19.9830 | 1.06× | 1.73× |
| `prepared_batch_insert_2000` | 22.3250 | 21.6500 [14.184–38.531] | 13.5060 | 1.03× | 1.60× |
| `prepared_insert_2000_0idx` | 14.6660 | 14.0425 [10.492–33.032] | 11.9075 | 1.04× | 1.18× |
| `prepared_insert_2000_1idx` | 20.9770 | 19.0810 [13.073–37.225] | 15.2105 | 1.10× | 1.25× |
| `prepared_insert_2000_2idx` | 23.6195 | 21.5860 [20.331–24.467] | 17.5770 | 1.09× | 1.23× |
| `prepared_update_500_indexed` | 19.4875 | 18.0510 [14.190–18.651] | 12.7585 | 1.08× | 1.41× |
| `prepared_delete_500_indexed` | 17.4080 | 16.3950 [12.958–16.950] | 13.0525 | 1.06× | 1.26× |
| `prepared_indexed_point_x200` | 10.6775 | 10.6140 [7.845–12.748] | 16.0200 | 1.01× | 0.66× |
| `prepared_point_x1000_in_tx` | 0.9525 | 0.8250 [0.777–1.817] | 0.5080 | 1.15× | 1.62× |
| `table_scan_count` | 0.1095 | 0.1235 [0.082–0.383] | 0.1605 | 0.89× | 0.77× |
| `indexed_range_between` | 0.1490 | 0.1370 [0.084–0.211] | 0.1055 | 1.09× | 1.30× |
| `inner_join_indexed` | 0.0410 | 0.0490 [0.037–0.191] | 0.0675 | 0.84× | 0.73× |
| `aggregate_group_by` | 0.2380 | 0.4175 [0.217–0.687] | 0.3625 | 0.57× | 1.15× |
| `create_index_2000` | 18.6470 | 14.6095 [11.404–18.043] | 12.2215 | 1.28× | 1.20× |
| `vacuum_after_50pct_delete` | 22.3845 | 19.0125 [15.200–21.220] | 13.3560 | 1.18× | 1.42× |

## WAL + NORMAL

| Workload | v0.9.0 ms | v0.10.0 ms [range] | C ms | Speedup | Rust/C |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 17.7985 | 15.4395 [12.470–22.262] | 12.0970 | 1.15× | 1.28× |
| `prepared_batch_insert_2000` | 7.3245 | 6.8710 [4.705–9.368] | 6.4675 | 1.07× | 1.06× |
| `prepared_insert_2000_0idx` | 2.5810 | 2.8715 [1.341–4.156] | 2.3245 | 0.90× | 1.24× |
| `prepared_insert_2000_1idx` | 5.3105 | 4.9110 [2.901–6.779] | 4.4360 | 1.08× | 1.11× |
| `prepared_insert_2000_2idx` | 8.7820 | 5.9360 [4.015–7.522] | 6.8275 | 1.48× | 0.87× |
| `prepared_update_500_indexed` | 4.0010 | 3.1115 [1.960–4.722] | 1.1375 | 1.29× | 2.74× |
| `prepared_delete_500_indexed` | 2.8750 | 3.0385 [1.640–4.000] | 0.9745 | 0.95× | 3.12× |
| `prepared_indexed_point_x200` | 2.1745 | 2.6985 [2.168–7.605] | 0.6425 | 0.81× | 4.20× |
| `prepared_point_x1000_in_tx` | 1.1290 | 0.9010 [0.786–3.644] | 0.4870 | 1.25× | 1.85× |
| `table_scan_count` | 0.1190 | 0.0605 [0.057–0.157] | 0.0715 | 1.97× | 0.85× |
| `indexed_range_between` | 0.0945 | 0.0525 [0.051–0.212] | 0.0535 | 1.80× | 0.98× |
| `inner_join_indexed` | 0.0165 | 0.0120 [0.012–0.020] | 0.0030 | 1.38× | 4.00× |
| `aggregate_group_by` | 0.2055 | 0.1845 [0.180–0.402] | 0.3230 | 1.11× | 0.57× |
| `create_index_2000` | 5.4825 | 4.8525 [2.457–5.586] | 1.6320 | 1.13× | 2.97× |
| `vacuum_after_50pct_delete` | 3.5775 | 3.1665 [2.337–3.712] | 1.3360 | 1.13× | 2.37× |
| `wal_checkpoint_truncate` | 10.8215 | 10.9665 [9.716–12.405] | 6.6670 | 0.99× | 1.64× |

## WAL + FULL

| Workload | v0.9.0 ms | v0.10.0 ms [range] | C ms | Speedup | Rust/C |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 28.0500 | 27.5955 [20.771–30.682] | 16.5795 | 1.02× | 1.66× |
| `prepared_batch_insert_2000` | 14.7590 | 13.2110 [9.747–16.985] | 9.8345 | 1.12× | 1.34× |
| `prepared_insert_2000_0idx` | 6.9165 | 6.7695 [5.244–7.438] | 5.1005 | 1.02× | 1.33× |
| `prepared_insert_2000_1idx` | 11.7960 | 11.4640 [8.891–11.890] | 8.2365 | 1.03× | 1.39× |
| `prepared_insert_2000_2idx` | 14.7245 | 13.3055 [8.056–14.198] | 9.6710 | 1.11× | 1.38× |
| `prepared_update_500_indexed` | 9.1985 | 8.3570 [6.500–10.142] | 3.9610 | 1.10× | 2.11× |
| `prepared_delete_500_indexed` | 8.4165 | 7.8540 [6.335–7.941] | 4.3255 | 1.07× | 1.82× |
| `prepared_indexed_point_x200` | 2.7620 | 3.7300 [2.089–10.597] | 0.5590 | 0.74× | 6.67× |
| `prepared_point_x1000_in_tx` | 1.0875 | 1.2515 [0.785–2.494] | 0.4355 | 0.87× | 2.87× |
| `table_scan_count` | 0.0795 | 0.0995 [0.061–0.244] | 0.0730 | 0.80× | 1.36× |
| `indexed_range_between` | 0.1145 | 0.0780 [0.051–0.166] | 0.0650 | 1.47× | 1.20× |
| `inner_join_indexed` | 0.0165 | 0.0130 [0.012–0.035] | 0.0035 | 1.27× | 3.71× |
| `aggregate_group_by` | 0.2425 | 0.2340 [0.181–0.480] | 0.4190 | 1.04× | 0.56× |
| `create_index_2000` | 9.8995 | 8.6985 [7.602–10.354] | 4.3000 | 1.14× | 2.02× |
| `vacuum_after_50pct_delete` | 9.6140 | 7.6860 [6.577–9.897] | 4.4985 | 1.25× | 1.71× |
| `wal_checkpoint_truncate` | 10.1390 | 10.2990 [9.972–10.384] | 5.8890 | 0.98× | 1.75× |

## WAL + NORMAL with exclusive locking

Only sqlite-rs used `PRAGMA locking_mode=EXCLUSIVE` in this comparison. A single owner can retain locks across statements. Other connections may receive `Busy`. The C column repeats the normal-locking reference for context. The speedup column compares locking modes within v0.10.0.

| Workload | Normal ms | Exclusive ms [range] | C normal ms | Normal / exclusive |
|---|---:|---:|---:|---:|
| `batch_insert_2000` | 15.4395 | 19.0865 [14.227–25.111] | 12.0970 | 0.81× |
| `prepared_batch_insert_2000` | 6.8710 | 7.5175 [3.408–8.882] | 6.4675 | 0.91× |
| `prepared_insert_2000_0idx` | 2.8715 | 2.7420 [2.069–3.388] | 2.3245 | 1.05× |
| `prepared_insert_2000_1idx` | 4.9110 | 5.7135 [4.779–8.555] | 4.4360 | 0.86× |
| `prepared_insert_2000_2idx` | 5.9360 | 6.8005 [4.774–9.817] | 6.8275 | 0.87× |
| `prepared_update_500_indexed` | 3.1115 | 3.0385 [2.595–4.886] | 1.1375 | 1.02× |
| `prepared_delete_500_indexed` | 3.0385 | 3.2535 [2.699–3.582] | 0.9745 | 0.93× |
| `prepared_indexed_point_x200` | 2.6985 | 0.3980 [0.217–0.695] | 0.6425 | 6.78× |
| `prepared_point_x1000_in_tx` | 0.9010 | 1.0615 [0.778–2.052] | 0.4870 | 0.85× |
| `table_scan_count` | 0.0605 | 0.0610 [0.051–0.165] | 0.0715 | 0.99× |
| `indexed_range_between` | 0.0525 | 0.0870 [0.041–0.156] | 0.0535 | 0.60× |
| `inner_join_indexed` | 0.0120 | 0.0035 [0.003–0.011] | 0.0030 | 3.43× |
| `aggregate_group_by` | 0.1845 | 0.2365 [0.171–0.523] | 0.3230 | 0.78× |
| `create_index_2000` | 4.8525 | 3.7160 [2.636–5.720] | 1.6320 | 1.31× |
| `vacuum_after_50pct_delete` | 3.1665 | 2.9165 [2.466–5.207] | 1.3360 | 1.09× |
| `wal_checkpoint_truncate` | 10.9665 | 10.4380 [9.728–11.230] | 6.6670 | 1.05× |

### Lending point reads

Each run bound 1,000 keys and checked the same 2,000 rows and column sums. `query_each_ref` lets the callback borrow projected values from a covering index. Other SELECT plans may materialize their results. The C reference used normal locking.

| Locking | Owned ms [range] | Lending ms [range] | Owned / lending | Lending / C normal |
|---|---:|---:|---:|---:|
| Normal | 0.9010 [0.786–3.644] | 0.6995 [0.577–1.083] | 1.29× | 1.44× |
| Exclusive | 1.0615 [0.778–2.052] | 0.6295 [0.550–1.560] | 1.69× | 1.29× |

## Synthetic TPC-H subset

The two Rust releases alternated order across rounds at SF 0.01, WAL, one warmup and three measured iterations per query with unlimited work memory. All ten queries matched SQLite and passed database integrity checks. SQLite CLI times come from the v0.10.0 verification runs and include startup and result formatting. The scorecards above use the in-process C API.

| Query | v0.9.0 ms | v0.10.0 ms [range] | SQLite CLI ms | Speedup | Rust/CLI |
|---|---:|---:|---:|---:|---:|
| Q1 | 53.9650 | 44.3150 [40.090–56.510] | 150.9300 | 1.22× | 0.29× |
| Q3 | 284.9400 | 288.6450 [230.390–479.590] | 30.0200 | 0.99× | 9.62× |
| Q4 | 18.2350 | 20.2950 [15.170–23.680] | 21.9150 | 0.90× | 0.93× |
| Q5 | 115.3950 | 128.4500 [118.880–181.710] | 26.5300 | 0.90× | 4.84× |
| Q6 | 62.0400 | 66.3450 [58.950–82.320] | 33.6850 | 0.94× | 1.97× |
| Q10 | 175.8400 | 164.0550 [151.140–186.820] | 23.0300 | 1.07× | 7.12× |
| Q12 | 101.2100 | 99.8500 [83.220–107.250] | 31.7150 | 1.01× | 3.15× |
| Q14 | 10.5900 | 8.0000 [6.720–11.840] | 17.8250 | 1.32× | 0.45× |
| Q18 | 229.0600 | 211.5250 [205.880–221.180] | 28.2400 | 1.08× | 7.49× |
| Q19 | 78.1450 | 68.8450 [58.250–105.010] | 31.3750 | 1.14× | 2.19× |

## Interpreting the results

The v0.10.0 median was lower on 36 of 47 normal-locking workload and mode pairs. In WAL + NORMAL, the indexed range scan improved 1.80×, the table scan 1.97× and the indexed UPDATE 1.29×. The owned transactional lookup improved 1.25×. Borrowing instead of collecting owned rows reduced its median by another 22%.

The same WAL + NORMAL run showed slower unindexed inserts (2.5810 to 2.8715 ms), indexed deletes (2.8750 to 3.0385 ms) and autocommit reads (2.1745 to 2.6985 ms). DELETE + FULL grouped aggregation rose from 0.2380 to 0.4175 ms. WAL + FULL transactional reads rose from 1.0875 to 1.2515 ms. The ranges show substantial variation on this machine. Treat small differences as inconclusive.

In WAL + NORMAL, retaining locks reduced the median for 200 autocommit lookups from 2.6985 to 0.3980 ms. This comparison is useful for a single-owner application. It changes the concurrency assumptions and does not predict shared-file performance. Exclusive mode also had slower medians on some workloads, including owned transactional lookups.

Six of ten analytical queries had lower medians. Q14 improved 1.32× and Q1 improved 1.22×. Q4 and Q5 each took about 11% longer. The synthetic subset is a correctness and timing exercise. It has no official TPC-H rating.

## Reproduction

Use a Windows PowerShell session with SQLite 3.54.1 and UCRT64 GCC on PATH. Build the two Rust releases separately. The example below runs one sample set for the current checkout. For the paired comparison, repeat the Rust build in a separate v0.9.0 checkout and rotate the three binaries as described above. Only v0.10.0 supports the additional locking and lending runs.

```powershell
$env:PATH = "C:\msys64\ucrt64\bin;$env:PATH"
New-Item -ItemType Directory -Force target/r10/tmp | Out-Null
$env:TMP = $env:TEMP = (Resolve-Path target/r10/tmp).Path
sqlite3 --version
gcc -O3 benchmarks/sqlite_c_bench.c -lsqlite3 -o target/r10/sqlite_c_bench.exe
cargo build --locked --offline --release -p sqlite-rs-core --example scorecard_v040 --example tpch_bench
$score = "target/release/examples/scorecard_v040.exe"
$env:SQLITE_RS_BENCH_LENDING = $env:SQLITE_RS_BENCH_EXCLUSIVE = $env:SQLITE_RS_MICRO = $null
foreach ($pair in 'delete full', 'wal normal', 'wal full') {
    $journal, $sync = $pair.Split(' ')
    & $score --journal-mode $journal --synchronous $sync
    target/r10/sqlite_c_bench.exe --journal-mode $journal --synchronous $sync
}
target/release/examples/tpch_bench.exe --scale 0.01 --mode wal --iters 3 --verify-sqlite
$env:SQLITE_RS_BENCH_LENDING = '1'
& $score --journal-mode wal --synchronous normal
$env:SQLITE_RS_BENCH_LENDING = $null
$env:SQLITE_RS_BENCH_EXCLUSIVE = '1'
& $score --journal-mode wal --synchronous normal
$env:SQLITE_RS_BENCH_LENDING = '1'
& $score --journal-mode wal --synchronous normal
$env:SQLITE_RS_BENCH_LENDING = $env:SQLITE_RS_BENCH_EXCLUSIVE = $null
```
