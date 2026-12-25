# sqlite-rs v0.11.0 benchmarks

The [v0.11.0 engine](https://github.com/VesperAkshay/sqlite-rs/commit/9c84ecd0bd803848e30ab589ce3af70225b4826f) and the [v0.10.0 tag](https://github.com/VesperAkshay/sqlite-rs/tree/v0.10.0) ran on the same Windows machine against SQLite 3.54.1. The release build includes the 0.11.0 version bump. Fresh v0.10.0 measurements differ from the [original baseline](baseline-v0.10.0.md).

In WAL + NORMAL, 1,000 prepared covering reads in a transaction took 0.7775 ms in v0.10.0, 0.7745 ms in v0.11.0 with owned results and 0.5705 ms with lending callbacks. The C API took 0.4800 ms. With a single exclusive owner the lending run took 0.5245 ms.

## Method

- Windows 11 Home Single Language, build 26300, x86-64. Intel Core i5-13500HX with 5 cores and 10 logical processors visible to Windows, 16,886,128,640 bytes of physical memory reported by CIM. Temporary files for both engines were on the F: NVMe drive (CT500P3SSD8).
- Rust 1.100.0 (0ef1bc386, x86_64-pc-windows-msvc), release profile with thin LTO, one codegen unit, panic abort and default features. MSYS2 UCRT64 GCC 16.2.0 with `-O3`. Both the linked C library and the CLI reported SQLite 3.54.1.
- Six rounds ran the v0.10.0, v0.11.0 and C binaries in all six orders. Suite order alternated A/B/C and C/B/A. Each scorecard used three warmups and eleven measured samples per workload, 4,096-byte pages and 2,000 items. WAL autocheckpoint was 1,000 pages. After the three normal-locking WAL + NORMAL runs, three additional v0.11.0 runs rotated through all six orders for lending, exclusive and exclusive with lending.
- Entries are medians of the six run medians in milliseconds. Brackets show the minimum and maximum run medians. Speedup divides v0.10.0 time by v0.11.0 time. Rust/C divides v0.11.0 time by SQLite time. Ratios use the scorecards’ reported sample medians before rounding the final ratio. Small C timings have limited precision.

The first three suites use normal locking. TRUNCATE checkpoint applies only to WAL. Both point workloads return two rows per key. Each UPDATE or DELETE changes 500 rows in a single statement. Both engines retained 1,000 rows after VACUUM and passed integrity checks. Their physical layouts differed. Rust compacted 40 pages to 23 and SQLite compacted 32 to 19.

## DELETE + FULL

| Workload | v0.10.0 ms [range] | v0.11.0 ms [range] | C ms [range] | Speedup | Rust/C |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 23.2540 [18.770–25.638] | 24.3215 [20.575–25.154] | 15.8470 [13.820–19.048] | 0.96× | 1.53× |
| `prepared_batch_insert_2000` | 16.0475 [13.459–17.017] | 15.3300 [14.584–16.605] | 15.0655 [10.369–17.253] | 1.05× | 1.02× |
| `prepared_insert_2000_0idx` | 11.1430 [9.125–12.270] | 11.6905 [10.791–11.971] | 10.5165 [8.888–13.829] | 0.95× | 1.11× |
| `prepared_insert_2000_1idx` | 14.6995 [12.896–15.591] | 13.7640 [13.180–14.776] | 14.6535 [9.971–15.307] | 1.07× | 0.94× |
| `prepared_insert_2000_2idx` | 15.4165 [14.806–16.571] | 15.3200 [13.618–17.068] | 15.0850 [11.428–16.179] | 1.01× | 1.02× |
| `prepared_update_500_indexed` | 13.5065 [12.677–14.824] | 14.3425 [14.003–15.516] | 11.9590 [9.243–13.200] | 0.94× | 1.20× |
| `prepared_delete_500_indexed` | 12.9080 [11.269–14.101] | 12.6140 [12.284–13.389] | 12.0870 [10.699–13.201] | 1.02× | 1.04× |
| `prepared_indexed_point_x200` | 7.3985 [6.625–8.101] | 7.3930 [7.011–7.886] | 13.0490 [12.604–13.692] | 1.00× | 0.57× |
| `prepared_point_x1000_in_tx` | 0.7580 [0.710–0.965] | 0.7255 [0.712–0.749] | 0.3590 [0.355–0.546] | 1.04× | 2.02× |
| `table_scan_count` | 0.0825 [0.081–0.089] | 0.0825 [0.081–0.085] | 0.1100 [0.108–0.213] | 1.00× | 0.75× |
| `indexed_range_between` | 0.0785 [0.075–0.104] | 0.0770 [0.076–0.080] | 0.1105 [0.094–0.222] | 1.02× | 0.70× |
| `inner_join_indexed` | 0.0375 [0.035–0.061] | 0.0355 [0.035–0.037] | 0.0755 [0.061–0.156] | 1.06× | 0.47× |
| `aggregate_group_by` | 0.2135 [0.202–0.216] | 0.2075 [0.202–0.260] | 0.3555 [0.320–1.032] | 1.03× | 0.58× |
| `create_index_2000` | 12.3935 [9.532–12.927] | 12.9335 [12.633–13.944] | 11.4205 [9.552–12.400] | 0.96× | 1.13× |
| `vacuum_after_50pct_delete` | 17.4220 [15.574–17.993] | 16.7205 [15.894–18.511] | 11.7960 [10.366–12.797] | 1.04× | 1.42× |

## WAL + NORMAL

| Workload | v0.10.0 ms [range] | v0.11.0 ms [range] | C ms [range] | Speedup | Rust/C |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 9.8230 [9.307–10.060] | 9.4955 [9.210–10.019] | 8.3130 [5.885–9.836] | 1.03× | 1.14× |
| `prepared_batch_insert_2000` | 3.2040 [3.125–3.783] | 3.3680 [3.274–3.902] | 4.9830 [4.521–5.819] | 0.95× | 0.68× |
| `prepared_insert_2000_0idx` | 1.2650 [1.180–1.650] | 1.3085 [1.244–1.506] | 1.8240 [1.220–1.990] | 0.97× | 0.72× |
| `prepared_insert_2000_1idx` | 3.1535 [2.515–3.961] | 2.9935 [2.642–4.122] | 3.0380 [2.710–3.944] | 1.05× | 0.99× |
| `prepared_insert_2000_2idx` | 3.5520 [3.333–3.891] | 3.3595 [3.163–4.202] | 4.6410 [4.277–5.616] | 1.06× | 0.72× |
| `prepared_update_500_indexed` | 1.8990 [1.819–2.051] | 2.0270 [1.857–2.452] | 0.7495 [0.722–0.966] | 0.94× | 2.70× |
| `prepared_delete_500_indexed` | 1.6270 [1.515–1.780] | 1.5065 [1.432–1.569] | 0.7955 [0.759–0.938] | 1.08× | 1.89× |
| `prepared_indexed_point_x200` | 2.0660 [2.053–2.143] | 2.0520 [2.022–2.420] | 0.4115 [0.325–0.599] | 1.01× | 4.99× |
| `prepared_point_x1000_in_tx` | 0.7775 [0.765–0.802] | 0.7745 [0.752–0.843] | 0.4800 [0.292–0.755] | 1.00× | 1.61× |
| `table_scan_count` | 0.0580 [0.057–0.060] | 0.0565 [0.056–0.058] | 0.0615 [0.048–0.119] | 1.03× | 0.92× |
| `indexed_range_between` | 0.0535 [0.051–0.082] | 0.0510 [0.050–0.056] | 0.0530 [0.036–0.083] | 1.05× | 0.96× |
| `inner_join_indexed` | 0.0120 [0.012–0.019] | 0.0120 [0.012–0.018] | 0.0020 [0.002–0.004] | 1.00× | 6.00× |
| `aggregate_group_by` | 0.1845 [0.175–0.367] | 0.1785 [0.176–0.202] | 0.2770 [0.259–0.492] | 1.03× | 0.64× |
| `create_index_2000` | 2.4305 [2.064–2.650] | 2.1245 [1.974–2.335] | 1.0340 [0.831–1.350] | 1.14× | 2.05× |
| `vacuum_after_50pct_delete` | 2.0570 [1.926–2.199] | 2.0395 [1.945–2.145] | 0.8840 [0.708–1.123] | 1.01× | 2.31× |
| `wal_checkpoint_truncate` | 9.7625 [9.521–37.044] | 9.8645 [9.077–10.415] | 6.6010 [5.610–6.961] | 0.99× | 1.49× |

## WAL + FULL

| Workload | v0.10.0 ms [range] | v0.11.0 ms [range] | C ms [range] | Speedup | Rust/C |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 18.2465 [13.835–36.126] | 17.6910 [15.534–19.594] | 13.2040 [12.585–22.474] | 1.03× | 1.34× |
| `prepared_batch_insert_2000` | 9.1655 [8.395–22.636] | 9.1290 [8.978–9.636] | 8.5270 [7.889–19.383] | 1.00× | 1.07× |
| `prepared_insert_2000_0idx` | 5.1270 [4.411–18.484] | 5.0580 [4.398–6.254] | 4.5395 [4.254–13.774] | 1.01× | 1.11× |
| `prepared_insert_2000_1idx` | 8.2155 [7.235–19.931] | 8.6100 [5.563–8.907] | 6.8690 [5.788–12.233] | 0.95× | 1.25× |
| `prepared_insert_2000_2idx` | 9.8745 [8.814–24.641] | 9.7400 [8.436–11.848] | 7.8010 [7.180–17.001] | 1.01× | 1.25× |
| `prepared_update_500_indexed` | 6.8245 [6.024–20.173] | 6.4300 [6.210–7.094] | 3.7715 [3.671–11.138] | 1.06× | 1.70× |
| `prepared_delete_500_indexed` | 6.4955 [4.529–18.687] | 6.1105 [4.828–6.813] | 4.2100 [3.754–12.297] | 1.06× | 1.45× |
| `prepared_indexed_point_x200` | 2.0545 [2.019–2.248] | 2.0535 [2.039–2.161] | 0.6145 [0.305–0.785] | 1.00× | 3.34× |
| `prepared_point_x1000_in_tx` | 0.7710 [0.757–0.805] | 0.7775 [0.764–0.855] | 0.5805 [0.365–0.701] | 0.99× | 1.34× |
| `table_scan_count` | 0.0580 [0.057–0.060] | 0.0560 [0.056–0.057] | 0.0720 [0.048–0.085] | 1.04× | 0.78× |
| `indexed_range_between` | 0.0510 [0.051–0.053] | 0.0510 [0.051–0.051] | 0.0510 [0.037–0.060] | 1.00× | 1.00× |
| `inner_join_indexed` | 0.0120 [0.012–0.012] | 0.0120 [0.012–0.012] | 0.0030 [0.002–0.003] | 1.00× | 4.00× |
| `aggregate_group_by` | 0.1805 [0.176–0.225] | 0.1765 [0.174–0.220] | 0.2960 [0.261–0.335] | 1.02× | 0.60× |
| `create_index_2000` | 7.0440 [5.729–18.534] | 6.4210 [5.781–7.533] | 3.8450 [3.753–8.045] | 1.10× | 1.67× |
| `vacuum_after_50pct_delete` | 6.8460 [5.631–8.772] | 6.8380 [5.649–7.684] | 4.2530 [3.944–8.972] | 1.00× | 1.61× |
| `wal_checkpoint_truncate` | 9.0550 [8.459–9.469] | 9.3915 [8.706–10.211] | 6.0495 [5.431–10.835] | 0.96× | 1.55× |

## WAL + NORMAL with exclusive locking

Only sqlite-rs used `PRAGMA locking_mode=EXCLUSIVE` in this comparison. A single owner can retain locks across statements. Other connections may receive `Busy`. The C column repeats the normal-locking reference for context. The speedup column compares locking modes within v0.11.0.

| Workload | Normal ms | Exclusive ms [range] | C normal ms | Normal / exclusive |
|---|---:|---:|---:|---:|
| `batch_insert_2000` | 9.4955 | 9.8560 [9.475–11.067] | 8.3130 | 0.96× |
| `prepared_batch_insert_2000` | 3.3680 | 3.3170 [3.129–3.578] | 4.9830 | 1.02× |
| `prepared_insert_2000_0idx` | 1.3085 | 1.4190 [1.205–1.610] | 1.8240 | 0.92× |
| `prepared_insert_2000_1idx` | 2.9935 | 2.7670 [2.500–2.883] | 3.0380 | 1.08× |
| `prepared_insert_2000_2idx` | 3.3595 | 3.4300 [3.255–3.869] | 4.6410 | 0.98× |
| `prepared_update_500_indexed` | 2.0270 | 1.8230 [1.798–1.833] | 0.7495 | 1.11× |
| `prepared_delete_500_indexed` | 1.5065 | 1.5005 [1.434–1.916] | 0.7955 | 1.00× |
| `prepared_indexed_point_x200` | 2.0520 | 0.2155 [0.210–0.419] | 0.4115 | 9.52× |
| `prepared_point_x1000_in_tx` | 0.7745 | 0.7540 [0.717–0.771] | 0.4800 | 1.03× |
| `table_scan_count` | 0.0565 | 0.0470 [0.046–0.107] | 0.0615 | 1.20× |
| `indexed_range_between` | 0.0510 | 0.0410 [0.041–0.110] | 0.0530 | 1.24× |
| `inner_join_indexed` | 0.0120 | 0.0030 [0.003–0.006] | 0.0020 | 4.00× |
| `aggregate_group_by` | 0.1785 | 0.1655 [0.163–0.262] | 0.2770 | 1.08× |
| `create_index_2000` | 2.1245 | 2.0890 [1.979–2.697] | 1.0340 | 1.02× |
| `vacuum_after_50pct_delete` | 2.0395 | 1.9690 [1.868–2.169] | 0.8840 | 1.04× |
| `wal_checkpoint_truncate` | 9.8645 | 9.7745 [9.349–10.379] | 6.6010 | 1.01× |

### Lending point reads

Each run bound 1,000 keys and checked the same 2,000 rows and column sums. `query_each_ref` lets the callback borrow projected values from a covering index. Other SELECT plans may materialize their results. The C reference used normal locking.

| Locking | Owned ms [range] | Lending ms [range] | Owned / lending | Lending / C normal |
|---|---:|---:|---:|---:|
| Normal | 0.7745 [0.752–0.843] | 0.5705 [0.555–0.584] | 1.36× | 1.19× |
| Exclusive | 0.7540 [0.717–0.771] | 0.5245 [0.506–0.593] | 1.44× | 1.09× |

## Synthetic TPC-H subset

Each round alternated the two Rust releases at SF 0.01, WAL, one warmup and three measured iterations per query with unlimited work memory. All ten queries matched SQLite and passed database integrity checks. SQLite CLI times come from the v0.11.0 verification runs and include startup and result formatting. The scorecards above use the in-process C API.

| Query | v0.10.0 ms [range] | v0.11.0 ms [range] | SQLite CLI ms [range] | Speedup | Rust/CLI |
|---|---:|---:|---:|---:|---:|
| Q1 | 38.2800 [36.760–46.890] | 38.2050 [37.280–40.790] | 123.9200 [119.310–128.990] | 1.00× | 0.31× |
| Q3 | 203.9750 [198.120–212.030] | 203.7800 [199.610–218.280] | 26.7550 [25.180–27.400] | 1.00× | 7.62× |
| Q4 | 15.5600 [13.900–15.770] | 14.1950 [14.000–19.580] | 18.2100 [17.500–19.820] | 1.10× | 0.78× |
| Q5 | 84.9200 [83.650–99.510] | 85.1800 [80.130–99.100] | 20.1600 [18.930–22.140] | 1.00× | 4.23× |
| Q6 | 47.5150 [46.490–54.610] | 48.0400 [46.480–52.900] | 28.0250 [27.770–32.080] | 0.99× | 1.71× |
| Q10 | 129.2600 [123.680–140.310] | 122.6450 [117.560–124.530] | 19.5950 [19.120–20.940] | 1.05× | 6.26× |
| Q12 | 73.8900 [69.260–104.240] | 73.2050 [67.910–79.080] | 28.4000 [26.600–30.650] | 1.01× | 2.58× |
| Q14 | 7.4200 [6.620–8.900] | 6.9250 [6.520–8.640] | 15.4750 [13.770–15.860] | 1.07× | 0.45× |
| Q18 | 172.3650 [163.780–180.450] | 166.8700 [164.510–168.700] | 23.9750 [21.850–25.570] | 1.03× | 6.96× |
| Q19 | 56.5500 [55.280–69.690] | 56.8300 [55.040–66.300] | 25.7150 [23.640–27.310] | 1.00× | 2.21× |

## Interpreting the results

Across the 47 normal-locking comparisons, v0.11.0 had 32 lower medians, 11 higher and 4 ties. In WAL + NORMAL the median elapsed time changed by -0.39% for owned transactional reads, -0.68% for autocommit reads, +3.44% for prepared inserts without indexes, +6.74% for indexed updates and -7.41% for indexed deletes. Negative percentages mean less elapsed time.

With one owner, exclusive locking changed 200 autocommit reads from 2.0520 to 0.2155 ms. This changes concurrency guarantees. The lending comparison holds locking mode fixed.

Seven of the ten analytical queries had lower Rust medians. This synthetic subset has no official TPC-H rating.

### Index creation

The earlier CPU-pinned Phase 4.4b check measured +8.46% against Phase 4.4a using the median of paired ratios. This release comparison uses v0.10.0 as the reference and default Windows scheduling. WAL + NORMAL changed from 2.4305 [2.064–2.650] to 2.1245 [1.974–2.335] ms (-12.59% using the ratio of medians). The corresponding changes were +4.36% in DELETE + FULL and -8.84% in WAL + FULL.

| WAL + NORMAL round | v0.10.0 ms | v0.11.0 ms | Paired change |
|---|---:|---:|---:|
| 1 | 2.092 | 2.027 | -3.11% |
| 2 | 2.473 | 2.045 | -17.31% |
| 3 | 2.650 | 2.335 | -11.89% |
| 4 | 2.388 | 2.204 | -7.71% |
| 5 | 2.064 | 2.205 | +6.83% |
| 6 | 2.625 | 1.974 | -24.80% |

The median paired change was -9.80%. The new run was slower in one of six pairs. These measurements cannot isolate the effect of cache settings or DDL validation. Treat small changes cautiously, especially where run ranges overlap.

## Reproduction

Use a Windows PowerShell session with SQLite 3.54.1 and UCRT64 GCC on PATH. Build the two Rust releases separately. The example below runs one sample set for the current checkout. For the paired comparison, repeat the Rust build in a separate v0.10.0 checkout and rotate the three binaries as described above. The additional locking and lending runs here use v0.11.0. The order of each trio follows the six permutations of the listed binaries in lexicographic order by position. The two TPC-H runs follow each round, starting with v0.10.0 in odd rounds and v0.11.0 in even rounds.

```powershell
$env:PATH = "C:\msys64\ucrt64\bin;$env:PATH"
New-Item -ItemType Directory -Force target/r11/tmp | Out-Null
$env:TMP = $env:TEMP = (Resolve-Path target/r11/tmp).Path
$env:SQLITE3_BIN = (Get-Command sqlite3.exe).Source
sqlite3 --version
gcc -O3 benchmarks/sqlite_c_bench.c -lsqlite3 -o target/r11/sqlite_c_bench.exe
cargo build --locked --offline --release -p sqlite-rs-core --example scorecard_v040 --example tpch_bench
$score = "target/release/examples/scorecard_v040.exe"
$env:SQLITE_RS_BENCH_LENDING = $env:SQLITE_RS_BENCH_EXCLUSIVE = $env:SQLITE_RS_MICRO = $null
foreach ($pair in 'delete full', 'wal normal', 'wal full') {
    $journal, $sync = $pair.Split(' ')
    & $score --journal-mode $journal --synchronous $sync
    target/r11/sqlite_c_bench.exe --journal-mode $journal --synchronous $sync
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
