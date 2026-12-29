# v0.12.0 Windows benchmark baseline

This comparison measures the cost of upgrading from v0.11.0 to v0.12.0 for applications that use WAL with `synchronous=NORMAL` and register no callbacks. It does not measure the new Unix DELETE + FULL directory sync, callback execution, or performance relative to the SQLite C API.

## Method

The v0.11.0 executable was built from `7b4d725`. The v0.12.0 executable was built from `94e07a8` with the release version applied. Both used the release profile, default features, a 4096-byte page size and normal locking. All runs completed their built-in verification checks.

On Windows x86-64, the process was pinned to logical CPU 2. Six pairs alternated which version ran first. Each workload had three warmups and eleven timed samples per run. Times below are medians of the six run medians in milliseconds. Change is the median of the six paired time changes, so it can differ from the ratio of the displayed times. Negative values indicate less elapsed time. The ranges show variation across runs, not confidence intervals.

| Workload | v0.11.0 ms | v0.12.0 ms | Paired change | v0.12.0 faster | v0.12.0 range (ms) |
|---|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 30.8975 | 30.4455 | +1.1% | 3/6 | 29.273–33.349 |
| `prepared_batch_insert_2000` | 10.9615 | 10.7250 | -1.9% | 6/6 | 10.564–10.773 |
| `prepared_insert_2000_0idx` | 3.9355 | 4.1215 | +4.4% | 1/6 | 3.914–6.229 |
| `prepared_insert_2000_1idx` | 8.8905 | 8.9145 | -1.9% | 4/6 | 8.461–10.174 |
| `prepared_insert_2000_2idx` | 10.9760 | 10.9225 | -0.3% | 3/6 | 10.494–12.001 |
| `prepared_update_500_indexed` | 6.4145 | 6.3460 | -1.9% | 4/6 | 6.067–6.516 |
| `prepared_delete_500_indexed` | 5.1515 | 5.2755 | +1.6% | 2/6 | 5.059–5.459 |
| `prepared_indexed_point_x200` | 9.3400 | 9.2400 | -1.1% | 5/6 | 9.137–9.611 |
| `prepared_point_x1000_in_tx` | 2.8865 | 2.9345 | +0.3% | 2/6 | 2.862–6.720 |
| `table_scan_count` | 0.2015 | 0.2005 | -0.7% | 4/6 | 0.199–0.203 |
| `indexed_range_between` | 0.1810 | 0.1805 | -0.5% | 3/6 | 0.180–0.184 |
| `inner_join_indexed` | 0.0510 | 0.0510 | +0.0% | 0/6 | 0.051–0.051 |
| `aggregate_group_by` | 0.6195 | 0.6060 | -1.9% | 5/6 | 0.601–0.682 |
| `create_index_2000` | 6.9735 | 6.7735 | -2.3% | 3/6 | 6.504–7.946 |
| `vacuum_after_50pct_delete` | 7.2830 | 7.2895 | -2.0% | 4/6 | 6.831–7.410 |
| `wal_checkpoint_truncate` | 4.5170 | 4.8075 | +2.3% | 0/6 | 4.127–6.178 |

## Reproduction

Build once in each tagged checkout, then alternate the two executables with the same CPU affinity and storage location. Use a quiet host and compare within pairs. Do not compare absolute times directly with earlier reports collected under different machine loads.

```powershell
cargo build --release --locked --offline -p sqlite-rs-core --example scorecard_v040
(Get-Process -Id $PID).ProcessorAffinity = [IntPtr]4
.\target\release\examples\scorecard_v040.exe --journal-mode wal --synchronous normal
```
