# Release Candidate `v0.3.0` (`0.3.0-dev` @ `1ad4db4`) Scorecard & Verification Baseline

Recorded for Milestone N3.6 release-validation across writes, reads, point lookups, joins, aggregations, `CREATE INDEX`, and `VACUUM` using identical SQL, schemas, transaction boundaries, prepared-statement reuse, `4096`-byte pages, `PRAGMA journal_mode = DELETE`, and `PRAGMA synchronous = FULL` on both `sqlite-rs` (uninstrumented `--release`) and SQLite `3.55.0` C API ([`sqlite_c_bench.c`](sqlite_c_bench.c)).

> **Status Note (N3.6 Release Gate):** Measured on top of committed N3.5-B HEAD (`1ad4db4`, `0.3.0-dev`). Earlier archives ([`baseline-v0.2.0.md`](baseline-v0.2.0.md), [`baseline-n3.3-write-path.md`](baseline-n3.3-write-path.md), [`n3.4a-index-raw-cells.md`](n3.4a-index-raw-cells.md), [`n3.4b-statement-undo.md`](n3.4b-statement-undo.md), [`n3.5a-table-append-seek.md`](n3.5a-table-append-seek.md), [`n3.5b-commit-coalescing.md`](n3.5b-commit-coalescing.md)) remain strictly unmodified.

---

## 1. Environment & Build Configuration

- **OS:** Microsoft Windows NT `10.0.26300.0` (`Win32NT`, `x86_64`)
- **CPU:** `Intel64 Family 6 Model 191 Stepping 2, GenuineIntel` (`10` logical processors)
- **Rust toolchain:** `rustc 1.100.0 (0ef1bc386 2026-11-09)`
- **Rust build flags:** `--locked --offline --release` (`Cargo.toml`: `lto = "thin"`, `codegen-units = 1`, `panic = "abort"`)
- **C compiler & flags:** `gcc.exe (Rev7, Built by MSYS2 project) 16.2.0` with `-O2 -Wall -Wextra -Iupstream/sqlite-build`
- **Reference C SQLite:** `3.55.0 2026-11-28 12:47:01 5491979ad2761cba64f599d79690391231c7037c32393ce0e6fb9bf1c379alt1 (64-bit)` compiled from `upstream/sqlite-build/sqlite3.c`
- **Sampling protocol:** `warmup = 3`, `measured = 11` per workload. From the sorted `11`-sample array: `Min = s[0]`, `Q1 = s[2]`, `Median = s[5]`, `Q3 = s[8]`, `Max = s[10]`, `IQR = Q3 - Q1`.
- **Execution commands (pre-built binaries run back-to-back):**
  - `crates/sqlite-core/examples/scorecard_v030.rs` (uninstrumented `--release`)
  - `benchmarks/sqlite_c_bench.c` (`sqlite_c_bench.exe`, compiled to scratch dir)
  - `cargo run --locked --offline --release -p sqlite-core --features write-profile --example scorecard_v030` (API call telemetry)

---

## 2. Equivalence Audit (Rust `scorecard_v030.rs` vs. C `sqlite_c_bench.c`)

1. **Durability & Page Geometry:** Both engines run on disk files in temp storage with `page_size = 4096`, `PRAGMA journal_mode = DELETE`, and `PRAGMA synchronous = FULL`.
2. **Schema A (Workloads 1–7, 14–15):** `items (id INTEGER PRIMARY KEY, category_id INTEGER NOT NULL, score INTEGER NOT NULL, name TEXT NOT NULL)`, with `0`, `1` (`idx_items_cat_score ON items(category_id, score)`), or `2` (`+ idx_items_name ON items(name)`) indexes. Fresh database per run (`warmup=3`, `measured=11`).
   - `batch_insert_2000`: Identical `BEGIN; 2000 × INSERT ...; COMMIT;` multi-statement SQL string via `db.execute` vs `sqlite3_exec`.
   - `prepared_batch_insert_2000` & `prepared_insert_2000_{0idx,1idx,2idx}`: Identical `INSERT INTO items (id, category_id, score, name) VALUES (?1, ?2, ?3, ?4);` prepared inside timed span, `BEGIN;`, `2,000` bind/step/reset cycles, `COMMIT;`, finalize/drop.
   - `prepared_update_500_indexed`: Pre-seeded `2,000` rows + `ANALYZE;`; timed `prepare("UPDATE items SET score = score + ?1 WHERE id <= ?2;")`, bind `(1000, 500)`, `BEGIN;`, step/reset, `COMMIT;`, finalize/drop.
   - `prepared_delete_500_indexed`: Pre-seeded `2,000` rows + `ANALYZE;`; timed `prepare("DELETE FROM items WHERE id <= ?1;")`, bind `(500)`, `BEGIN;`, step/reset, `COMMIT;`, finalize/drop.
   - `create_index_2000`: Pre-seeded `2,000` rows (0 indexes, no `ANALYZE`); timed `CREATE INDEX idx_items_cat_score ON items (category_id, score);`.
   - `vacuum_after_50pct_delete`: Pre-seeded `2,000` rows (`2` indexes + `ANALYZE`), `DELETE FROM items WHERE id <= 1000;` in setup; timed `VACUUM;`.
3. **Schema B (Workloads 8–13):** `categories (25 rows, idx_cat_code)` + `items (2,000 rows, idx_items_k, idx_items_cat)` + `ANALYZE;` on a single seeded DB kept open across `warmup=3` + `measured=11`. Both engines prepare the `SELECT` statement once outside the timed window and consume all returned rows/columns inside the timed loop before `reset()`:
   - `prepared_indexed_point_x200`: `200` autocommit `SELECT id, k FROM items WHERE k = ?1;` executions (`k = (i * 17) % 1000`).
   - `prepared_point_x1000_in_tx`: Explicit `BEGIN;`, `1,000` `SELECT id, k FROM items WHERE k = ?1;` executions (`k = (i * 17) % 1000`), `COMMIT;` — isolating B-tree/executor cost from per-query OS lock syscalls.
   - `table_scan_count`, `indexed_range_between`, `inner_join_indexed`, `aggregate_group_by`: Identical SQL, parameterless single prepared query step+reset draining all rows/columns.

---

## 3. Complete C-API Scorecard (`warmup = 3`, `measured = 11`)

`Ratio` = `sqlite-rs Median / SQLite 3.55.0 C Median` (`< 1.00x` means `sqlite-rs` is faster; `> 1.00x` means SQLite C is faster). All timings in milliseconds (`ms`).

| Workload | `sqlite-rs` Med | `rs` Min / Max | `rs` IQR | SQLite C Med | `C` Min / Max | `C` IQR | Ratio (`rs / C`) |
|---|---:|---|---:|---:|---|---:|---:|
| `batch_insert_2000` | **11.373** | 10.888 / 15.217 | 1.445 | 6.212 | 4.873 / 9.407 | 1.914 | **1.83x** |
| `prepared_batch_insert_2000` | **6.697** | 6.403 / 8.299 | 1.094 | 3.414 | 3.115 / 4.012 | 0.372 | **1.96x** |
| `prepared_insert_2000_0idx` | **2.487** | 2.073 / 3.787 | 0.804 | 2.016 | 1.887 / 2.563 | 0.479 | **1.23x** |
| `prepared_insert_2000_1idx` | **4.324** | 4.195 / 4.881 | 0.409 | 2.581 | 2.353 / 3.072 | 0.242 | **1.68x** |
| `prepared_insert_2000_2idx` | **6.522** | 6.318 / 7.456 | 0.271 | 3.061 | 2.964 / 4.205 | 0.207 | **2.13x** |
| `prepared_update_500_indexed` | **4.758** | 4.313 / 6.327 | 0.738 | 1.709 | 1.595 / 2.256 | 0.158 | **2.78x** |
| `prepared_delete_500_indexed` | **3.511** | 3.217 / 4.615 | 0.702 | 1.734 | 1.596 / 2.243 | 0.236 | **2.02x** |
| `prepared_indexed_point_x200` | **17.835** | 17.113 / 23.048 | 2.231 | 22.796 | 19.625 / 34.864 | 4.559 | **`0.78x`** |
| `prepared_point_x1000_in_tx` | **35.387** | 29.982 / 54.624 | 5.133 | 0.409 | 0.397 / 0.648 | 0.049 | **86.52x** |
| `table_scan_count` | **0.241** | 0.220 / 0.398 | 0.046 | 0.159 | 0.145 / 0.473 | 0.083 | **1.52x** |
| `indexed_range_between` | **0.224** | 0.209 / 0.375 | 0.099 | 0.136 | 0.129 / 0.342 | 0.049 | **1.65x** |
| `inner_join_indexed` | **0.106** | 0.100 / 0.137 | 0.008 | 0.108 | 0.095 / 0.131 | 0.014 | **`0.98x`** |
| `aggregate_group_by` | **0.328** | 0.228 / 0.432 | 0.139 | 0.372 | 0.365 / 0.515 | 0.008 | **`0.88x`** |
| `create_index_2000` | **3.911** | 3.459 / 5.122 | 0.607 | 1.735 | 1.393 / 3.631 | 0.391 | **2.25x** |
| `vacuum_after_50pct_delete` | **4.635** | 4.315 / 5.407 | 0.702 | 2.264 | 1.768 / 2.590 | 0.615 | **2.05x** |

> **Point Lookup Isolation & Root-Cause Audit (`x200` autocommit vs. `x1000` in-tx):** Under autocommit (`prepared_indexed_point_x200`), both engines are dominated by per-query Windows shared-lock/change-counter syscalls (~`89 µs/query` in Rust vs ~`114 µs/query` in C), leaving `sqlite-rs` `1.28x` faster (`0.78x`). Inside a single transaction (`prepared_point_x1000_in_tx`), eliminating per-query OS lock overhead drops SQLite C to `0.409 ms` (`~0.41 µs/query`) while `sqlite-rs` spends `35.387 ms` (`~35.4 µs/query`). Harness equivalence audit confirmed `scorecard_v030.rs` and `sqlite_c_bench.c` run identical single-transaction prepared covering-index lookups with zero commits/syncs (`0` journal writes, `0` commits). The `~35.4 µs/lookup` cost is a genuine engine read-path limitation in `crates/sqlite-types/src/btree/cursor.rs` (`seek_index_range_page` -> `seek_interior_range_entries` / `seek_leaf_range_entries`): on every index seek, it eagerly copies all cell local payloads on each visited interior and leaf page (~`280–330` cells per leaf page in `idx_items_k`) into heap `Vec`s and decodes every record on the page before scanning sequentially, rather than binary-searching cell pointers in place on `&[u8]`. Per N3.6 release-gate rules, engine read-path code was left untouched and this optimization is deferred to `v0.4.0`.

---

## 4. Mandatory Post-Benchmark Correctness Verification (Outside Timed Window)

Both `scorecard_v030.rs` and `sqlite_c_bench.c` asserted exact state equivalence on every run:

| Workload(s) | Verified Output / State (Rust & C Identical) | Integrity & Shrink Checks |
|---|---|---|
| `batch_insert_2000`, `prepared_batch_insert_2000`, `prepared_insert_2000_{0,1,2}idx` | `COUNT(*) = 2000`, `SUM(id) = 2001000`, `SUM(category_id) = 21000`, `SUM(score) = 999000` | `PRAGMA integrity_check == "ok"` |
| `prepared_update_500_indexed` | `WHERE id <= 500`: `COUNT(*) = 500`, `SUM(score) = 751250`; All: `COUNT(*) = 2000`, `SUM(score) = 1499000` | `PRAGMA integrity_check == "ok"` |
| `prepared_delete_500_indexed` | `COUNT(*) = 1500`, `MIN(id) = 501`, `MAX(id) = 2000`, `SUM(score) = 747750` | `PRAGMA integrity_check == "ok"` |
| `prepared_indexed_point_x200` | `rows = 400`, `sum_id = 397800`, `sum_k = 184600` | Seed DB `integrity_check == "ok"` |
| `prepared_point_x1000_in_tx` | `rows = 2000`, `sum_id = 2001000`, `sum_k = 999000` | Seed DB `integrity_check == "ok"` |
| `table_scan_count` | `COUNT(*) = 1332`, `SUM(val) = 665334.0` | Seed DB `integrity_check == "ok"` |
| `indexed_range_between` | `rows = 602`, `sum_id = 599300`, `sum_k = 331100` | Seed DB `integrity_check == "ok"` |
| `inner_join_indexed` | `COUNT(*) = 80` | Seed DB `integrity_check == "ok"` |
| `aggregate_group_by` | `groups = 25`, `sum_cat_id = 325`, `sum_cnt = 2000`, `sum(SUM(val)) = 748500.0`, `sum(AVG(val)) = 9356.250` | Seed DB `integrity_check == "ok"` |
| `create_index_2000` | `idx_items_cat_score` present in `sqlite_schema` and `PRAGMA index_list(items)`; indexed lookup `(category_id=5 AND score>=500)` -> `(50, 49200, 37400)` | `PRAGMA integrity_check == "ok"` |
| `vacuum_after_50pct_delete` | `COUNT(*) = 1000`, `MIN(id) = 1001`, `MAX(id) = 2000`, `SUM(id) = 1500500`, `SUM(score) = 499500`; `PRAGMA freelist_count`: Rust `13 -> 0`, C `9 -> 0` | Physical file size shrank: Rust `163840 -> 94208` bytes (`-42.5%`), C `131072 -> 77824` bytes (`-40.6%`); `integrity_check == "ok"` |

---

## 5. `--features write-profile` API Call Telemetry (Median Runs)

> **Scope Note:** `commit_write_calls`, `commit_contiguous_runs`, and `journal_append_calls` count `WritablePageStore` (`write_page`/`write_contiguous_pages`) and `JournalStore::append` API calls (`Write::write_all`), not guaranteed OS `write` syscalls.

| Workload | `dirty_pages` | `commit_write_calls` | `commit_contiguous_runs` | `journal_append_calls` | `j_bytes` | `j_syncs` | `db_sync_calls` | `undo_copies` | `undo_patch_ops` | `index_cmps` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 39 | 1 | 1 | 1 | 17,440 | 2 | 1 | 87 | 5,965 | 37,159 |
| `prepared_batch_insert_2000` | 39 | 1 | 1 | 1 | 17,440 | 2 | 1 | 87 | 5,965 | 37,159 |
| `prepared_insert_2000_0idx` | 13 | 1 | 1 | 1 | 9,232 | 2 | 1 | 21 | 1,989 | 0 |
| `prepared_insert_2000_1idx` | 22 | 1 | 1 | 1 | 13,336 | 2 | 1 | 42 | 3,981 | 19,169 |
| `prepared_insert_2000_2idx` | 39 | 1 | 1 | 1 | 17,440 | 2 | 1 | 87 | 5,965 | 37,159 |
| `prepared_update_500_indexed` | 17 | 7 | 7 | 1 | 58,480 | 2 | 1 | 14 | 0 | 10,277 |
| `prepared_delete_500_indexed` | 20 | 3 | 3 | 1 | 83,104 | 2 | 1 | 20 | 0 | 9,933 |
| `create_index_2000` | 10 | 2 | 2 | 1 | 5,128 | 2 | 1 | 2 | 357 | 19,169 |
| `vacuum_after_50pct_delete` | 23 | 1 | 1 | 1 | 165,184 | 2 | 1 | 6 | 778 | 16,599 |

---

## 6. Cumulative Progression: N3.3 -> N3.4 -> N3.5 -> N3.6 (`sqlite-rs` Uninstrumented Medians, ms)

| Workload | N3.3 Baseline | N3.4-A | N3.4-B | N3.5-A | N3.5-B | N3.6 Scorecard | Total vs N3.3 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `batch_insert_2000` | 15.531 | 11.845 | 11.387 | 11.270 | 11.238 | **11.373** | **`-26.8%` (`1.37x`)** |
| `prepared_batch_insert_2000` | 10.111 | 7.852 | 7.342 | 7.277 | 6.800 | **6.697** | **`-33.8%` (`1.51x`)** |
| `prepared_insert_2000_0idx` | 4.569 | 2.681 | 2.593 | 2.451 | 2.234 | **2.487** | **`-45.6%` (`1.84x`)** |
| `prepared_insert_2000_1idx` | 7.644 | 5.050 | 5.179 | 4.384 | 4.708 | **4.324** | **`-43.4%` (`1.77x`)** |
| `prepared_insert_2000_2idx` | 12.683 | 7.791 | 7.118 | 6.746 | 7.602 | **6.522** | **`-48.6%` (`1.94x`)** |
| `prepared_update_500_indexed` | 34.247 | 9.494 | 8.299 | 4.864 | 5.483 | **4.758** | **`-86.1%` (`7.20x`)** |
| `prepared_delete_500_indexed` | 29.290 | 5.368 | 5.564 | 3.923 | 3.541 | **3.511** | **`-88.0%` (`8.34x`)** |

*Note: N3.3–N3.5-B columns used `warmup=2, measured=7`; N3.6 uses `warmup=3, measured=11` across all 15 workloads.*
