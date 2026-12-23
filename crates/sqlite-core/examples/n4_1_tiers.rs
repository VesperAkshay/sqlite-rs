//! 4-tier index-seek microbenchmark & counter harness for Milestone N4.1.
//!
//! Tiers measured (`warmup = 3`, `measured = 11`):
//! - **T1**: Raw `sqlite_types::seek_index_range_with_metrics` over in-memory pages
//!   (1-page leaf, 2-level 2,000-row, 3-level 4096B tree, range `400..=700`, overflow keys).
//! - **T2**: `sqlite_pager::Pager::seek_index_range_with_metrics` over a warmed `PageCache`
//!   on the `scorecard_v030` `items(k)` index (`idx_items_k`, 2,000 rows).
//! - **T3**: Inside an active `db.with_transaction(|tx| ...)`:
//!   - **T3a**: `tx.seek_index_range` x1000 (isolating `WriteTransaction` + `Pager`).
//!   - **T3b**: `stmt.bind` + `stmt.reset` + `tx.query_prepared` x1000 (full SQL engine in tx).
//!
//! Run uninstrumented for timings:
//! ```sh
//! cargo run --locked --offline --release -p sqlite-rs-core --example n4_1_tiers
//! ```
//!
//! Run with `--features write-profile` for deterministic allocation & probe counters:
//! ```sh
//! cargo run --locked --offline --release -p sqlite-rs-core --features write-profile --example n4_1_tiers
//! ```

#![forbid(unsafe_code)]
#![allow(clippy::cast_precision_loss)]

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use sqlite_core::__internal::TransactionManager;
use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, PageSize, Value};
use sqlite_pager::Pager;
use sqlite_types::{
    BtreePageType, BtreeScanMetrics, Collation, IndexColumnSpec, IndexRangeBound,
    decode_btree_page, plan_index_insert, seek_index_range_with_metrics,
};

type BenchDb = Database<DatabaseFile, FileJournalStore>;

const PAGE_SIZE: usize = 4096;
const WARMUP_RUNS: usize = 3;
const MEASURED_RUNS: usize = 11;
const SCORECARD_ROWS: i64 = 2_000;

struct InMemIndexTree {
    root_page: u32,
    next_free_page: u32,
    pages: HashMap<u32, Vec<u8>>,
    specs: Vec<IndexColumnSpec>,
}

impl InMemIndexTree {
    fn new(specs: Vec<IndexColumnSpec>) -> Self {
        let mut root = vec![0_u8; PAGE_SIZE];
        root[0] = BtreePageType::LeafIndex as u8;
        let cap = u16::try_from(PAGE_SIZE).expect("page size fits u16");
        root[5..7].copy_from_slice(&cap.to_be_bytes());
        let mut pages = HashMap::new();
        pages.insert(2, root);
        Self {
            root_page: 2,
            next_free_page: 3,
            pages,
            specs,
        }
    }

    fn insert(&mut self, entry_values: &[Value]) {
        let plan = plan_index_insert(
            self.root_page,
            PAGE_SIZE,
            self.next_free_page,
            &self.specs,
            false,
            entry_values,
            |p| {
                self.pages
                    .get(&p)
                    .map(Vec::as_slice)
                    .ok_or(sqlite_types::BtreeError::InvalidPageReference(p))
            },
        )
        .expect("plan_index_insert");

        for (p, bytes) in plan.allocated_pages {
            self.pages.insert(p, bytes);
            if p >= self.next_free_page {
                self.next_free_page = p + 1;
            }
        }
        for (p, bytes) in plan.modified_pages {
            self.pages.insert(p, bytes);
        }
    }

    fn seek(
        &self,
        eq_prefix: &[Value],
        range_lower: Option<&IndexRangeBound>,
        range_upper: Option<&IndexRangeBound>,
        reverse: bool,
    ) -> (Vec<Vec<Value>>, BtreeScanMetrics) {
        let mut metrics = BtreeScanMetrics::default();
        let entries = seek_index_range_with_metrics(
            self.root_page,
            PAGE_SIZE,
            &self.specs,
            eq_prefix,
            range_lower,
            range_upper,
            reverse,
            |p| {
                self.pages
                    .get(&p)
                    .map(Vec::as_slice)
                    .ok_or(sqlite_types::BtreeError::InvalidPageReference(p))
            },
            &mut metrics,
        )
        .expect("seek_index_range_with_metrics");
        (entries, metrics)
    }

    fn tree_height(&self) -> usize {
        let mut height = 1;
        let mut page_num = self.root_page;
        loop {
            let page = &self.pages[&page_num];
            let decoded = decode_btree_page(page, page_num).expect("decode page");
            match decoded.page_type {
                BtreePageType::LeafIndex => return height,
                BtreePageType::InteriorIndex => {
                    height += 1;
                    let first_ptr = decoded.cell_pointers[0] as usize;
                    page_num = u32::from_be_bytes(
                        page[first_ptr..first_ptr + 4]
                            .try_into()
                            .expect("child ptr"),
                    );
                }
                other => panic!("unexpected page type {other:?}"),
            }
        }
    }
}

struct TimingStats {
    median: f64,
    min: f64,
    max: f64,
    iqr: f64,
}

fn summarize_ns(samples: &[u128]) -> TimingStats {
    let mut ms: Vec<f64> = samples.iter().map(|&ns| ns as f64 / 1_000_000.0).collect();
    ms.sort_by(f64::total_cmp);
    let n = ms.len();
    let median = ms[n / 2];
    let q1 = ms[n / 4];
    let q3 = ms[(3 * n) / 4];
    TimingStats {
        median,
        min: ms[0],
        max: ms[n - 1],
        iqr: q3 - q1,
    }
}

fn run_tier(label: &str, mut op: impl FnMut() -> (u64, u64)) {
    let mut times = Vec::with_capacity(MEASURED_RUNS);
    let mut last_rows_examined = 0_u64;
    let mut last_pages = 0_u64;

    #[cfg(feature = "write-profile")]
    let mut last_profile = sqlite_core::__internal::write_profile::WriteProfileData::default();

    for iter in 0..(WARMUP_RUNS + MEASURED_RUNS) {
        #[cfg(feature = "write-profile")]
        sqlite_core::__internal::write_profile::reset_write_profile();

        let started = Instant::now();
        let (rows_ex, pg_count) = op();
        let elapsed = started.elapsed().as_nanos();

        #[cfg(feature = "write-profile")]
        let prof = sqlite_core::__internal::write_profile::snapshot_write_profile();

        if iter >= WARMUP_RUNS {
            times.push(elapsed);
            last_rows_examined = rows_ex;
            last_pages = pg_count;
            #[cfg(feature = "write-profile")]
            {
                last_profile = prof;
            }
        }
    }

    let s = summarize_ns(&times);
    println!(
        "{label:<28} med={:>8.4}ms  min={:>8.4}ms  max={:>8.4}ms  iqr={:>7.4}ms  pages={:<5} rows_ex={:<5}",
        s.median, s.min, s.max, s.iqr, last_pages, last_rows_examined
    );

    #[cfg(feature = "write-profile")]
    println!(
        "  [counters] calls={} pages={} probes={} dec_match={} dec_non_match={} payload_allocs={} payload_bytes={} ov_asm={}",
        last_profile.index_seek_calls,
        last_profile.index_seek_pages_visited,
        last_profile.index_seek_probes,
        last_profile.index_seek_decoded_matching,
        last_profile.index_seek_decoded_non_matching,
        last_profile.index_seek_payload_allocs,
        last_profile.index_seek_payload_bytes_copied,
        last_profile.index_seek_overflow_assemblies,
    );
}

struct TempDbDir {
    dir: PathBuf,
    db_path: PathBuf,
}

impl TempDbDir {
    fn new() -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_n41_tiers_{}_{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        let db_path = dir.join("bench.db");
        Self { dir, db_path }
    }
}

impl Drop for TempDbDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn setup_scorecard_db(db_path: &PathBuf) -> BenchDb {
    let mut db = Database::create(db_path, PageSize::new(4096).expect("4096")).expect("create db");
    db.execute(
        "PRAGMA journal_mode = DELETE;
         PRAGMA synchronous = FULL;
         CREATE TABLE categories (id INTEGER PRIMARY KEY, code TEXT, weight INTEGER);
         CREATE TABLE items (id INTEGER PRIMARY KEY, cat_id INTEGER, k INTEGER, val REAL, label TEXT);
         CREATE INDEX idx_cat_code ON categories(code);
         CREATE INDEX idx_items_k ON items(k);
         CREATE INDEX idx_items_cat ON items(cat_id);",
    )
    .expect("schema");

    let mut cat_stmt = db
        .prepare("INSERT INTO categories VALUES (?1, ?2, ?3);")
        .expect("prep cat");
    db.with_transaction(|tx| {
        for i in 1..=25_i64 {
            let code = format!("C{i:02}");
            cat_stmt.bind(1, i)?;
            cat_stmt.bind(2, code.as_str())?;
            cat_stmt.bind(3, i * 10)?;
            tx.execute_prepared(&mut cat_stmt)?;
        }
        Ok(())
    })
    .expect("seed cats");

    let mut item_stmt = db
        .prepare("INSERT INTO items VALUES (?1, ?2, ?3, ?4, ?5);")
        .expect("prep items");
    db.with_transaction(|tx| {
        let mut label_buf = String::with_capacity(16);
        for i in 1..=SCORECARD_ROWS {
            label_buf.clear();
            let _ = write!(label_buf, "item_{i}");
            let cat = (i % 25) + 1;
            let k = (i * 37) % 1000;
            let val = ((i % 500) as f64) * 1.5;
            item_stmt.bind(1, i)?;
            item_stmt.bind(2, cat)?;
            item_stmt.bind(3, k)?;
            item_stmt.bind(4, val)?;
            item_stmt.bind(5, label_buf.as_str())?;
            tx.execute_prepared(&mut item_stmt)?;
        }
        Ok(())
    })
    .expect("seed items");
    db.execute("ANALYZE;").expect("analyze");
    db
}

fn val_i64(v: &Value) -> i64 {
    match v {
        Value::Integer(n) => *n,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn run_t1_raw_benchmarks() {
    let int_spec = vec![IndexColumnSpec {
        collation: Collation::Binary,
        descending: false,
    }];

    // T1.1: 1-page leaf (60 entries)
    let mut single_leaf = InMemIndexTree::new(int_spec.clone());
    for i in 1..=60_i64 {
        single_leaf.insert(&[Value::Integer(i % 30), Value::Integer(i)]);
    }
    assert_eq!(single_leaf.tree_height(), 1);
    run_tier("t1_1page_x1000", || {
        let mut rows_ex = 0;
        let mut pg_visited = 0;
        let mut chk = 0_usize;
        for i in 0..1000_i64 {
            let k = i % 30;
            let (entries, m) = single_leaf.seek(&[Value::Integer(k)], None, None, false);
            rows_ex += m.rows_examined;
            pg_visited += m.index_pages_visited;
            chk += entries.len();
        }
        assert_eq!(chk, 2000);
        (rows_ex, pg_visited)
    });

    // T1.2: 2-level index (2,000 rows matching scorecard items(k))
    let mut two_level = InMemIndexTree::new(int_spec);
    for i in 1..=2000_i64 {
        two_level.insert(&[Value::Integer((i * 37) % 1000), Value::Integer(i)]);
    }
    assert_eq!(two_level.tree_height(), 2);
    run_tier("t1_2level_2000_x1000", || {
        let mut rows_ex = 0;
        let mut pg_visited = 0;
        let mut chk_rows = 0_i64;
        let mut chk_id = 0_i64;
        for i in 0..1000_i64 {
            let k = (i * 17) % 1000;
            let (entries, m) = two_level.seek(&[Value::Integer(k)], None, None, false);
            rows_ex += m.rows_examined;
            pg_visited += m.index_pages_visited;
            for e in &entries {
                chk_rows += 1;
                chk_id += val_i64(&e[1]);
            }
        }
        assert_eq!((chk_rows, chk_id), (2000, 2_001_000));
        (rows_ex, pg_visited)
    });
}

fn run_t1_deep_tree_seek() {
    // T1.3: 3-level 4096B index (20,000 rows with 40B text tag -> ~50B/entry -> height 3)
    let multi_spec = vec![
        IndexColumnSpec {
            collation: Collation::Binary,
            descending: false,
        },
        IndexColumnSpec {
            collation: Collation::Binary,
            descending: false,
        },
    ];
    let mut three_level = InMemIndexTree::new(multi_spec);
    let pad = "x".repeat(36);
    for i in 1..=20_000_i64 {
        three_level.insert(&[
            Value::Integer((i * 37) % 10_000),
            Value::Text(format!("{pad}_{i:05}")),
            Value::Integer(i),
        ]);
    }
    assert!(
        three_level.tree_height() >= 3,
        "expected height >= 3, got {}",
        three_level.tree_height()
    );
    run_tier("t1_3level_20k_x1000", || {
        let mut rows_ex = 0;
        let mut pg_visited = 0;
        let mut chk = 0_usize;
        for i in 0..1000_i64 {
            let k = (i * 17) % 10_000;
            let (entries, m) = three_level.seek(&[Value::Integer(k)], None, None, false);
            rows_ex += m.rows_examined;
            pg_visited += m.index_pages_visited;
            chk += entries.len();
        }
        assert_eq!(chk, 2000);
        (rows_ex, pg_visited)
    });
}

fn run_t1_range_2k() {
    let int_spec = vec![IndexColumnSpec {
        collation: Collation::Binary,
        descending: false,
    }];
    let mut two_level = InMemIndexTree::new(int_spec);
    for i in 1..=2000_i64 {
        two_level.insert(&[Value::Integer((i * 37) % 1000), Value::Integer(i)]);
    }
    let low = IndexRangeBound {
        value: Value::Integer(400),
        inclusive: true,
    };
    let high = IndexRangeBound {
        value: Value::Integer(700),
        inclusive: true,
    };
    run_tier("t1_range_400_700", || {
        let (entries, m) = two_level.seek(&[], Some(&low), Some(&high), false);
        assert_eq!(entries.len(), 602);
        (m.rows_examined, m.index_pages_visited)
    });
}

fn run_t1_overflow_seek() {
    // T1.5: Overflow key index seek (1,200B text keys on 4096B pages -> forces overflow)
    let text_spec = vec![IndexColumnSpec {
        collation: Collation::Binary,
        descending: false,
    }];
    let mut overflow_tree = InMemIndexTree::new(text_spec);
    let ov_keys: Vec<String> = (1..=200_i64)
        .map(|i| format!("ovkey_{i:04}_{}", "z".repeat(1200)))
        .collect();
    for (idx, k) in ov_keys.iter().enumerate() {
        overflow_tree.insert(&[
            Value::Text(k.clone()),
            Value::Integer(i64::try_from(idx + 1).expect("id")),
        ]);
    }
    run_tier("t1_overflow_x200", || {
        let mut rows_ex = 0;
        let mut pg_visited = 0;
        let mut chk = 0_i64;
        for (idx, k) in ov_keys.iter().enumerate() {
            let (entries, m) = overflow_tree.seek(&[Value::Text(k.clone())], None, None, false);
            rows_ex += m.rows_examined;
            pg_visited += m.index_pages_visited;
            assert_eq!(entries.len(), 1);
            chk += val_i64(&entries[0][1]) - i64::try_from(idx + 1).expect("id");
        }
        assert_eq!(chk, 0);
        (rows_ex, pg_visited)
    });
}

fn run_disk_tier_benchmarks() {
    let temp = TempDbDir::new();
    let db = setup_scorecard_db(&temp.db_path);
    let idx_k = db
        .catalog()
        .indexes_for_table("items")
        .into_iter()
        .find(|idx| idx.name == "idx_items_k")
        .expect("idx_items_k");
    let idx_root = idx_k.root_page;
    let idx_specs = idx_k.specs();
    drop(db);

    let mut pager_probe_vals = Vec::with_capacity(1000);
    for i in 0..1000_i64 {
        pager_probe_vals.push([Value::Integer((i * 17) % 1000)]);
    }

    run_t2_pager_tier(&temp.db_path, idx_root, &idx_specs, &pager_probe_vals);
    run_t3_tx_tiers(&temp.db_path, idx_root, &idx_specs, &pager_probe_vals);
}

fn run_t2_pager_tier(
    db_path: &PathBuf,
    idx_root: sqlite_core::__internal::PageId,
    idx_specs: &[IndexColumnSpec],
    pager_probe_vals: &[[Value; 1]],
) {
    // T2: Direct sqlite-pager cached seek over warmed PageCache
    let store = DatabaseFile::open(db_path).expect("open db file for pager");
    let pager = Pager::open(store, 256).expect("open pager");
    let _ = pager
        .seek_index_range(idx_root, idx_specs, &[Value::Integer(0)], None, None, false)
        .expect("warm");
    run_tier("t2_pager_cached_x1000", || {
        let mut rows_ex = 0;
        let mut pg_visited = 0;
        let mut chk_rows = 0_i64;
        let mut chk_id = 0_i64;
        for probe in pager_probe_vals {
            let (entries, m) = pager
                .seek_index_range_with_metrics(idx_root, idx_specs, probe, None, None, false)
                .expect("pager seek");
            rows_ex += m.rows_examined;
            pg_visited += m.index_pages_visited;
            for e in &entries {
                chk_rows += 1;
                chk_id += val_i64(&e[1]);
            }
        }
        assert_eq!((chk_rows, chk_id), (2000, 2_001_000));
        (rows_ex, pg_visited)
    });
}

fn run_t3_tx_tiers(
    db_path: &PathBuf,
    idx_root: sqlite_core::__internal::PageId,
    idx_specs: &[IndexColumnSpec],
    pager_probe_vals: &[[Value; 1]],
) {
    // T3a: WriteTransaction::seek_index_range_with_metrics inside one active tx
    let store_tm = DatabaseFile::open_read_write(db_path).expect("open db file for tm");
    let journal_tm = FileJournalStore::for_database(db_path);
    let mut tm = TransactionManager::open(store_tm, journal_tm, 256).expect("open tm");
    run_tier("t3a_tx_direct_seek_x1000", || {
        let mut rows_ex = 0;
        let mut pg_visited = 0;
        let tx = tm.begin().expect("begin write");
        let mut chk_rows = 0_i64;
        let mut chk_id = 0_i64;
        for probe in pager_probe_vals {
            let (entries, m) = tx
                .seek_index_range_with_metrics(idx_root, idx_specs, probe, None, None, false)
                .expect("tx seek");
            rows_ex += m.rows_examined;
            pg_visited += m.index_pages_visited;
            for e in &entries {
                chk_rows += 1;
                chk_id += val_i64(&e[1]);
            }
        }
        assert_eq!((chk_rows, chk_id), (2000, 2_001_000));
        tx.rollback().expect("rollback read-only tx");
        (rows_ex, pg_visited)
    });
    drop(tm);

    // T3b: PreparedStatement bind + reset + query_prepared inside one active tx
    let mut db = Database::open(db_path).expect("reopen db");
    let mut stmt = db
        .prepare("SELECT id, k FROM items WHERE k = ?1;")
        .expect("prepare point");
    run_tier("t3b_tx_prepared_x1000", || {
        let mut rows_ex = 0;
        let mut pg_visited = 0;
        db.with_transaction(|tx| {
            let mut chk_rows = 0_i64;
            let mut chk_id = 0_i64;
            let mut chk_k = 0_i64;
            for i in 0..1000_i64 {
                let k = (i * 17) % 1000;
                stmt.bind(1, k)?;
                let qr = tx.query_prepared(&mut stmt)?;
                let st = *tx.last_execution_stats();
                rows_ex += st.rows_examined;
                pg_visited += st.index_pages_visited;
                for row in &qr.rows {
                    chk_rows += 1;
                    chk_id += val_i64(&row[0]);
                    chk_k += val_i64(&row[1]);
                }
            }
            assert_eq!((chk_rows, chk_id, chk_k), (2000, 2_001_000, 999_000));
            Ok(())
        })
        .expect("t3b tx");
        (rows_ex, pg_visited)
    });
}

fn main() {
    println!(
        "=== N4.1 4-Tier Benchmark Harness (warmup={WARMUP_RUNS}, measured={MEASURED_RUNS}) ==="
    );
    run_t1_raw_benchmarks();
    run_t1_deep_tree_seek();
    run_t1_range_2k();
    run_t1_overflow_seek();
    run_disk_tier_benchmarks();
}
