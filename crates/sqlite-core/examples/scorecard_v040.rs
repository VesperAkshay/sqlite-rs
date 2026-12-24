//! Full v0.4.0 Dual-Mode Release Scorecard benchmark harness for `sqlite-rs` (Milestone N4.5).
//!
//! Mirrors `benchmarks/sqlite_c_bench.c` identically across:
//! - Suite A: `PRAGMA journal_mode = DELETE`, `PRAGMA synchronous = FULL` (15 workloads)
//! - Suite B: `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, `PRAGMA wal_autocheckpoint = 1000` (16 workloads)
//! - Suite C: `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = FULL`, `PRAGMA wal_autocheckpoint = 1000` (16 workloads)
//!
//! Run uninstrumented for official release scorecard timings:
//! ```sh
//! cargo run --locked --offline --release -p sqlite-rs-core --example scorecard_v040 -- --journal-mode delete --synchronous full
//! cargo run --locked --offline --release -p sqlite-rs-core --example scorecard_v040 -- --journal-mode wal --synchronous normal
//! cargo run --locked --offline --release -p sqlite-rs-core --example scorecard_v040 -- --journal-mode wal --synchronous full
//! ```
//!
//! Run with write-path API-call attribution telemetry:
//! ```sh
//! Set SQLITE_RS_MICRO=1 to restrict the instrumented run to reads, joins and range writes.
//! cargo run --locked --offline --release -p sqlite-rs-core --features write-profile --example scorecard_v040 -- --journal-mode wal --synchronous normal
//! ```

#![forbid(unsafe_code)]
#![allow(clippy::cast_precision_loss)]

use std::fmt::Write as _;
use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, ExecutionResult, PageSize, TransactionIoStats, Value};

type BenchDb = Database<DatabaseFile, FileJournalStore>;

const ROW_COUNT: i64 = 2_000;
const MUTATE_CUTOFF: i64 = 500;
const VACUUM_DELETE_CUTOFF: i64 = 1_000;
const WARMUP_RUNS: usize = 3;
const MEASURED_RUNS: usize = 11;

#[derive(Clone, Copy)]
struct BenchConfig {
    is_wal: bool,
    sync_normal: bool,
}

#[derive(Clone)]
struct RunSample {
    wall_ns: u128,
    io: TransactionIoStats,
    #[cfg(feature = "write-profile")]
    profile: sqlite_core::__internal::write_profile::WriteProfileData,
    verify_note: String,
}

#[derive(Clone, Copy)]
enum WorkloadKind {
    BatchInsert2000,
    PreparedBatchInsert2000,
    PreparedInsert2000_0Idx,
    PreparedInsert2000_1Idx,
    PreparedInsert2000_2Idx,
    PreparedUpdate500Indexed,
    PreparedDelete500Indexed,
    PreparedIndexedPointX200,
    PreparedPointX1000InTx,
    TableScanCount,
    IndexedRangeBetween,
    InnerJoinIndexed,
    AggregateGroupBy,
    CreateIndex2000,
    VacuumAfter50PctDelete,
    WalCheckpointTruncate,
}

impl WorkloadKind {
    const DELETE_ALL: [Self; 15] = [
        Self::BatchInsert2000,
        Self::PreparedBatchInsert2000,
        Self::PreparedInsert2000_0Idx,
        Self::PreparedInsert2000_1Idx,
        Self::PreparedInsert2000_2Idx,
        Self::PreparedUpdate500Indexed,
        Self::PreparedDelete500Indexed,
        Self::PreparedIndexedPointX200,
        Self::PreparedPointX1000InTx,
        Self::TableScanCount,
        Self::IndexedRangeBetween,
        Self::InnerJoinIndexed,
        Self::AggregateGroupBy,
        Self::CreateIndex2000,
        Self::VacuumAfter50PctDelete,
    ];

    const WAL_ALL: [Self; 16] = [
        Self::BatchInsert2000,
        Self::PreparedBatchInsert2000,
        Self::PreparedInsert2000_0Idx,
        Self::PreparedInsert2000_1Idx,
        Self::PreparedInsert2000_2Idx,
        Self::PreparedUpdate500Indexed,
        Self::PreparedDelete500Indexed,
        Self::PreparedIndexedPointX200,
        Self::PreparedPointX1000InTx,
        Self::TableScanCount,
        Self::IndexedRangeBetween,
        Self::InnerJoinIndexed,
        Self::AggregateGroupBy,
        Self::CreateIndex2000,
        Self::VacuumAfter50PctDelete,
        Self::WalCheckpointTruncate,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::BatchInsert2000 => "batch_insert_2000",
            Self::PreparedBatchInsert2000 => "prepared_batch_insert_2000",
            Self::PreparedInsert2000_0Idx => "prepared_insert_2000_0idx",
            Self::PreparedInsert2000_1Idx => "prepared_insert_2000_1idx",
            Self::PreparedInsert2000_2Idx => "prepared_insert_2000_2idx",
            Self::PreparedUpdate500Indexed => "prepared_update_500_indexed",
            Self::PreparedDelete500Indexed => "prepared_delete_500_indexed",
            Self::PreparedIndexedPointX200 => "prepared_indexed_point_x200",
            Self::PreparedPointX1000InTx => "prepared_point_x1000_in_tx",
            Self::TableScanCount => "table_scan_count",
            Self::IndexedRangeBetween => "indexed_range_between",
            Self::InnerJoinIndexed => "inner_join_indexed",
            Self::AggregateGroupBy => "aggregate_group_by",
            Self::CreateIndex2000 => "create_index_2000",
            Self::VacuumAfter50PctDelete => "vacuum_after_50pct_delete",
            Self::WalCheckpointTruncate => "wal_checkpoint_truncate",
        }
    }

    const fn index_count(self) -> usize {
        match self {
            Self::PreparedInsert2000_0Idx | Self::CreateIndex2000 => 0,
            Self::PreparedInsert2000_1Idx => 1,
            _ => 2,
        }
    }

    const fn is_read_workload(self) -> bool {
        matches!(
            self,
            Self::PreparedIndexedPointX200
                | Self::PreparedPointX1000InTx
                | Self::TableScanCount
                | Self::IndexedRangeBetween
                | Self::InnerJoinIndexed
                | Self::AggregateGroupBy
        )
    }
}

struct TempDbDir {
    dir: PathBuf,
    db_path: PathBuf,
}

impl TempDbDir {
    fn new(tag: &str, iter: usize) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_v040_{tag}_{}_{}_{}",
            std::process::id(),
            iter,
            nanos
        ));
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("bench.db");
        Self { dir, db_path }
    }
}

impl Drop for TempDbDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn val_i64(v: &Value) -> i64 {
    match *v {
        Value::Integer(n) => n,
        _ => panic!("expected Integer value, got {v:?}"),
    }
}

fn val_f64(v: &Value) -> f64 {
    match *v {
        Value::Real(r) => r,
        Value::Integer(n) => n as f64,
        _ => panic!("expected numeric value, got {v:?}"),
    }
}

fn val_text(v: &Value) -> &str {
    match v {
        Value::Text(s) => s.as_str(),
        _ => panic!("expected Text value, got {v:?}"),
    }
}

fn apply_pragmas(db: &mut BenchDb, cfg: BenchConfig) {
    if cfg.is_wal {
        let qr = db
            .query("PRAGMA journal_mode = WAL;")
            .expect("set journal_mode=WAL");
        assert_eq!(val_text(&qr.rows[0][0]), "wal");
        db.execute("PRAGMA wal_autocheckpoint = 1000;")
            .expect("set wal_autocheckpoint");
    } else {
        let qr = db
            .query("PRAGMA journal_mode = DELETE;")
            .expect("set journal_mode=DELETE");
        assert_eq!(val_text(&qr.rows[0][0]), "delete");
    }
    if cfg.sync_normal {
        if std::env::var_os("SQLITE_RS_BENCH_EXCLUSIVE").is_some() {
            db.execute("PRAGMA locking_mode=EXCLUSIVE;")
                .expect("set locking_mode");
        }
        db.execute("PRAGMA synchronous = NORMAL;")
            .expect("set synchronous=NORMAL");
    } else {
        db.execute("PRAGMA synchronous = FULL;")
            .expect("set synchronous=FULL");
    }
}

fn verify_journal_mode(db: &mut BenchDb, cfg: BenchConfig, ctx: &str) {
    let qr = db
        .query("PRAGMA journal_mode;")
        .expect("query journal_mode");
    let expected = if cfg.is_wal { "wal" } else { "delete" };
    assert_eq!(
        val_text(&qr.rows[0][0]),
        expected,
        "{ctx}: journal_mode mismatch"
    );
}

fn verify_integrity_ok(db: &mut BenchDb, cfg: BenchConfig, ctx: &str) {
    let qr = db
        .query("PRAGMA integrity_check;")
        .expect("integrity_check");
    assert_eq!(qr.rows.len(), 1, "{ctx}: expected 1 integrity row");
    assert_eq!(
        val_text(&qr.rows[0][0]),
        "ok",
        "{ctx}: PRAGMA integrity_check failed"
    );
    verify_journal_mode(db, cfg, ctx);
}

fn setup_schema_a(db: &mut BenchDb, cfg: BenchConfig, index_count: usize) {
    apply_pragmas(db, cfg);
    db.execute(
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            category_id INTEGER NOT NULL,
            score INTEGER NOT NULL,
            name TEXT NOT NULL
        );",
    )
    .expect("create items table");
    if index_count >= 1 {
        db.execute("CREATE INDEX idx_items_cat_score ON items (category_id, score);")
            .expect("create idx_items_cat_score");
    }
    if index_count >= 2 {
        db.execute("CREATE INDEX idx_items_name ON items (name);")
            .expect("create idx_items_name");
    }
}

fn run_prepared_inserts_a(db: &mut BenchDb) {
    let mut stmt = db
        .prepare("INSERT INTO items (id, category_id, score, name) VALUES (?1, ?2, ?3, ?4);")
        .expect("prepare insert");
    db.with_transaction(|tx| {
        let mut name_buf = String::with_capacity(16);
        for i in 1..=ROW_COUNT {
            name_buf.clear();
            let _ = write!(name_buf, "item_{i:04}");
            let cat = (i % 20) + 1;
            let score = (i * 37) % 1000;
            stmt.bind(1, i)?;
            stmt.bind(2, cat)?;
            stmt.bind(3, score)?;
            stmt.bind(4, name_buf.as_str())?;
            let res = tx.execute_prepared(&mut stmt)?;
            assert!(matches!(res, ExecutionResult::RowsAffected(1)));
        }
        Ok(())
    })
    .expect("commit insert tx");
}

fn seed_schema_a(db: &mut BenchDb, run_analyze: bool) {
    run_prepared_inserts_a(db);
    if run_analyze {
        db.execute("ANALYZE;").expect("analyze schema a");
    }
}

fn setup_and_seed_schema_b(db: &mut BenchDb, cfg: BenchConfig) {
    apply_pragmas(db, cfg);
    db.execute(
        "CREATE TABLE categories (id INTEGER PRIMARY KEY, code TEXT, weight INTEGER);
         CREATE TABLE items (id INTEGER PRIMARY KEY, cat_id INTEGER, k INTEGER, val REAL, label TEXT);
         CREATE INDEX idx_cat_code ON categories(code);
         CREATE INDEX idx_items_k ON items(k);
         CREATE INDEX idx_items_cat ON items(cat_id);",
    )
    .expect("schema b");

    let mut cat_stmt = db
        .prepare("INSERT INTO categories VALUES (?1, ?2, ?3);")
        .expect("prepare cat");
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
    .expect("seed categories");

    let mut item_stmt = db
        .prepare("INSERT INTO items VALUES (?1, ?2, ?3, ?4, ?5);")
        .expect("prepare item b");
    db.with_transaction(|tx| {
        let mut label_buf = String::with_capacity(16);
        for i in 1..=ROW_COUNT {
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
    .expect("seed items b");
    db.execute("ANALYZE;").expect("analyze schema b");
}

fn build_adhoc_batch_sql() -> String {
    let mut sql = String::with_capacity(200_000);
    sql.push_str("BEGIN;\n");
    for i in 1..=ROW_COUNT {
        let cat = (i % 20) + 1;
        let score = (i * 37) % 1000;
        let _ = writeln!(
            sql,
            "INSERT INTO items (id, category_id, score, name) VALUES ({i}, {cat}, {score}, 'item_{i:04}');"
        );
    }
    sql.push_str("COMMIT;\n");
    sql
}

fn verify_insert_2000_state(db: &mut BenchDb, cfg: BenchConfig, ctx: &str) {
    let qr = db
        .query("SELECT COUNT(*), SUM(id), SUM(category_id), SUM(score) FROM items;")
        .expect("verify insert");
    let row = &qr.rows[0];
    assert_eq!(val_i64(&row[0]), 2000, "{ctx}: row count");
    assert_eq!(val_i64(&row[1]), 2_001_000, "{ctx}: sum(id)");
    assert_eq!(val_i64(&row[2]), 21_000, "{ctx}: sum(cat)");
    assert_eq!(val_i64(&row[3]), 999_000, "{ctx}: sum(score)");
    verify_integrity_ok(db, cfg, ctx);
}

fn verify_update_500_state(db: &mut BenchDb, cfg: BenchConfig, ctx: &str) {
    let qr500 = db
        .query("SELECT COUNT(*), SUM(score) FROM items WHERE id <= 500;")
        .expect("verify update 500");
    assert_eq!(val_i64(&qr500.rows[0][0]), 500, "{ctx}: updated count");
    assert_eq!(val_i64(&qr500.rows[0][1]), 751_250, "{ctx}: updated sum");
    let qr_all = db
        .query("SELECT COUNT(*), SUM(score) FROM items;")
        .expect("verify update all");
    assert_eq!(val_i64(&qr_all.rows[0][0]), 2000, "{ctx}: total rows");
    assert_eq!(val_i64(&qr_all.rows[0][1]), 1_499_000, "{ctx}: total score");
    verify_integrity_ok(db, cfg, ctx);
}

fn verify_delete_500_state(db: &mut BenchDb, cfg: BenchConfig, ctx: &str) {
    let qr = db
        .query("SELECT COUNT(*), MIN(id), MAX(id), SUM(score) FROM items;")
        .expect("verify delete");
    let row = &qr.rows[0];
    assert_eq!(val_i64(&row[0]), 1500, "{ctx}: remaining rows");
    assert_eq!(val_i64(&row[1]), 501, "{ctx}: min id");
    assert_eq!(val_i64(&row[2]), 2000, "{ctx}: max id");
    assert_eq!(val_i64(&row[3]), 747_750, "{ctx}: sum score");
    verify_integrity_ok(db, cfg, ctx);
}

fn verify_create_index_state(db: &mut BenchDb, cfg: BenchConfig, ctx: &str) {
    let schema_qr = db
        .query(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'index' AND name = 'idx_items_cat_score';",
        )
        .expect("sqlite_schema index check");
    assert_eq!(val_i64(&schema_qr.rows[0][0]), 1, "{ctx}: sqlite_schema");

    let list_qr = db.query("PRAGMA index_list(items);").expect("index_list");
    let found = list_qr
        .rows
        .iter()
        .any(|r| matches!(r.get(1), Some(Value::Text(s)) if s == "idx_items_cat_score"));
    assert!(
        found,
        "{ctx}: missing idx_items_cat_score in PRAGMA index_list"
    );

    let lookup_qr = db
        .query("SELECT COUNT(*), SUM(id), SUM(score) FROM items WHERE category_id = 5 AND score >= 500;")
        .expect("indexed lookup verify");
    let row = &lookup_qr.rows[0];
    assert_eq!(val_i64(&row[0]), 50, "{ctx}: lookup count");
    assert_eq!(val_i64(&row[1]), 49_200, "{ctx}: lookup sum(id)");
    assert_eq!(val_i64(&row[2]), 37_400, "{ctx}: lookup sum(score)");
    verify_integrity_ok(db, cfg, ctx);
}

#[allow(clippy::too_many_lines)]
fn run_fresh_db_sample(
    kind: WorkloadKind,
    cfg: BenchConfig,
    iter: usize,
    adhoc_sql: &str,
) -> RunSample {
    let tmp = TempDbDir::new(kind.name(), iter);
    let page_size = PageSize::new(4096).expect("4096 page");
    let mut db = Database::create(&tmp.db_path, page_size).expect("create temp db");
    setup_schema_a(&mut db, cfg, kind.index_count());

    let mut pre_vacuum_bytes = 0_u64;
    let mut pre_vacuum_pages = 0_i64;
    let mut pre_vacuum_freelist = 0_i64;

    if matches!(
        kind,
        WorkloadKind::PreparedUpdate500Indexed | WorkloadKind::PreparedDelete500Indexed
    ) {
        seed_schema_a(&mut db, true);
    } else if matches!(
        kind,
        WorkloadKind::CreateIndex2000 | WorkloadKind::WalCheckpointTruncate
    ) {
        seed_schema_a(&mut db, false);
    } else if matches!(kind, WorkloadKind::VacuumAfter50PctDelete) {
        seed_schema_a(&mut db, true);
        let mut del = db
            .prepare("DELETE FROM items WHERE id <= ?1;")
            .expect("prepare 50pct delete");
        del.bind(1, VACUUM_DELETE_CUTOFF).expect("bind 1000");
        db.with_transaction(|tx| {
            let res = tx.execute_prepared(&mut del)?;
            assert!(matches!(res, ExecutionResult::RowsAffected(1000)));
            Ok(())
        })
        .expect("commit 50pct delete");
        pre_vacuum_bytes = fs::metadata(&tmp.db_path)
            .expect("pre vacuum metadata")
            .len();
        pre_vacuum_pages =
            val_i64(&db.query("PRAGMA page_count;").expect("pre page_count").rows[0][0]);
        pre_vacuum_freelist = val_i64(
            &db.query("PRAGMA freelist_count;")
                .expect("pre freelist")
                .rows[0][0],
        );
        assert!(
            pre_vacuum_freelist > 0,
            "expected freelist_count > 0 pre-VACUUM"
        );
    }

    let io_before = db.io_stats();
    #[cfg(feature = "write-profile")]
    sqlite_core::__internal::write_profile::reset_write_profile();

    let mut ckpt_row = (0_i64, 0_i64, 0_i64);
    let started = Instant::now();
    match kind {
        WorkloadKind::BatchInsert2000 => {
            let out = db.execute(adhoc_sql).expect("adhoc batch");
            assert_eq!(out.len(), usize::try_from(ROW_COUNT).unwrap_or(0) + 2);
        }
        WorkloadKind::PreparedBatchInsert2000
        | WorkloadKind::PreparedInsert2000_0Idx
        | WorkloadKind::PreparedInsert2000_1Idx
        | WorkloadKind::PreparedInsert2000_2Idx => run_prepared_inserts_a(&mut db),
        WorkloadKind::PreparedUpdate500Indexed => {
            let mut stmt = db
                .prepare("UPDATE items SET score = score + ?1 WHERE id <= ?2;")
                .expect("prepare update");
            stmt.bind(1, 1_000_i64).expect("bind delta");
            stmt.bind(2, MUTATE_CUTOFF).expect("bind cutoff");
            db.with_transaction(|tx| {
                let res = tx.execute_prepared(&mut stmt)?;
                assert!(matches!(res, ExecutionResult::RowsAffected(500)));
                Ok(())
            })
            .expect("commit update");
        }
        WorkloadKind::PreparedDelete500Indexed => {
            let mut stmt = db
                .prepare("DELETE FROM items WHERE id <= ?1;")
                .expect("prepare delete");
            stmt.bind(1, MUTATE_CUTOFF).expect("bind cutoff");
            db.with_transaction(|tx| {
                let res = tx.execute_prepared(&mut stmt)?;
                assert!(matches!(res, ExecutionResult::RowsAffected(500)));
                Ok(())
            })
            .expect("commit delete");
        }
        WorkloadKind::CreateIndex2000 => {
            db.execute("CREATE INDEX idx_items_cat_score ON items (category_id, score);")
                .expect("create index 2000");
        }
        WorkloadKind::VacuumAfter50PctDelete => {
            db.execute("VACUUM;").expect("vacuum");
        }
        WorkloadKind::WalCheckpointTruncate => {
            let qr = db
                .query("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("wal_checkpoint(TRUNCATE)");
            let row = &qr.rows[0];
            ckpt_row = (val_i64(&row[0]), val_i64(&row[1]), val_i64(&row[2]));
        }
        _ => unreachable!(),
    }
    let wall_ns = started.elapsed().as_nanos();
    let io_after = db.io_stats();
    #[cfg(feature = "write-profile")]
    let profile = sqlite_core::__internal::write_profile::snapshot_write_profile();

    let verify_note = match kind {
        WorkloadKind::BatchInsert2000
        | WorkloadKind::PreparedBatchInsert2000
        | WorkloadKind::PreparedInsert2000_0Idx
        | WorkloadKind::PreparedInsert2000_1Idx
        | WorkloadKind::PreparedInsert2000_2Idx => {
            verify_insert_2000_state(&mut db, cfg, kind.name());
            "rows=2000 integrity=ok".to_owned()
        }
        WorkloadKind::PreparedUpdate500Indexed => {
            verify_update_500_state(&mut db, cfg, kind.name());
            "rows=2000 sum_score=1499000 integrity=ok".to_owned()
        }
        WorkloadKind::PreparedDelete500Indexed => {
            verify_delete_500_state(&mut db, cfg, kind.name());
            "rows=1500 sum_score=747750 integrity=ok".to_owned()
        }
        WorkloadKind::CreateIndex2000 => {
            verify_create_index_state(&mut db, cfg, kind.name());
            "idx=ok lookup=(50,49200,37400) integrity=ok".to_owned()
        }
        WorkloadKind::VacuumAfter50PctDelete => {
            let post_freelist = val_i64(
                &db.query("PRAGMA freelist_count;")
                    .expect("post freelist")
                    .rows[0][0],
            );
            assert_eq!(post_freelist, 0, "PRAGMA freelist_count != 0 post-VACUUM");
            let post_pages = val_i64(
                &db.query("PRAGMA page_count;")
                    .expect("post page_count")
                    .rows[0][0],
            );
            assert!(
                post_pages > 0 && post_pages < pre_vacuum_pages,
                "page_count did not shrink: pre={pre_vacuum_pages}, post={post_pages}"
            );
            if !cfg.is_wal {
                let post_bytes = fs::metadata(&tmp.db_path)
                    .expect("post vacuum metadata")
                    .len();
                assert!(
                    post_bytes > 0 && post_bytes < pre_vacuum_bytes,
                    "DB did not shrink: pre={pre_vacuum_bytes}, post={post_bytes}"
                );
            }
            let qr = db
                .query("SELECT COUNT(*), MIN(id), MAX(id), SUM(id), SUM(score) FROM items;")
                .expect("post vacuum rows");
            let r = &qr.rows[0];
            assert_eq!(val_i64(&r[0]), 1000, "vacuum rows");
            assert_eq!(val_i64(&r[1]), 1001, "vacuum min id");
            assert_eq!(val_i64(&r[2]), 2000, "vacuum max id");
            assert_eq!(val_i64(&r[3]), 1_500_500, "vacuum sum id");
            assert_eq!(val_i64(&r[4]), 499_500, "vacuum sum score");
            verify_integrity_ok(&mut db, cfg, kind.name());
            format!(
                "freelist={pre_vacuum_freelist}->0 pages={pre_vacuum_pages}->{post_pages} rows=1000 integrity=ok"
            )
        }
        WorkloadKind::WalCheckpointTruncate => {
            assert_eq!(
                ckpt_row,
                (0, 0, 0),
                "expected ckpt=(0,0,0), got {ckpt_row:?}"
            );
            let wal_path = PathBuf::from(format!("{}-wal", tmp.db_path.display()));
            let wal_len = fs::metadata(&wal_path).map_or(0, |m| m.len());
            assert_eq!(wal_len, 0, "expected wal_len == 0 after TRUNCATE");
            verify_insert_2000_state(&mut db, cfg, kind.name());
            "ckpt=(0,0,0) wal_len=0 rows=2000 integrity=ok".to_owned()
        }
        _ => unreachable!(),
    };

    let io = TransactionIoStats {
        commits: io_after.commits - io_before.commits,
        journal_writes: io_after.journal_writes - io_before.journal_writes,
        journal_bytes: io_after.journal_bytes - io_before.journal_bytes,
        journal_syncs: io_after.journal_syncs - io_before.journal_syncs,
        db_pages_written: io_after.db_pages_written - io_before.db_pages_written,
        db_syncs: io_after.db_syncs - io_before.db_syncs,
        dir_syncs: io_after.dir_syncs - io_before.dir_syncs,
    };

    RunSample {
        wall_ns,
        io,
        #[cfg(feature = "write-profile")]
        profile,
        verify_note,
    }
}

#[allow(clippy::too_many_lines)]
fn run_read_workload(db: &mut BenchDb, kind: WorkloadKind) -> Vec<RunSample> {
    let mut stmt = match kind {
        WorkloadKind::PreparedIndexedPointX200 | WorkloadKind::PreparedPointX1000InTx => db
            .prepare("SELECT id, k FROM items WHERE k = ?1;")
            .expect("prepare point"),
        WorkloadKind::TableScanCount => db
            .prepare("SELECT COUNT(*), SUM(val) FROM items WHERE val >= 250.0;")
            .expect("prepare scan"),
        WorkloadKind::IndexedRangeBetween => db
            .prepare("SELECT id, k FROM items WHERE k BETWEEN 400 AND 700;")
            .expect("prepare range"),
        WorkloadKind::InnerJoinIndexed => db
            .prepare(
                "SELECT COUNT(*) FROM items i INNER JOIN categories c ON c.id = i.cat_id WHERE c.code = 'C05';",
            )
            .expect("prepare join"),
        WorkloadKind::AggregateGroupBy => db
            .prepare(
                "SELECT cat_id, COUNT(*), SUM(val), AVG(val) FROM items GROUP BY cat_id ORDER BY cat_id;",
            )
            .expect("prepare agg"),
        _ => unreachable!(),
    };

    let mut measured = Vec::with_capacity(MEASURED_RUNS);
    for iter in 0..(WARMUP_RUNS + MEASURED_RUNS) {
        let mut row_cnt = 0_i64;
        let mut chk_a = 0_i64;
        let mut chk_b = 0_i64;
        let mut dbl_a = 0.0_f64;
        let mut dbl_b = 0.0_f64;

        #[cfg(feature = "write-profile")]
        let cache_before = db.cache_stats();
        let io_before = db.io_stats();
        #[cfg(feature = "write-profile")]
        sqlite_core::__internal::write_profile::reset_write_profile();

        let started = Instant::now();
        match kind {
            WorkloadKind::PreparedIndexedPointX200 => {
                for i in 0..200_i64 {
                    let k = (i * 17) % 1000;
                    stmt.bind(1, k).expect("bind");
                    let qr = db.query_prepared(&mut stmt).expect("point x200");
                    for row in &qr.rows {
                        row_cnt += 1;
                        chk_a += val_i64(&row[0]);
                        chk_b += val_i64(&row[1]);
                    }
                }
            }
            WorkloadKind::PreparedPointX1000InTx => {
                let lending = std::env::var_os("SQLITE_RS_BENCH_LENDING").is_some();
                db.with_transaction(|tx| {
                    for i in 0..1000_i64 {
                        let k = (i * 17) % 1000;
                        stmt.bind(1, k)?;
                        if lending {
                            stmt.query_each_ref(tx, |row| {
                                let (
                                    sqlite_core::ValueRef::Integer(id),
                                    sqlite_core::ValueRef::Integer(key),
                                ) = (row.get(0)?, row.get(1)?)
                                else {
                                    panic!("expected integer pair")
                                };
                                row_cnt += 1;
                                chk_a += id;
                                chk_b += key;
                                Ok(std::ops::ControlFlow::Continue(()))
                            })?;
                            continue;
                        }
                        let qr = tx.query_prepared(&mut stmt)?;
                        #[cfg(feature = "write-profile")]
                        let mark = std::time::Instant::now();

                        for row in &qr.rows {
                            row_cnt += 1;
                            chk_a += val_i64(&row[0]);
                            chk_b += val_i64(&row[1]);
                        }
                        #[cfg(feature = "write-profile")]
                        sqlite_types::write_profile::with_write_profile_mut(|p| {
                            p.iterate_ns += mark.elapsed().as_nanos();
                        });
                    }
                    Ok(())
                })
                .expect("point x1000 tx");
            }
            WorkloadKind::TableScanCount => {
                let qr = db.query_prepared(&mut stmt).expect("scan");
                for row in &qr.rows {
                    row_cnt += 1;
                    chk_a = val_i64(&row[0]);
                    dbl_a = val_f64(&row[1]);
                }
            }
            WorkloadKind::IndexedRangeBetween => {
                let qr = db.query_prepared(&mut stmt).expect("range");
                for row in &qr.rows {
                    row_cnt += 1;
                    chk_a += val_i64(&row[0]);
                    chk_b += val_i64(&row[1]);
                }
            }
            WorkloadKind::InnerJoinIndexed => {
                let qr = db.query_prepared(&mut stmt).expect("join");
                for row in &qr.rows {
                    row_cnt += 1;
                    chk_a = val_i64(&row[0]);
                }
            }
            WorkloadKind::AggregateGroupBy => {
                let qr = db.query_prepared(&mut stmt).expect("agg");
                for row in &qr.rows {
                    row_cnt += 1;
                    chk_a += val_i64(&row[0]);
                    chk_b += val_i64(&row[1]);
                    dbl_a += val_f64(&row[2]);
                    dbl_b += val_f64(&row[3]);
                }
            }
            _ => unreachable!(),
        }
        let wall_ns = started.elapsed().as_nanos();
        let io_after = db.io_stats();
        #[cfg(feature = "write-profile")]
        let profile = {
            let mut p = sqlite_core::__internal::write_profile::snapshot_write_profile();
            let cache = db.cache_stats();
            p.read_path.hits = cache.hits - cache_before.hits;
            p.read_path.misses = cache.misses - cache_before.misses;
            p
        };

        let verify_note = match kind {
            WorkloadKind::PreparedIndexedPointX200 => {
                assert_eq!((row_cnt, chk_a, chk_b), (400, 397_800, 184_600));
                format!("rows={row_cnt} sum_id={chk_a} sum_k={chk_b}")
            }
            WorkloadKind::PreparedPointX1000InTx => {
                assert_eq!((row_cnt, chk_a, chk_b), (2000, 2_001_000, 999_000));
                format!("rows={row_cnt} sum_id={chk_a} sum_k={chk_b}")
            }
            WorkloadKind::TableScanCount => {
                assert_eq!(row_cnt, 1);
                assert_eq!(chk_a, 1332);
                assert!((dbl_a - 665_334.0).abs() < 1e-6);
                format!("cnt={chk_a} sum_val={dbl_a:.1}")
            }
            WorkloadKind::IndexedRangeBetween => {
                assert_eq!((row_cnt, chk_a, chk_b), (602, 599_300, 331_100));
                format!("rows={row_cnt} sum_id={chk_a} sum_k={chk_b}")
            }
            WorkloadKind::InnerJoinIndexed => {
                assert_eq!((row_cnt, chk_a), (1, 80));
                format!("cnt={chk_a}")
            }
            WorkloadKind::AggregateGroupBy => {
                assert_eq!((row_cnt, chk_a, chk_b), (25, 325, 2000));
                assert!((dbl_a - 748_500.0).abs() < 1e-6);
                assert!((dbl_b - 9_356.25).abs() < 1e-6);
                format!("groups={row_cnt} sum_cnt={chk_b} sum_val={dbl_a:.1} sum_avg={dbl_b:.3}")
            }
            _ => unreachable!(),
        };

        if iter >= WARMUP_RUNS {
            measured.push(RunSample {
                wall_ns,
                io: TransactionIoStats {
                    commits: io_after.commits - io_before.commits,
                    journal_writes: io_after.journal_writes - io_before.journal_writes,
                    journal_bytes: io_after.journal_bytes - io_before.journal_bytes,
                    journal_syncs: io_after.journal_syncs - io_before.journal_syncs,
                    db_pages_written: io_after.db_pages_written - io_before.db_pages_written,
                    db_syncs: io_after.db_syncs - io_before.db_syncs,
                    dir_syncs: io_after.dir_syncs - io_before.dir_syncs,
                },
                #[cfg(feature = "write-profile")]
                profile,
                verify_note,
            });
        }
    }
    measured
}

fn ns_to_ms(ns: u128) -> f64 {
    (ns as f64) / 1_000_000.0
}

struct StatResult {
    min_ns: u128,
    q1_ns: u128,
    median: RunSample,
    q3_ns: u128,
    max_ns: u128,
    iqr_ns: u128,
}

fn summarize_11(mut samples: Vec<RunSample>) -> StatResult {
    assert_eq!(samples.len(), MEASURED_RUNS);
    samples.sort_by_key(|s| s.wall_ns);
    let min_ns = samples[0].wall_ns;
    let q1_ns = samples[2].wall_ns;
    let q3_ns = samples[8].wall_ns;
    let max_ns = samples[10].wall_ns;
    let iqr_ns = q3_ns - q1_ns;
    let median = samples.swap_remove(5);
    StatResult {
        min_ns,
        q1_ns,
        median,
        q3_ns,
        max_ns,
        iqr_ns,
    }
}

fn parse_args() -> BenchConfig {
    let mut cfg = BenchConfig {
        is_wal: false,
        sync_normal: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--journal-mode" => {
                let v = args.next().expect("missing value for --journal-mode");
                if v.eq_ignore_ascii_case("wal") {
                    cfg.is_wal = true;
                } else if v.eq_ignore_ascii_case("delete") {
                    cfg.is_wal = false;
                } else {
                    panic!("unknown --journal-mode: {v}");
                }
            }
            "--synchronous" => {
                let v = args.next().expect("missing value for --synchronous");
                if v.eq_ignore_ascii_case("normal") {
                    cfg.sync_normal = true;
                } else if v.eq_ignore_ascii_case("full") {
                    cfg.sync_normal = false;
                } else {
                    panic!("unknown --synchronous: {v}");
                }
            }
            other => panic!("unknown argument: {other}"),
        }
    }
    cfg
}

#[allow(clippy::too_many_lines)]
fn main() {
    if std::env::var_os("SQLITE_RS_BENCH_LENDING").is_some() {
        println!("prepared_point_x1000_in_tx uses query_each_ref");
    }
    let cfg = parse_args();
    let mode = if cfg!(feature = "write-profile") {
        "instrumented (write-profile)"
    } else {
        "uninstrumented (default features)"
    };
    println!(
        "sqlite-rs v0.4.0 Release Scorecard (page_size=4096, journal_mode={}, synchronous={}{})",
        if cfg.is_wal { "WAL" } else { "DELETE" },
        if cfg.sync_normal { "NORMAL" } else { "FULL" },
        if cfg.is_wal {
            ", wal_autocheckpoint=1000"
        } else {
            ""
        }
    );
    println!("mode={mode}, warmup={WARMUP_RUNS}, measured={MEASURED_RUNS}");
    println!(
        "quartiles: sorted[0]=min, sorted[2]=Q1, sorted[5]=median, sorted[8]=Q3, sorted[10]=max, IQR=Q3-Q1\n"
    );

    let adhoc_sql = build_adhoc_batch_sql();

    let read_tmp = TempDbDir::new("schema_b_reads", 0);
    let mut read_db = Database::create(&read_tmp.db_path, PageSize::new(4096).expect("4096 page"))
        .expect("create read db");
    setup_and_seed_schema_b(&mut read_db, cfg);
    verify_integrity_ok(&mut read_db, cfg, "schema_b_seed");

    println!(
        "{:<28} {:>9} {:>9} {:>9} {:>9} {:>9} {:>9} {:>7} {:>8}  Verification",
        "Workload",
        "Median ms",
        "Min ms",
        "Max ms",
        "IQR ms",
        "Q1 ms",
        "Q3 ms",
        "DBPages",
        "JBytes"
    );
    println!("{}", "-".repeat(128));

    #[allow(unused_mut)]
    let mut telemetry_rows: Vec<(WorkloadKind, StatResult)> = Vec::new();

    let workloads: &[WorkloadKind] = if cfg.is_wal {
        &WorkloadKind::WAL_ALL
    } else {
        &WorkloadKind::DELETE_ALL
    };

    #[cfg(feature = "write-profile")]
    if std::env::var_os("SQLITE_RS_MICRO").is_some() {
        for sql in [
            "SELECT COUNT(*) FROM items i JOIN categories c ON c.id=i.cat_id",
            "SELECT SUM(i.val) FROM categories c JOIN items i ON i.cat_id=c.id WHERE c.code >= 'C00'",
            "SELECT COUNT(*) FROM items i JOIN items j ON i.val=j.val WHERE i.label<>j.label",
            "SELECT COUNT(*) FROM items i JOIN items j ON i.val=j.val AND i.label<>j.label",
        ] {
            let mut stmt = read_db.prepare(sql).expect("prepare join probe");
            for _ in 0..3 {
                sqlite_core::__internal::write_profile::reset_write_profile();
                let t = Instant::now();
                let q = read_db.query_prepared(&mut stmt).expect("run join probe");
                println!(
                    "MICRO {sql} {} {:?} {:?}",
                    t.elapsed().as_nanos(),
                    q.rows,
                    sqlite_core::__internal::write_profile::snapshot_write_profile()
                );
            }
        }
    }
    for &kind in workloads {
        #[cfg(feature = "write-profile")]
        if std::env::var_os("SQLITE_RS_MICRO").is_some()
            && !matches!(
                kind,
                WorkloadKind::PreparedPointX1000InTx
                    | WorkloadKind::InnerJoinIndexed
                    | WorkloadKind::PreparedUpdate500Indexed
                    | WorkloadKind::PreparedDelete500Indexed
                    | WorkloadKind::PreparedInsert2000_0Idx
                    | WorkloadKind::IndexedRangeBetween
                    | WorkloadKind::TableScanCount
            )
        {
            continue;
        }

        let samples = if kind.is_read_workload() {
            run_read_workload(&mut read_db, kind)
        } else {
            for w in 0..WARMUP_RUNS {
                let _ = run_fresh_db_sample(kind, cfg, w, &adhoc_sql);
            }
            let mut v = Vec::with_capacity(MEASURED_RUNS);
            for r in 0..MEASURED_RUNS {
                v.push(run_fresh_db_sample(kind, cfg, WARMUP_RUNS + r, &adhoc_sql));
            }
            v
        };
        let s = summarize_11(samples);
        #[cfg(feature = "write-profile")]
        if std::env::var_os("SQLITE_RS_MICRO").is_some() {
            println!(
                "MICRO {} {} {:?}",
                kind.name(),
                s.median.wall_ns,
                s.median.profile
            );
        }
        println!(
            "{:<28} {:>9.3} {:>9.3} {:>9.3} {:>9.3} {:>9.3} {:>9.3} {:>7} {:>8}  {}",
            kind.name(),
            ns_to_ms(s.median.wall_ns),
            ns_to_ms(s.min_ns),
            ns_to_ms(s.max_ns),
            ns_to_ms(s.iqr_ns),
            ns_to_ms(s.q1_ns),
            ns_to_ms(s.q3_ns),
            s.median.io.db_pages_written,
            s.median.io.journal_bytes,
            s.median.verify_note
        );
        #[cfg(feature = "write-profile")]
        if matches!(
            kind,
            WorkloadKind::PreparedIndexedPointX200 | WorkloadKind::InnerJoinIndexed
        ) {
            let p = &s.median.profile;
            println!(
                "READ {} ns={} bind={} replan={} wal_open={} wal_stat={} wal_read={} base_headers={} {:?}",
                kind.name(),
                s.median.wall_ns,
                p.bind_ns,
                p.plan_calls,
                p.wal_open_calls,
                p.wal_stat_calls,
                p.wal_read_calls,
                p.base_header_validations,
                p.read_path
            );
        }
        telemetry_rows.push((kind, s));
    }

    #[cfg(feature = "write-profile")]
    {
        println!("\n=== [--features write-profile API Call Telemetry (Median Runs)] ===");
        println!(
            "{:<28} {:>6} {:>7} {:>7} {:>7} {:>6} {:>6} {:>8} {:>8} {:>8}",
            "Workload",
            "DirtyP",
            "WrCalls",
            "ContigR",
            "JAppndC",
            "JSync",
            "DBSync",
            "UndoCopy",
            "PatchOp",
            "IdxCmp"
        );
        for (kind, s) in &telemetry_rows {
            if kind.is_read_workload() {
                continue;
            }
            let p = &s.median.profile;
            println!(
                "{:<28} {:>6} {:>7} {:>7} {:>7} {:>6} {:>6} {:>8} {:>8} {:>8}",
                kind.name(),
                p.dirty_pages_total,
                p.commit_write_calls,
                p.commit_contiguous_runs,
                p.journal_append_calls,
                s.median.io.journal_syncs,
                p.db_sync_calls,
                p.undo_copy_count,
                p.undo_patch_ops,
                p.index_compare_calls
            );
        }
        if cfg.is_wal {
            println!("\n=== [--features write-profile WAL API Call Telemetry (Median Runs)] ===");
            println!(
                "{:<28} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>9} {:>6}",
                "Workload",
                "WOpen",
                "WStat",
                "WRead",
                "WWrite",
                "WSync",
                "WHdrV",
                "BHdrV",
                "WLock",
                "WBytes",
                "CkptW"
            );
            for (kind, s) in &telemetry_rows {
                let p = &s.median.profile;
                println!(
                    "{:<28} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>9} {:>6}",
                    kind.name(),
                    p.wal_open_calls,
                    p.wal_stat_calls,
                    p.wal_read_calls,
                    p.wal_write_calls,
                    p.wal_sync_calls,
                    p.wal_header_validations,
                    p.base_header_validations,
                    p.wal_lock_acquisitions,
                    p.wal_bytes_written,
                    p.wal_checkpoint_write_calls
                );
            }
            println!(
                "\n=== [--features write-profile WAL Write-Stage Breakdown (us, Median Runs)] ==="
            );
            println!(
                "{:<28} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10}",
                "Workload",
                "TotalUs",
                "BeginUs",
                "ReslvUs",
                "PackUs",
                "WriteUs",
                "SyncUs",
                "IdxUnlUs"
            );
            for (kind, s) in &telemetry_rows {
                if kind.is_read_workload() {
                    continue;
                }
                let p = &s.median.profile;
                println!(
                    "{:<28} {:>10.1} {:>10.1} {:>10.1} {:>10.1} {:>10.1} {:>10.1} {:>10.1}",
                    kind.name(),
                    s.median.wall_ns as f64 / 1000.0,
                    p.wal_begin_ns as f64 / 1000.0,
                    p.wal_resolve_stream_ns as f64 / 1000.0,
                    p.wal_pack_checksum_ns as f64 / 1000.0,
                    p.wal_write_frames_ns as f64 / 1000.0,
                    p.wal_sync_ns as f64 / 1000.0,
                    p.wal_index_cache_unlock_ns as f64 / 1000.0
                );
            }
        }
    }
}
