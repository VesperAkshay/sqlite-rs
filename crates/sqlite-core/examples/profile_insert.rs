//! Write-path profiler and baseline harness for `sqlite-rs` (Milestone N3.3).
//!
//! Append -- --wal to select WAL/NORMAL instead of DELETE/FULL.
//!
//! Run uninstrumented for official release baseline timings:
//! ```sh
//! cargo run --locked --offline --release -p sqlite-rs-core --example profile_insert
//! ```
//!
//! Run with compile-time phase instrumentation:
//! ```sh
//! cargo run --locked --offline --release -p sqlite-rs-core --features write-profile --example profile_insert
//! ```

#![allow(clippy::cast_precision_loss)]

use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{Database, ExecutionResult, PageSize, TransactionIoStats};

type BenchDb = Database<DatabaseFile, FileJournalStore>;

const ROW_COUNT: i64 = 2_000;
const MUTATE_CUTOFF: i64 = 500;
const WARMUP_RUNS: usize = 2;
const MEASURED_RUNS: usize = 7;

#[derive(Clone)]
struct RunSample {
    wall_ns: u128,
    io: TransactionIoStats,
    #[cfg(feature = "write-profile")]
    profile: sqlite_core::__internal::write_profile::WriteProfileData,
}

#[derive(Clone, Copy)]
#[allow(clippy::enum_variant_names)]
enum WorkloadKind {
    AdhocBatch2000_2Idx,
    PreparedBatch2000_2Idx,
    PreparedInsert2000_0Idx,
    PreparedInsert2000_1Idx,
    PreparedInsert2000_2Idx,
    PreparedUpdate500_2Idx,
    PreparedDelete500_2Idx,
}

impl WorkloadKind {
    const ALL: [Self; 7] = [
        Self::AdhocBatch2000_2Idx,
        Self::PreparedBatch2000_2Idx,
        Self::PreparedInsert2000_0Idx,
        Self::PreparedInsert2000_1Idx,
        Self::PreparedInsert2000_2Idx,
        Self::PreparedUpdate500_2Idx,
        Self::PreparedDelete500_2Idx,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::AdhocBatch2000_2Idx => "batch_insert_2000",
            Self::PreparedBatch2000_2Idx => "prepared_batch_insert_2000",
            Self::PreparedInsert2000_0Idx => "prepared_insert_2000_0idx",
            Self::PreparedInsert2000_1Idx => "prepared_insert_2000_1idx",
            Self::PreparedInsert2000_2Idx => "prepared_insert_2000_2idx",
            Self::PreparedUpdate500_2Idx => "prepared_update_500_indexed",
            Self::PreparedDelete500_2Idx => "prepared_delete_500_indexed",
        }
    }

    const fn index_count(self) -> usize {
        match self {
            Self::PreparedInsert2000_0Idx => 0,
            Self::PreparedInsert2000_1Idx => 1,
            Self::AdhocBatch2000_2Idx
            | Self::PreparedBatch2000_2Idx
            | Self::PreparedInsert2000_2Idx
            | Self::PreparedUpdate500_2Idx
            | Self::PreparedDelete500_2Idx => 2,
        }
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
            "sqlite_rs_n33_{tag}_{}_{}_{}",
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

fn setup_items_schema(db: &mut BenchDb, index_count: usize) {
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

fn seed_2000_rows(db: &mut BenchDb) {
    let mut stmt = db
        .prepare("INSERT INTO items (id, category_id, score, name) VALUES (?1, ?2, ?3, ?4);")
        .expect("prepare seed insert");
    db.with_transaction(|tx| {
        for i in 1..=ROW_COUNT {
            let cat = (i % 20) + 1;
            let score = (i * 37) % 1000;
            let name = format!("item_{i:04}");
            stmt.bind(1, i)?;
            stmt.bind(2, cat)?;
            stmt.bind(3, score)?;
            stmt.bind(4, name.as_str())?;
            let res = tx.execute_prepared(&mut stmt)?;
            assert!(matches!(res, ExecutionResult::RowsAffected(1)));
        }
        Ok(())
    })
    .expect("commit seed");
    db.execute("ANALYZE;").expect("analyze seed");
}

fn build_adhoc_batch_sql() -> String {
    use std::fmt::Write;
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

fn run_adhoc_insert(db: &mut BenchDb, batch_sql: &str) {
    let out = db.execute(batch_sql).expect("adhoc batch insert");
    assert_eq!(out.len(), usize::try_from(ROW_COUNT).unwrap_or(0) + 2);
}

fn run_prepared_insert(db: &mut BenchDb) {
    let mut stmt = db
        .prepare("INSERT INTO items (id, category_id, score, name) VALUES (?1, ?2, ?3, ?4);")
        .expect("prepare insert");
    db.with_transaction(|tx| {
        let mut name_buf = String::with_capacity(16);
        for i in 1..=ROW_COUNT {
            use std::fmt::Write;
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

fn run_prepared_update(db: &mut BenchDb) {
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
    .expect("commit update tx");
}

fn run_prepared_delete(db: &mut BenchDb) {
    let mut stmt = db
        .prepare("DELETE FROM items WHERE id <= ?1;")
        .expect("prepare delete");
    stmt.bind(1, MUTATE_CUTOFF).expect("bind cutoff");
    db.with_transaction(|tx| {
        let res = tx.execute_prepared(&mut stmt)?;
        assert!(matches!(res, ExecutionResult::RowsAffected(500)));
        Ok(())
    })
    .expect("commit delete tx");
}

fn run_single_sample(kind: WorkloadKind, iter: usize, adhoc_sql: &str, wal: bool) -> RunSample {
    let tmp = TempDbDir::new(kind.name(), iter);
    let page_size = PageSize::new(4096).expect("valid page size");
    let mut db = Database::create(&tmp.db_path, page_size).expect("create temp db");
    if wal {
        db.query("PRAGMA journal_mode = WAL").expect("enable WAL");
        db.execute("PRAGMA synchronous = NORMAL")
            .expect("set synchronous");
    }
    setup_items_schema(&mut db, kind.index_count());
    if matches!(
        kind,
        WorkloadKind::PreparedUpdate500_2Idx | WorkloadKind::PreparedDelete500_2Idx
    ) {
        seed_2000_rows(&mut db);
    }

    let io_before = db.io_stats();
    #[cfg(feature = "write-profile")]
    sqlite_core::__internal::write_profile::reset_write_profile();

    let started = Instant::now();
    match kind {
        WorkloadKind::AdhocBatch2000_2Idx => run_adhoc_insert(&mut db, adhoc_sql),
        WorkloadKind::PreparedBatch2000_2Idx
        | WorkloadKind::PreparedInsert2000_0Idx
        | WorkloadKind::PreparedInsert2000_1Idx
        | WorkloadKind::PreparedInsert2000_2Idx => run_prepared_insert(&mut db),
        WorkloadKind::PreparedUpdate500_2Idx => run_prepared_update(&mut db),
        WorkloadKind::PreparedDelete500_2Idx => run_prepared_delete(&mut db),
    }
    let wall_ns = started.elapsed().as_nanos();
    let io_after = db.io_stats();
    #[cfg(feature = "write-profile")]
    let profile = sqlite_core::__internal::write_profile::snapshot_write_profile();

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
    }
}

fn ns_to_ms(ns: u128) -> f64 {
    (ns as f64) / 1_000_000.0
}

fn median_sample(mut samples: Vec<RunSample>) -> (RunSample, u128, u128) {
    samples.sort_by_key(|s| s.wall_ns);
    let len = samples.len();
    let mid = len / 2;
    let p95_idx = ((len * 95).div_ceil(100)).saturating_sub(1).min(len - 1);
    let p95_ns = samples[p95_idx].wall_ns;
    let min_ns = samples[0].wall_ns;
    let med = samples.swap_remove(mid);
    (med, min_ns, p95_ns)
}

#[cfg(feature = "write-profile")]
fn print_commit_breakdown(
    p: &sqlite_core::__internal::write_profile::WriteProfileData,
    io: &TransactionIoStats,
    total_ns: u128,
) {
    let pct = |v: u128| -> f64 {
        if total_ns == 0 {
            0.0
        } else {
            (v as f64) * 100.0 / (total_ns as f64)
        }
    };
    if p.wal_frames > 0 {
        println!(
            "  WAL commit (ms)            : total={:.3} pack={:.3} write={:.3} sync={:.3} frames={}",
            ns_to_ms(p.commit_total_ns),
            ns_to_ms(p.wal_pack_checksum_ns),
            ns_to_ms(p.wal_write_frames_ns),
            ns_to_ms(p.wal_sync_ns),
            p.wal_frames
        );
        return;
    }
    let db_flush_sum = p.db_alloc_ns + p.db_write_ns + p.db_sync_ns;
    let commit_known = p.commit_lock_ns
        + p.journal_write_ns
        + p.journal_sync1_ns
        + p.journal_sync2_ns
        + db_flush_sum
        + p.journal_remove_unlock_ns;
    let commit_other_ns = p.commit_total_ns.saturating_sub(commit_known);

    println!(
        "  Commit total               : {:7.3} ms ({:5.1}%) | lock={:.3} j_wr={:.3} j_sync1={:.3} j_sync2={:.3}",
        ns_to_ms(p.commit_total_ns),
        pct(p.commit_total_ns),
        ns_to_ms(p.commit_lock_ns),
        ns_to_ms(p.journal_write_ns),
        ns_to_ms(p.journal_sync1_ns),
        ns_to_ms(p.journal_sync2_ns)
    );
    println!(
        "    Commit Phase 3/4         : db_alloc={:.3} db_write={:.3} db_sync={:.3} j_rm_unlk={:.3} other={:.3}",
        ns_to_ms(p.db_alloc_ns),
        ns_to_ms(p.db_write_ns),
        ns_to_ms(p.db_sync_ns),
        ns_to_ms(p.journal_remove_unlock_ns),
        ns_to_ms(commit_other_ns)
    );
    println!(
        "    Page/I/O telemetry       : dirty_pages={} commit_write_calls={} commit_contiguous_runs={} journal_append_calls={} db_syncs={} j_bytes={} j_syncs={} (store/journal API calls)",
        p.dirty_pages_total,
        p.commit_write_calls,
        p.commit_contiguous_runs,
        p.journal_append_calls,
        p.db_sync_calls,
        io.journal_bytes,
        io.journal_syncs
    );
}

#[cfg(feature = "write-profile")]
fn print_mutation_breakdown(
    p: &sqlite_core::__internal::write_profile::WriteProfileData,
    total_ns: u128,
) {
    let pct = |v: u128| -> f64 {
        if total_ns == 0 {
            0.0
        } else {
            (v as f64) * 100.0 / (total_ns as f64)
        }
    };
    let table_excl_ns = p
        .table_btree_total_ns
        .saturating_sub(p.record_encode_table_ns)
        .saturating_sub(p.undo_in_table_ns);
    let index_excl_ns = p
        .index_btree_total_ns
        .saturating_sub(p.record_encode_index_ns)
        .saturating_sub(p.undo_in_index_ns);
    let residual_record_ns = p
        .record_encode_ns
        .saturating_sub(p.record_encode_table_ns)
        .saturating_sub(p.record_encode_index_ns);

    println!(
        "  Row prep / pre-mut scan    : {:7.3} ms ({:5.1}%) | exec_stmt_total={:.3} (calls={})",
        ns_to_ms(p.row_prep_ns),
        pct(p.row_prep_ns),
        ns_to_ms(p.exec_stmt_ns),
        p.exec_stmt_calls
    );
    println!(
        "  Record encode (all)        : {:7.3} ms ({:5.1}%) | tbl={:.3} idx={:.3} other={:.3} calls={} bytes={}",
        ns_to_ms(p.record_encode_ns),
        pct(p.record_encode_ns),
        ns_to_ms(p.record_encode_table_ns),
        ns_to_ms(p.record_encode_index_ns),
        ns_to_ms(residual_record_ns),
        p.record_encode_calls,
        p.record_encode_bytes
    );
    println!(
        "  Table B-tree (excl)        : {:7.3} ms ({:5.1}%) | total={:.3} calls={} splits={} quick={} append_hit={} append_miss={} inpl_upd={} inpl_del={} skip_idx={}",
        ns_to_ms(table_excl_ns),
        pct(table_excl_ns),
        ns_to_ms(p.table_btree_total_ns),
        p.table_btree_calls,
        p.table_splits,
        p.table_quick_splits,
        p.table_append_fast_hits,
        p.table_append_fast_misses,
        p.table_inplace_updates,
        p.table_inplace_deletes,
        p.update_skipped_indexes
    );
    println!(
        "  Index B-tree (excl)        : {:7.3} ms ({:5.1}%) | total={:.3} calls={} cmps={} splits={} dec_allocs={} repack_allocs={} repack_bytes={}",
        ns_to_ms(index_excl_ns),
        pct(index_excl_ns),
        ns_to_ms(p.index_btree_total_ns),
        p.index_btree_calls,
        p.index_compare_calls,
        p.index_splits,
        p.index_decode_alloc_calls,
        p.index_repack_allocs,
        p.index_repack_bytes
    );
    println!(
        "  Pager undo copy            : {:7.3} ms ({:5.1}%) | tbl={:.3} idx={:.3} copies={} bytes={} patch_ops={} patch_bytes={} recycle={:.3}",
        ns_to_ms(p.undo_copy_ns),
        pct(p.undo_copy_ns),
        ns_to_ms(p.undo_in_table_ns),
        ns_to_ms(p.undo_in_index_ns),
        p.undo_copy_count,
        p.undo_bytes_copied,
        p.undo_patch_ops,
        p.undo_patch_bytes,
        ns_to_ms(p.undo_recycle_ns)
    );
}

#[cfg(feature = "write-profile")]
fn print_profile_breakdown(kind: WorkloadKind, sample: &RunSample, min_ns: u128, p95_ns: u128) {
    let p = &sample.profile;
    let total_ns = sample.wall_ns;
    let pct = |v: u128| -> f64 {
        if total_ns == 0 {
            0.0
        } else {
            (v as f64) * 100.0 / (total_ns as f64)
        }
    };

    // Note: in `prepare()`, `prepare_ns` includes `parse_ns` and `plan_ns`, whereas in ad-hoc
    // `execute()`, `parse_ns` + `plan_ns` are non-overlapping with `prepare_ns = 0`.
    let sql_fe_dedup_ns = if p.prepare_ns > 0 {
        p.prepare_ns + p.bind_ns + p.reset_ns
    } else {
        p.parse_ns + p.plan_ns + p.bind_ns + p.reset_ns
    };
    let residual_record_ns = p
        .record_encode_ns
        .saturating_sub(p.record_encode_table_ns)
        .saturating_sub(p.record_encode_index_ns);
    let residual_undo_ns = p
        .undo_copy_ns
        .saturating_sub(p.undo_in_table_ns)
        .saturating_sub(p.undo_in_index_ns);

    let accounted_mut_exec_ns = p.row_prep_ns
        + p.table_btree_total_ns
        + p.index_btree_total_ns
        + p.undo_recycle_ns
        + residual_record_ns
        + residual_undo_ns;
    let accounted_total_ns = sql_fe_dedup_ns + accounted_mut_exec_ns + p.commit_total_ns;
    let unattributed_ns = total_ns.saturating_sub(accounted_total_ns);

    println!("\n=== [write-profile] {} ===", kind.name());
    println!(
        "  wall: median={:.3} ms  min={:.3} ms  p95={:.3} ms",
        ns_to_ms(total_ns),
        ns_to_ms(min_ns),
        ns_to_ms(p95_ns)
    );
    println!(
        "  SQL front-end (dedup)      : {:7.3} ms ({:5.1}%) | prepare={:.3} parse={:.3} plan={:.3} bind={:.3} reset={:.3}",
        ns_to_ms(sql_fe_dedup_ns),
        pct(sql_fe_dedup_ns),
        ns_to_ms(p.prepare_ns),
        ns_to_ms(p.parse_ns),
        ns_to_ms(p.plan_ns),
        ns_to_ms(p.bind_ns),
        ns_to_ms(p.reset_ns)
    );
    if p.row_buffers != 0 {
        let us = |ns| ns_to_ms(ns) * 1000.0 / ROW_COUNT as f64;
        println!(
            "  Insert (us/row)            : dispatch={:.3} bind={:.3} autoinc={:.3} values={:.3} constraints={:.3} mutations={:.3}",
            us(p.dispatch_ns),
            us(p.bind_ns),
            us(p.autoinc_ns),
            us(p.values_ns),
            us(p.constraints_ns),
            us(p.mutations_ns)
        );
        println!(
            "  Batch counters             : row_buffers={} table_descents={} index_descents={} page_lookups={} page_clones={} dirty_copies={}",
            p.row_buffers,
            p.table_descents,
            p.index_descents,
            p.page_lookups,
            p.page_clones,
            p.dirty_copies
        );
    }
    if std::env::var_os("SQLITE_RS_PROFILE_RAW").is_some() {
        println!("PROFILE {} wall_ns={total_ns} {p:?}", kind.name());
    }
    print_mutation_breakdown(p, total_ns);
    print_commit_breakdown(p, &sample.io, total_ns);
    println!(
        "  Unattributed loop/API      : {:7.3} ms ({:5.1}%)",
        ns_to_ms(unattributed_ns),
        pct(unattributed_ns)
    );
}

fn main() {
    let wal = std::env::args().skip(1).any(|arg| arg == "--wal");
    println!(
        "journal/sync = {}",
        if wal { "WAL/NORMAL" } else { "DELETE/FULL" }
    );
    let mode = if cfg!(feature = "write-profile") {
        "instrumented (write-profile)"
    } else {
        "uninstrumented (default features)"
    };
    println!("sqlite-rs Write-Path Profiler — N3.3 Baseline");
    println!("mode={mode}, warmup={WARMUP_RUNS}, measured={MEASURED_RUNS}, fresh_db_per_run=true");
    println!("Note: release build required for baseline accuracy.\n");

    let adhoc_sql = build_adhoc_batch_sql();

    println!(
        "{:<28} {:>9} {:>9} {:>9} {:>8} {:>9} {:>9}",
        "Workload", "Median ms", "Min ms", "P95 ms", "DBPages", "JBytes", "JSyncs"
    );
    println!("{}", "-".repeat(88));

    let mut medians = Vec::new();
    for kind in WorkloadKind::ALL {
        for w in 0..WARMUP_RUNS {
            let _ = run_single_sample(kind, w, &adhoc_sql, wal);
        }
        let mut samples = Vec::with_capacity(MEASURED_RUNS);
        for r in 0..MEASURED_RUNS {
            samples.push(run_single_sample(kind, WARMUP_RUNS + r, &adhoc_sql, wal));
        }
        let (med, min_ns, p95_ns) = median_sample(samples);
        println!(
            "{:<28} {:>9.3} {:>9.3} {:>9.3} {:>8} {:>9} {:>9}",
            kind.name(),
            ns_to_ms(med.wall_ns),
            ns_to_ms(min_ns),
            ns_to_ms(p95_ns),
            med.io.db_pages_written,
            med.io.journal_bytes,
            med.io.journal_syncs
        );
        medians.push((kind, med, min_ns, p95_ns));
    }

    #[cfg(feature = "write-profile")]
    for (kind, med, min_ns, p95_ns) in &medians {
        print_profile_breakdown(*kind, med, *min_ns, *p95_ns);
    }

    let _ = Duration::ZERO;
}
