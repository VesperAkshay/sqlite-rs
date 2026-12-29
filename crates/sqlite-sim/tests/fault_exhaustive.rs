//! Tier 2: Exhaustive `1..=K` boundary fault sweeps, torn-prefix sweeps,
//! Mode C recovery-crash sweeps, and live-handle transient-error diagnostics (`#[ignore]`).
#![forbid(unsafe_code)]

use sqlite_sim::fault::{
    FaultMode, FaultOp, FaultPhase, FaultPosition, FaultSpec, TornWritePolicy,
};
use sqlite_sim::fault_runner::{run_fault_sweep, run_recovery_sweep};
use sqlite_sim::op::{ParityPolicy, SimOp};
use sqlite_sim::oracle::resolve_sqlite3_bin;
use sqlite_storage::PageSize;

fn default_ps() -> PageSize {
    PageSize::new(4096).expect("4096 valid")
}

fn sql_op(sql: &str) -> SimOp {
    SimOp::ExecSql {
        sql: sql.to_owned(),
        policy: ParityPolicy::Strict,
    }
}

#[test]
#[ignore = "Tier 2 exhaustive N3.2 sweep (run with --ignored)"]
fn exhaustive_multipage_indexed_commit_sweep() {
    let oracle = resolve_sqlite3_bin().is_file();
    let pad = "Z".repeat(900);
    let mut ops = vec![
        sql_op("CREATE TABLE e_items (id INTEGER PRIMARY KEY, code TEXT, body TEXT);"),
        sql_op("CREATE INDEX idx_e_items_code ON e_items(code);"),
        sql_op(&format!("INSERT INTO e_items VALUES (1, 'seed', '{pad}');")),
        SimOp::Begin,
    ];
    for id in 2..=15 {
        ops.push(sql_op(&format!(
            "INSERT INTO e_items VALUES ({id}, 'c_{id:02}', '{pad}');"
        )));
    }
    ops.push(SimOp::Commit);

    let report = run_fault_sweep(
        &ops,
        Some(ops.len() - 1),
        true,
        TornWritePolicy::DropUnsynced,
        default_ps(),
        oracle,
    );
    println!(
        "multipage_commit: cases={}, rolled_back={}, committed={}, live_unusable={}",
        report.cases_run,
        report.rolled_back_to_pre,
        report.committed_to_post,
        report.live_handle_findings.len()
    );
    assert!(
        report.failures.is_empty(),
        "failures: {:?}",
        report.failures
    );
}

#[test]
#[ignore = "Tier 2 exhaustive N3.2 sweep (run with --ignored)"]
fn exhaustive_ddl_alter_pragma_and_vacuum_sweeps() {
    let oracle = resolve_sqlite3_bin().is_file();
    let pad = "W".repeat(1200);
    let ops = vec![
        sql_op("CREATE TABLE ddl_a (id INTEGER PRIMARY KEY, name TEXT);"),
        sql_op("CREATE TABLE ddl_b (id INTEGER PRIMARY KEY, blob_col BLOB);"),
        sql_op(&format!(
            "INSERT INTO ddl_a VALUES (1, '{pad}'), (2, '{pad}');"
        )),
        sql_op("INSERT INTO ddl_b VALUES (1, X'CAFEBABE'), (2, X'DEADBEEF');"),
        sql_op("ALTER TABLE ddl_a ADD COLUMN rank INT NOT NULL DEFAULT 5;"),
        sql_op("ALTER TABLE ddl_a RENAME COLUMN name TO title;"),
        sql_op("DROP TABLE ddl_b;"),
        sql_op("PRAGMA user_version = 909;"),
        sql_op("VACUUM;"),
    ];

    for step in [4_usize, 5, 6, 7, 8] {
        let report = run_fault_sweep(
            &ops,
            Some(step),
            true,
            TornWritePolicy::DropUnsynced,
            default_ps(),
            oracle,
        );
        println!(
            "step={step}: cases={}, rolled_back={}, committed={}, live_unusable={}",
            report.cases_run,
            report.rolled_back_to_pre,
            report.committed_to_post,
            report.live_handle_findings.len()
        );
        for lf in &report.live_handle_findings {
            println!(
                "  live-handle finding step={step}: {} #{} ({}) -> {:?}",
                lf.op,
                lf.occurrence,
                lf.position.as_str(),
                lf.note
            );
        }
        assert!(
            report.failures.is_empty(),
            "step={step} failures: {:?}",
            report.failures
        );
    }
}

#[test]
#[ignore = "Tier 2 exhaustive N3.2 sweep (run with --ignored)"]
fn exhaustive_torn_prefix_subset_and_mode_c_recovery_sweep() {
    let oracle = resolve_sqlite3_bin().is_file();
    let pad = "K".repeat(1100);
    let ops = vec![
        sql_op("CREATE TABLE c_tbl (id INTEGER PRIMARY KEY, pad TEXT);"),
        sql_op("CREATE TABLE c_bloat (id INTEGER PRIMARY KEY, pad TEXT);"),
        sql_op("INSERT INTO c_tbl VALUES (1, 'anchor');"),
        sql_op(&format!(
            "INSERT INTO c_bloat VALUES (1, '{pad}'), (2, '{pad}'), (3, '{pad}'), (4, '{pad}');"
        )),
        sql_op("DROP TABLE c_bloat;"),
        sql_op("VACUUM;"),
    ];

    let vac_step = ops.len() - 1;
    for keep_bytes in [0_usize, 4, 16, 28, 64, 512, 1024] {
        let rep = run_fault_sweep(
            &ops,
            Some(vac_step),
            false,
            TornWritePolicy::DurablePlusTornPrefix { keep_bytes },
            default_ps(),
            oracle,
        );
        assert!(
            rep.failures.is_empty(),
            "torn keep_bytes={keep_bytes} failed: {:?}",
            rep.failures
        );
    }

    let subset_rep = run_fault_sweep(
        &ops,
        Some(vac_step),
        false,
        TornWritePolicy::DurablePlusSubset { mask: 0b10_1101 },
        default_ps(),
        oracle,
    );
    assert!(
        subset_rep.failures.is_empty(),
        "subset sweep failed: {:?}",
        subset_rep.failures
    );

    // Exhaustive Mode C sweep crashing inside `recover_hot_journal` after VACUUM mid-truncation crash.
    let primary_spec = FaultSpec {
        mode: FaultMode::PowerLossCrash,
        op: FaultOp::StoreTruncatePages,
        target_occurrence: 1,
        position: FaultPosition::After,
        phase: FaultPhase::Normal,
        torn_policy: TornWritePolicy::DropUnsynced,
        recovery_spec: None,
    };
    let rec_rep = run_recovery_sweep(&ops, &primary_spec, Some(vac_step), default_ps(), oracle);
    println!(
        "recovery_sweep (post-VACUUM truncation): cases={}, rolled_back={}, committed={}",
        rec_rep.cases_run, rec_rep.rolled_back_to_pre, rec_rep.committed_to_post
    );
    assert!(
        rec_rep.failures.is_empty(),
        "recovery sweep failed: {:?}",
        rec_rep.failures
    );
}

#[test]
#[ignore = "Tier 2 exhaustive N3.2 sweep (run with --ignored)"]
fn exhaustive_contiguous_write_torn_and_partial_io_sweep() {
    let oracle = resolve_sqlite3_bin().is_file();
    let ps = default_ps();
    let ps_usize = ps.as_usize();
    let pad = "Q".repeat(900);
    let ops = vec![
        sql_op("CREATE TABLE ec_t (id INTEGER PRIMARY KEY, code TEXT, body TEXT);"),
        sql_op("CREATE INDEX idx_ec_code ON ec_t(code);"),
        sql_op("INSERT INTO ec_t VALUES (1, 'seed', 'init');"),
        sql_op(&format!(
            "INSERT INTO ec_t VALUES (2,'b','{pad}'),(3,'c','{pad}'),(4,'d','{pad}'),(5,'e','{pad}'),(6,'f','{pad}'),(7,'g','{pad}');"
        )),
    ];

    let step = ops.len() - 1;
    let boundaries = sqlite_sim::fault_runner::discover_boundaries(&ops, Some(step), ps)
        .expect("discover contiguous boundaries");
    let contig_occ = boundaries
        .iter()
        .find(|b| b.op == FaultOp::StoreWriteContiguous)
        .expect("expected StoreWriteContiguous")
        .step_occurrence;

    // 1. Exhaustive torn-prefix sweeps (Before partial IO error & After torn crash) across Page 1, boundary, and Page 2+.
    for keep_bytes in [
        128_usize,
        512,
        ps_usize / 2,
        ps_usize,
        ps_usize + 512,
        2 * ps_usize - 17,
    ] {
        for (mode, pos) in [
            (FaultMode::TornCrash, FaultPosition::After),
            (FaultMode::TransientIo, FaultPosition::Before),
        ] {
            let cfg = sqlite_sim::fault_runner::FaultRunConfig {
                spec: FaultSpec {
                    mode,
                    op: FaultOp::StoreWriteContiguous,
                    target_occurrence: contig_occ,
                    position: pos,
                    phase: FaultPhase::Normal,
                    torn_policy: TornWritePolicy::DurablePlusTornPrefix { keep_bytes },
                    recovery_spec: None,
                },
                step_filter: Some(step),
                page_size: ps,
                external_sqlite_check: oracle,
            };
            let ok = sqlite_sim::fault_runner::run_fault_scenario(&ops, &cfg)
                .unwrap_or_else(|e| panic!("contiguous sweep {mode:?} keep={keep_bytes}: {e}"));
            assert!(!ok.committed_post_tx);
        }
    }

    // 2. Mode C secondary crash during recovery after contiguous torn write on Page 2+.
    let primary_spec = FaultSpec {
        mode: FaultMode::TornCrash,
        op: FaultOp::StoreWriteContiguous,
        target_occurrence: contig_occ,
        position: FaultPosition::After,
        phase: FaultPhase::Normal,
        torn_policy: TornWritePolicy::DurablePlusTornPrefix {
            keep_bytes: ps_usize + 512,
        },
        recovery_spec: None,
    };
    let rec_rep = run_recovery_sweep(&ops, &primary_spec, Some(step), ps, oracle);
    assert!(
        rec_rep.failures.is_empty(),
        "contiguous Mode C recovery sweep failed: {:?}",
        rec_rep.failures
    );
}

#[test]
#[ignore = "Tier 2 exhaustive N4.4 sweep (run with --ignored)"]
fn exhaustive_wal_multiframe_commit_torn_and_partial_io_sweep() {
    let oracle = resolve_sqlite3_bin().is_file();
    let ps = default_ps();
    let pad = "M".repeat(950);
    let mut ops = vec![
        sql_op("PRAGMA journal_mode = WAL;"),
        sql_op("PRAGMA wal_autocheckpoint = 0;"),
        sql_op("CREATE TABLE wm (id INTEGER PRIMARY KEY, k TEXT, body TEXT);"),
        sql_op("CREATE INDEX idx_wm_k ON wm(k);"),
        sql_op(&format!("INSERT INTO wm VALUES (1, 'seed', '{pad}');")),
        SimOp::Begin,
    ];
    for id in 2..=15 {
        ops.push(sql_op(&format!(
            "INSERT INTO wm VALUES ({id}, 'k_{id:02}', '{pad}');"
        )));
    }
    ops.push(SimOp::Commit);
    let commit_step = ops.len() - 1;

    let report = run_fault_sweep(
        &ops,
        Some(commit_step),
        true,
        TornWritePolicy::DropUnsynced,
        ps,
        oracle,
    );
    println!(
        "wal_multiframe_commit: cases={}, rolled_back={}, committed={}, live_unusable={}",
        report.cases_run,
        report.rolled_back_to_pre,
        report.committed_to_post,
        report.live_handle_findings.len()
    );
    assert!(
        report.failures.is_empty(),
        "failures: {:?}",
        report.failures
    );

    let boundaries =
        sqlite_sim::fault_runner::discover_boundaries(&ops, Some(commit_step), ps).unwrap();
    if let Some(frm_b) = boundaries.iter().find(|b| b.op == FaultOp::WalWriteFrames) {
        let frame_stride = 24 + ps.as_usize();
        for keep in [
            1_usize,
            12,
            24,
            24 + 128,
            frame_stride + 10,
            frame_stride + 500,
        ] {
            for mode in [FaultMode::TornCrash, FaultMode::PartialWriteIo] {
                let pos = if mode == FaultMode::TornCrash {
                    FaultPosition::After
                } else {
                    FaultPosition::Before
                };
                let cfg = sqlite_sim::fault_runner::FaultRunConfig {
                    spec: FaultSpec {
                        mode,
                        op: FaultOp::WalWriteFrames,
                        target_occurrence: frm_b.step_occurrence,
                        position: pos,
                        phase: FaultPhase::Normal,
                        torn_policy: TornWritePolicy::DurablePlusTornPrefix { keep_bytes: keep },
                        recovery_spec: None,
                    },
                    step_filter: Some(commit_step),
                    page_size: ps,
                    external_sqlite_check: oracle,
                };
                let ok = sqlite_sim::fault_runner::run_fault_scenario(&ops, &cfg)
                    .unwrap_or_else(|e| panic!("WAL {mode:?} keep={keep}: {e}"));
                assert!(!ok.committed_post_tx);
            }
        }
    }
}

#[test]
#[ignore = "Tier 2 exhaustive N4.4 sweep (run with --ignored)"]
fn exhaustive_wal_checkpoint_and_recovery_crash_sweep() {
    let oracle = resolve_sqlite3_bin().is_file();
    let ps = default_ps();
    let pad = "C".repeat(1000);

    for ckpt_sql in [
        "PRAGMA wal_checkpoint(PASSIVE);",
        "PRAGMA wal_checkpoint(FULL);",
        "PRAGMA wal_checkpoint(RESTART);",
        "PRAGMA wal_checkpoint(TRUNCATE);",
    ] {
        let mut ops = vec![
            sql_op("PRAGMA journal_mode = WAL;"),
            sql_op("PRAGMA wal_autocheckpoint = 0;"),
            sql_op("CREATE TABLE wck (id INTEGER PRIMARY KEY, body TEXT);"),
        ];
        for id in 1..=12 {
            ops.push(sql_op(&format!("INSERT INTO wck VALUES ({id}, '{pad}');")));
        }
        let ckpt_step = ops.len();
        ops.push(sql_op(ckpt_sql));
        ops.push(sql_op(&format!(
            "INSERT INTO wck VALUES (99, 'after-ckpt-{pad}');"
        )));

        let report = run_fault_sweep(
            &ops,
            Some(ckpt_step),
            true,
            TornWritePolicy::DropUnsynced,
            ps,
            oracle,
        );
        println!(
            "wal_ckpt({ckpt_sql}): cases={}, rolled_back={}, committed={}",
            report.cases_run, report.rolled_back_to_pre, report.committed_to_post
        );
        assert!(
            report.failures.is_empty(),
            "checkpoint sweep ({ckpt_sql}) failed: {:?}",
            report.failures
        );

        let boundaries =
            sqlite_sim::fault_runner::discover_boundaries(&ops, Some(ckpt_step), ps).unwrap();
        if let Some(contig_b) = boundaries
            .iter()
            .find(|b| b.op == FaultOp::StoreWriteContiguous)
        {
            let cfg = sqlite_sim::fault_runner::FaultRunConfig {
                spec: FaultSpec {
                    mode: FaultMode::TornCrash,
                    op: FaultOp::StoreWriteContiguous,
                    target_occurrence: contig_b.step_occurrence,
                    position: FaultPosition::After,
                    phase: FaultPhase::Normal,
                    torn_policy: TornWritePolicy::DurablePlusTornPrefix {
                        keep_bytes: ps.as_usize() + 256,
                    },
                    recovery_spec: None,
                },
                step_filter: Some(ckpt_step),
                page_size: ps,
                external_sqlite_check: oracle,
            };
            sqlite_sim::fault_runner::run_fault_scenario(&ops, &cfg)
                .unwrap_or_else(|e| panic!("torn DB backfill during {ckpt_sql}: {e}"));
        }

        if let Some(sync_b) = boundaries.iter().find(|b| b.op == FaultOp::StoreSync) {
            let primary_spec = FaultSpec {
                mode: FaultMode::PowerLossCrash,
                op: FaultOp::StoreSync,
                target_occurrence: sync_b.step_occurrence,
                position: FaultPosition::Before,
                phase: FaultPhase::Normal,
                torn_policy: TornWritePolicy::DropUnsynced,
                recovery_spec: None,
            };
            let rec_rep = run_recovery_sweep(&ops, &primary_spec, Some(ckpt_step), ps, oracle);
            assert!(
                rec_rep.failures.is_empty(),
                "Mode C recovery sweep ({ckpt_sql}) failed: {:?}",
                rec_rep.failures
            );
        }
    }
}

#[test]
#[ignore = "exhaustive auto_vacuum=FULL and tight dirty-page spill crash sweep; run in --release"]
fn exhaustive_autovacuum_full_and_dirty_spill_crash_boundaries() {
    let ps = default_ps();
    let oracle = sqlite_sim::resolve_sqlite3_bin().is_file();
    let pad = "Z".repeat(2_048);

    for is_wal in [false, true] {
        let mut ops = vec![sql_op("PRAGMA auto_vacuum = FULL;")];
        if is_wal {
            ops.push(sql_op("PRAGMA journal_mode = WAL;"));
            ops.push(sql_op("PRAGMA wal_autocheckpoint = 0;"));
        }
        ops.push(sql_op("PRAGMA cache_size = 8;"));
        ops.push(sql_op(
            "CREATE TABLE av_crash (id INTEGER PRIMARY KEY, body TEXT);",
        ));
        ops.push(SimOp::Begin);
        for id in 1..=24 {
            ops.push(sql_op(&format!(
                "INSERT INTO av_crash VALUES ({id}, '{pad}');"
            )));
        }
        ops.push(SimOp::Commit);
        let del_step = ops.len();
        ops.push(sql_op("DELETE FROM av_crash WHERE id <= 18;"));

        let report = run_fault_sweep(
            &ops,
            Some(del_step),
            true,
            TornWritePolicy::DropUnsynced,
            ps,
            oracle,
        );
        assert!(
            report.failures.is_empty(),
            "auto_vacuum=FULL + dirty-spill crash sweep failed (wal={is_wal}): {:?}",
            report.failures
        );
    }
}

#[test]
#[ignore = "Exhaustive directory-loss commit and next-transaction crash verification"]
fn exhaustive_directory_durability() {
    use sqlite_sim::fault_runner::{FaultRunConfig, discover_boundaries, run_fault_scenario};
    let oracle = resolve_sqlite3_bin().is_file();
    for (journal, sync) in [("DELETE", "FULL"), ("DELETE", "EXTRA"), ("WAL", "FULL")] {
        let ops = [
            sql_op("CREATE TABLE durable(id INTEGER PRIMARY KEY, v TEXT)"),
            sql_op(&format!("PRAGMA journal_mode={journal}")),
            sql_op(&format!("PRAGMA synchronous={sync}")),
            SimOp::Begin,
            sql_op("INSERT INTO durable VALUES(1,'acknowledged')"),
            SimOp::Commit,
            SimOp::Begin,
            sql_op("INSERT INTO durable VALUES(2,'next')"),
            SimOp::Commit,
        ];
        for step in [5, 8] {
            let events = discover_boundaries(&ops, Some(step), default_ps()).unwrap();
            let final_op = if journal == "WAL" {
                FaultOp::WalSync
            } else {
                FaultOp::JournalDirSync
            };
            if step == 5 && journal == "WAL" {
                assert!(events.iter().any(|b| b.op == FaultOp::WalDirSync));
            }
            let barrier = events
                .iter()
                .rfind(|b| b.op == final_op)
                .expect("missing commit barrier");
            let sweep = run_fault_sweep(
                &ops,
                Some(step),
                true,
                TornWritePolicy::DropUnsynced,
                default_ps(),
                oracle,
            );
            println!(
                "{journal}+{sync} step={step} cases={} live_unusable={}",
                sweep.cases_run,
                sweep.live_handle_findings.len()
            );
            assert_eq!(sweep.cases_run, events.len() * 4);
            assert_eq!(sweep.failures.len(), 0, "{:?}", sweep.failures);
            assert_eq!(
                sweep.live_handle_findings.len(),
                0,
                "{:?}",
                sweep.live_handle_findings
            );
            // WAL recovery normally admits either snapshot. After its last sync only
            // the post-commit snapshot is legal. The next sweep also requires row 1.
            let cfg = FaultRunConfig {
                spec: FaultSpec {
                    op: final_op,
                    target_occurrence: barrier.step_occurrence,
                    mode: FaultMode::PowerLossCrash,
                    position: FaultPosition::After,
                    phase: FaultPhase::Normal,
                    torn_policy: TornWritePolicy::DropUnsynced,
                    recovery_spec: None,
                },
                step_filter: Some(step),
                page_size: default_ps(),
                external_sqlite_check: oracle,
            };
            assert!(run_fault_scenario(&ops, &cfg).unwrap().committed_post_tx);
        }
    }
}
