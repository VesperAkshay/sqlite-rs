//! Tier 1: Fast deterministic CI simulation & fault-injection tests (~2-4s total across all OS runners).
#![forbid(unsafe_code)]

use std::path::PathBuf;

use sqlite_sim::fault::{
    FaultMode, FaultOp, FaultPhase, FaultPosition, FaultSpec, RecoveryFaultSpec, TornWritePolicy,
};
use sqlite_sim::fault_runner::{
    FailureClass, FaultFailure, FaultRunConfig, FaultSignature, discover_boundaries,
    run_fault_scenario, run_fault_sweep,
};
use sqlite_sim::op::{
    ParityPolicy, SimJournalMode, SimOp, SimProfile, StoreMode, parse_trace, serialize_trace,
};
use sqlite_sim::oracle::resolve_sqlite3_bin;
use sqlite_sim::runner::{FailureKind, SimConfig, run_simulation};
use sqlite_sim::{generate_trace, shrink_failing_trace, shrink_fault_failure};
use sqlite_storage::PageSize;

fn default_ps() -> PageSize {
    PageSize::new(4096).expect("4096 is valid")
}

fn sql_op(sql: &str) -> SimOp {
    SimOp::ExecSql {
        sql: sql.to_owned(),
        policy: ParityPolicy::Strict,
    }
}

#[test]
fn trace_generation_is_strictly_deterministic() {
    for profile in SimProfile::all() {
        for mode in [StoreMode::Memory, StoreMode::Disk] {
            let a = generate_trace(0xDEAD_BEEF_CAFE_0042, profile, mode, 60);
            let b = generate_trace(0xDEAD_BEEF_CAFE_0042, profile, mode, 60);
            assert_eq!(serialize_trace(&a), serialize_trace(&b));
        }
    }
}

#[test]
fn simtrace_round_trip_is_lossless() {
    for profile in SimProfile::all() {
        let ops = generate_trace(0x1234_5678, profile, StoreMode::Disk, 80);
        let encoded = serialize_trace(&ops);
        let decoded = parse_trace(&encoded).expect("parse_trace should succeed");
        assert_eq!(ops, decoded);
    }
}

#[test]
fn shrinker_reduces_synthetic_failing_trace() {
    let mut ops = generate_trace(0x77, SimProfile::DmlHeavy, StoreMode::Memory, 15);
    ops.push(SimOp::ExecSql {
        sql: "SELECT 1;".to_owned(),
        policy: ParityPolicy::RsOnlyErr,
    });
    let config = SimConfig {
        seeds: vec![0],
        steps: ops.len(),
        profile: SimProfile::DmlHeavy,
        mode: StoreMode::Memory,
        journal_mode: SimJournalMode::Delete,
        differential: false,
        shrink_on_fail: false,
        page_size: default_ps(),
        output_dir: PathBuf::from("target/sim-failures"),
        swarm: false,
        doublecheck: false,
        check_properties: false,
    };
    let target = FailureKind::ResultMismatch {
        step: 0,
        sql: String::new(),
        rs_summary: String::new(),
        oracle_summary: String::new(),
    };
    let res = shrink_failing_trace(&ops, &config, &target);
    assert!(
        res.minimized.len() <= 2,
        "expected minimal reproducer <= 2 ops, got {} ops: {:?}",
        res.minimized.len(),
        res.minimized
    );
}

#[test]
fn ci_memory_simulation_all_profiles() {
    for profile in SimProfile::all() {
        let config = SimConfig {
            seeds: vec![0x1, 0x2, 0x3],
            steps: 50,
            profile,
            mode: StoreMode::Memory,
            journal_mode: SimJournalMode::Delete,
            differential: false,
            shrink_on_fail: true,
            page_size: default_ps(),
            output_dir: PathBuf::from("target/sim-failures"),
            swarm: false,
            doublecheck: false,
            check_properties: false,
        };
        let report = run_simulation(&config);
        assert!(
            report.is_clean(),
            "memory sim failed for {}: {:?}",
            profile.as_str(),
            report.failures
        );
    }
}

#[test]
fn ci_disk_simulation_with_optional_differential() {
    let oracle_available = resolve_sqlite3_bin().is_file();
    for profile in [SimProfile::FullMix, SimProfile::PreparedAndSchema] {
        let config = SimConfig {
            seeds: vec![0xA, 0xB],
            steps: 60,
            profile,
            mode: StoreMode::Disk,
            journal_mode: SimJournalMode::Delete,
            differential: oracle_available,
            shrink_on_fail: true,
            page_size: default_ps(),
            output_dir: PathBuf::from("target/sim-failures"),
            swarm: false,
            doublecheck: false,
            check_properties: false,
        };
        let report = run_simulation(&config);
        assert!(
            report.is_clean(),
            "disk sim (differential={oracle_available}) failed for {}: {:?}",
            profile.as_str(),
            report.failures
        );
    }
}

// ---------------------------------------------------------------------------
// N3.2 Tier 1 Crash-Consistency & Fault-Injection CI Tests
// ---------------------------------------------------------------------------

#[test]
fn ci_fault_multipage_indexed_commit_boundaries() {
    let ps = default_ps();
    let oracle = resolve_sqlite3_bin().is_file();
    let pad = "X".repeat(900);
    let mut ops = vec![
        sql_op("CREATE TABLE items (id INTEGER PRIMARY KEY, k TEXT, pad TEXT);"),
        sql_op("CREATE INDEX idx_items_k ON items(k);"),
        sql_op(&format!("INSERT INTO items VALUES (1, 'a', '{pad}');")),
        SimOp::Begin,
    ];
    for id in 2..=12 {
        ops.push(sql_op(&format!(
            "INSERT INTO items VALUES ({id}, 'k_{id:02}', '{pad}');"
        )));
    }
    ops.push(SimOp::Commit);

    let target_step = ops.len() - 1; // COMMIT step triggers Phase 1-4 rollback journal protocol
    let boundaries = discover_boundaries(&ops, Some(target_step), ps).expect("discover boundaries");
    assert!(
        boundaries
            .iter()
            .any(|b| b.op == FaultOp::StoreAllocatePages)
            && boundaries.iter().any(|b| b.op == FaultOp::JournalRemove),
        "expected multi-page allocation and journal removal boundaries"
    );

    // Representative crash + transient I/O boundaries across every protocol phase.
    let key_ops = [
        FaultOp::JournalCreate,
        FaultOp::JournalAppend,
        FaultOp::JournalWriteAtStart,
        FaultOp::JournalSync,
        FaultOp::StoreAllocatePages,
        FaultOp::StoreWritePage,
        FaultOp::StoreWriteContiguous,
        FaultOp::StoreSync,
        FaultOp::JournalRemove,
    ];
    for op_kind in key_ops {
        if let Some(ev) = boundaries.iter().find(|b| b.op == op_kind) {
            for pos in [FaultPosition::Before, FaultPosition::After] {
                for mode in [FaultMode::PowerLossCrash, FaultMode::TransientIo] {
                    let cfg = FaultRunConfig {
                        spec: FaultSpec {
                            mode,
                            op: ev.op,
                            target_occurrence: ev.step_occurrence,
                            position: pos,
                            phase: FaultPhase::Normal,
                            torn_policy: TornWritePolicy::DropUnsynced,
                            recovery_spec: None,
                        },
                        step_filter: Some(ev.sim_step),
                        page_size: ps,
                        external_sqlite_check: oracle,
                    };
                    let ok = run_fault_scenario(&ops, &cfg)
                        .unwrap_or_else(|e| panic!("failed {op_kind} {pos:?} {mode:?}: {e}"));
                    let expected_post =
                        op_kind == FaultOp::JournalRemove && pos == FaultPosition::After;
                    assert_eq!(ok.committed_post_tx, expected_post);
                }
            }
        }
    }
}

#[test]
fn ci_fault_ddl_drop_alter_and_pragma() {
    let ps = default_ps();
    let oracle = resolve_sqlite3_bin().is_file();
    let ops = vec![
        sql_op("CREATE TABLE t1 (id INTEGER PRIMARY KEY, a INT);"),
        sql_op("CREATE TABLE t2 (id INTEGER PRIMARY KEY, b TEXT);"),
        sql_op("INSERT INTO t1 VALUES (1, 10), (2, 20);"),
        sql_op("ALTER TABLE t1 ADD COLUMN c TEXT NOT NULL DEFAULT 'dflt';"),
        sql_op("DROP TABLE t2;"),
        sql_op("PRAGMA user_version = 77;"),
    ];

    for step in [3_usize, 4, 5] {
        let boundaries = discover_boundaries(&ops, Some(step), ps).expect("discover DDL/PRAGMA");
        for ev in boundaries.iter().filter(|b| {
            matches!(
                b.op,
                FaultOp::JournalWriteAtStart | FaultOp::StoreWritePage | FaultOp::JournalRemove
            )
        }) {
            for pos in [FaultPosition::Before, FaultPosition::After] {
                let cfg = FaultRunConfig {
                    spec: FaultSpec {
                        mode: FaultMode::PowerLossCrash,
                        op: ev.op,
                        target_occurrence: ev.step_occurrence,
                        position: pos,
                        phase: FaultPhase::Normal,
                        torn_policy: TornWritePolicy::DropUnsynced,
                        recovery_spec: None,
                    },
                    step_filter: Some(step),
                    page_size: ps,
                    external_sqlite_check: oracle,
                };
                let ok = run_fault_scenario(&ops, &cfg)
                    .unwrap_or_else(|e| panic!("DDL/PRAGMA step={step} {} {pos:?}: {e}", ev.op));
                assert_eq!(
                    ok.committed_post_tx,
                    ev.op == FaultOp::JournalRemove && pos == FaultPosition::After
                );
            }
        }
    }
}

#[test]
fn ci_fault_vacuum_shrink_and_journal_remove_matrix() {
    let ps = default_ps();
    let oracle = resolve_sqlite3_bin().is_file();
    let pad = "V".repeat(1200);
    let ops = vec![
        sql_op("CREATE TABLE keep (id INTEGER PRIMARY KEY, val TEXT);"),
        sql_op("CREATE TABLE junk (id INTEGER PRIMARY KEY, pad TEXT);"),
        sql_op("INSERT INTO keep VALUES (1, 'alive');"),
        sql_op(&format!(
            "INSERT INTO junk VALUES (1, '{pad}'), (2, '{pad}'), (3, '{pad}'), (4, '{pad}');"
        )),
        sql_op("DROP TABLE junk;"),
        sql_op("VACUUM;"),
    ];

    let vac_step = ops.len() - 1;
    let boundaries = discover_boundaries(&ops, Some(vac_step), ps).expect("discover VACUUM");
    for op_kind in [
        FaultOp::JournalSync,
        FaultOp::StoreWritePage,
        FaultOp::StoreTruncatePages,
        FaultOp::StoreSync,
        FaultOp::JournalRemove,
    ] {
        let ev = boundaries
            .iter()
            .rfind(|b| b.op == op_kind)
            .unwrap_or_else(|| panic!("expected {op_kind} during shrinking VACUUM"));
        for pos in [FaultPosition::Before, FaultPosition::After] {
            for mode in [FaultMode::PowerLossCrash, FaultMode::TransientIo] {
                let cfg = FaultRunConfig {
                    spec: FaultSpec {
                        mode,
                        op: op_kind,
                        target_occurrence: ev.step_occurrence,
                        position: pos,
                        phase: FaultPhase::Normal,
                        torn_policy: TornWritePolicy::DropUnsynced,
                        recovery_spec: None,
                    },
                    step_filter: Some(vac_step),
                    page_size: ps,
                    external_sqlite_check: oracle,
                };
                let ok = run_fault_scenario(&ops, &cfg)
                    .unwrap_or_else(|e| panic!("VACUUM {op_kind} {pos:?} {mode:?}: {e}"));
                let expected_post =
                    op_kind == FaultOp::JournalRemove && pos == FaultPosition::After;
                assert_eq!(ok.committed_post_tx, expected_post);
            }
        }
    }
}

#[test]
fn ci_fault_torn_write_and_subset_barriers() {
    let ps = default_ps();
    let oracle = resolve_sqlite3_bin().is_file();
    let pad = "T".repeat(900);
    let ops = vec![
        sql_op("CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT);"),
        sql_op(&format!("INSERT INTO t VALUES (1, '{pad}'), (2, '{pad}');")),
        sql_op(&format!("INSERT INTO t VALUES (3, '{pad}'), (4, '{pad}');")),
    ];

    let step = 2;
    let boundaries = discover_boundaries(&ops, Some(step), ps).expect("discover torn target");
    // Phase 1 torn journal header/record & Phase 3 torn DB page write & subset persistence.
    let targets = [
        (
            FaultOp::JournalCreate,
            TornWritePolicy::DurablePlusTornPrefix { keep_bytes: 16 },
        ),
        (
            FaultOp::JournalWriteAtStart,
            TornWritePolicy::DurablePlusTornPrefix { keep_bytes: 12 },
        ),
        (
            FaultOp::StoreWriteContiguous,
            TornWritePolicy::DurablePlusTornPrefix { keep_bytes: 512 },
        ),
        (
            FaultOp::StoreWriteContiguous,
            TornWritePolicy::DurablePlusSubset { mask: 0b10101 },
        ),
    ];

    for (op_kind, policy) in targets {
        let ev = boundaries
            .iter()
            .find(|b| b.op == op_kind)
            .expect("boundary present");
        let cfg = FaultRunConfig {
            spec: FaultSpec {
                mode: FaultMode::TornCrash,
                op: op_kind,
                target_occurrence: ev.step_occurrence,
                position: FaultPosition::After,
                phase: FaultPhase::Normal,
                torn_policy: policy,
                recovery_spec: None,
            },
            step_filter: Some(step),
            page_size: ps,
            external_sqlite_check: oracle,
        };
        let ok = run_fault_scenario(&ops, &cfg)
            .unwrap_or_else(|e| panic!("torn {op_kind} {policy:?}: {e}"));
        assert!(!ok.committed_post_tx);
    }
}

#[test]
fn ci_fault_recovery_crash_idempotency() {
    let ps = default_ps();
    let oracle = resolve_sqlite3_bin().is_file();
    let pad = "R".repeat(1200);
    let ops = vec![
        sql_op("CREATE TABLE r (id INTEGER PRIMARY KEY, pad TEXT);"),
        sql_op("INSERT INTO r VALUES (1, 'seed');"),
        sql_op(&format!(
            "INSERT INTO r VALUES (2, '{pad}'), (3, '{pad}'), (4, '{pad}'), (5, '{pad}'), (6, '{pad}'), (7, '{pad}');"
        )),
    ];

    let step = 2;
    let boundaries = discover_boundaries(&ops, Some(step), ps).expect("discover step");
    let primary_sync = boundaries
        .iter()
        .find(|b| b.op == FaultOp::StoreSync)
        .expect("StoreSync in insert commit");

    for (rec_op, rec_pos) in [
        (FaultOp::StoreWritePage, FaultPosition::After),
        (FaultOp::StoreTruncatePages, FaultPosition::After),
        (FaultOp::StoreSync, FaultPosition::Before),
        (FaultOp::JournalRemove, FaultPosition::Before),
        (FaultOp::JournalRemove, FaultPosition::After),
    ] {
        let cfg = FaultRunConfig {
            spec: FaultSpec {
                mode: FaultMode::RecoveryCrash,
                op: FaultOp::StoreSync,
                target_occurrence: primary_sync.step_occurrence,
                position: FaultPosition::After,
                phase: FaultPhase::Normal,
                torn_policy: TornWritePolicy::DropUnsynced,
                recovery_spec: Some(RecoveryFaultSpec {
                    op: rec_op,
                    target_occurrence: 1,
                    position: rec_pos,
                    torn_policy: TornWritePolicy::DropUnsynced,
                }),
            },
            step_filter: Some(step),
            page_size: ps,
            external_sqlite_check: oracle,
        };
        let ok = run_fault_scenario(&ops, &cfg)
            .unwrap_or_else(|e| panic!("recovery crash {rec_op} {rec_pos:?}: {e}"));
        assert!(
            !ok.committed_post_tx,
            "recovery crash must converge back to exact pre-commit state"
        );
    }
}

#[test]
fn ci_fault_shrinker_preserves_signature() {
    let ps = default_ps();
    // Create a failing synthetic FaultFailure whose FaultNotTriggered signature stays fixed while shrinking prefix steps.
    let ops = vec![
        sql_op("CREATE TABLE t (id INTEGER PRIMARY KEY);"),
        sql_op("INSERT INTO t VALUES (1);"),
        sql_op("INSERT INTO t VALUES (2);"),
    ];
    let spec = FaultSpec {
        mode: FaultMode::PowerLossCrash,
        op: FaultOp::StoreTruncatePages, // absent in pure INSERTs -> FaultNotTriggered
        target_occurrence: 1,
        position: FaultPosition::Before,
        phase: FaultPhase::Normal,
        torn_policy: TornWritePolicy::DropUnsynced,
        recovery_spec: None,
    };
    let synthetic = FaultFailure {
        signature: FaultSignature {
            class: FailureClass::FaultNotTriggered,
            mode: FaultMode::PowerLossCrash,
            phase: FaultPhase::Normal,
            op: FaultOp::StoreTruncatePages,
            relative_occurrence: 1,
            position: FaultPosition::Before,
            side_effect_completed: false,
            recovery_op: None,
        },
        message: "synthetic".to_owned(),
        trace: ops,
        spec: spec.clone(),
        triggered_step: 2,
    };
    let cfg = FaultRunConfig {
        spec,
        step_filter: None,
        page_size: ps,
        external_sqlite_check: false,
    };
    let shrunk = shrink_fault_failure(&synthetic, &cfg);
    assert_eq!(shrunk.failure.signature, synthetic.signature);
    assert_eq!(shrunk.failure.trace.len(), 1);
}

#[test]
fn ci_fault_contiguous_four_outcomes_and_torn_prefix_sweeps() {
    let ps = default_ps();
    let ps_usize = ps.as_usize();
    let oracle = resolve_sqlite3_bin().is_file();
    let pad = "C".repeat(900);
    // Step 2 forces a multi-page contiguous flush starting at Page 1 (schema + multi-page root/leaves).
    let ops = vec![
        sql_op("CREATE TABLE c_t (id INTEGER PRIMARY KEY, code TEXT, body TEXT);"),
        sql_op("CREATE INDEX idx_ct_code ON c_t(code);"),
        sql_op(&format!(
            "INSERT INTO c_t VALUES (1,'a','{pad}'),(2,'b','{pad}'),(3,'c','{pad}'),(4,'d','{pad}'),(5,'e','{pad}'),(6,'f','{pad}');"
        )),
    ];

    let step = 2;
    let boundaries =
        discover_boundaries(&ops, Some(step), ps).expect("discover contiguous write boundaries");
    let contig_ev = boundaries
        .iter()
        .find(|b| b.op == FaultOp::StoreWriteContiguous)
        .expect("expected StoreWriteContiguous boundary in multi-page commit");

    // Outcomes 1 & 2: Before (0 bytes written) and After (unsynced dropped) under PowerLossCrash & TransientIo.
    for (pos, mode) in [
        (FaultPosition::Before, FaultMode::PowerLossCrash),
        (FaultPosition::Before, FaultMode::TransientIo),
        (FaultPosition::After, FaultMode::PowerLossCrash),
    ] {
        let cfg = FaultRunConfig {
            spec: FaultSpec {
                mode,
                op: FaultOp::StoreWriteContiguous,
                target_occurrence: contig_ev.step_occurrence,
                position: pos,
                phase: FaultPhase::Normal,
                torn_policy: TornWritePolicy::DropUnsynced,
                recovery_spec: None,
            },
            step_filter: Some(step),
            page_size: ps,
            external_sqlite_check: oracle,
        };
        let ok = run_fault_scenario(&ops, &cfg)
            .unwrap_or_else(|e| panic!("contiguous {pos:?} {mode:?}: {e}"));
        assert!(!ok.committed_post_tx);
    }

    // Outcomes 3 & 4: Torn crash prefix (After) AND Partial physical write + mid-write Io Err (Before + TransientIo)
    // across inside Page 1, exact page boundary, and inside Page 2+.
    let cut_points = [
        512_usize,
        ps_usize / 2,
        ps_usize,
        ps_usize + 512,
        2 * ps_usize - 17,
    ];
    for keep_bytes in cut_points {
        for (mode, pos, label) in [
            (FaultMode::TornCrash, FaultPosition::After, "torn-crash"),
            (
                FaultMode::TransientIo,
                FaultPosition::Before,
                "partial-write-io-err",
            ),
        ] {
            let cfg = FaultRunConfig {
                spec: FaultSpec {
                    mode,
                    op: FaultOp::StoreWriteContiguous,
                    target_occurrence: contig_ev.step_occurrence,
                    position: pos,
                    phase: FaultPhase::Normal,
                    torn_policy: TornWritePolicy::DurablePlusTornPrefix { keep_bytes },
                    recovery_spec: None,
                },
                step_filter: Some(step),
                page_size: ps,
                external_sqlite_check: oracle,
            };
            let ok = run_fault_scenario(&ops, &cfg)
                .unwrap_or_else(|e| panic!("contiguous {label} keep_bytes={keep_bytes}: {e}"));
            assert!(!ok.committed_post_tx);
        }
    }
}

#[test]
fn ci_transient_io_in_multi_statement_begin_rolls_back_atomically() {
    let ps = default_ps();
    let oracle = resolve_sqlite3_bin().is_file();
    let long_label = "j".repeat(900);
    let ops = vec![
        sql_op(
            "CREATE TABLE t_5 (id INTEGER PRIMARY KEY, code INT DEFAULT 0, label TEXT DEFAULT 'init', score REAL DEFAULT 1.5, payload BLOB DEFAULT X'CAFE', c_6 INT NOT NULL DEFAULT -99);",
        ),
        sql_op(
            "INSERT INTO t_5 (id, code, label, score, payload, c_6) VALUES (2, 3076, 'row2', 956.375, X'36', -99), (3, 1359, NULL, NULL, NULL, -99);",
        ),
        SimOp::Begin,
        // Ordinary constraint error inside BEGIN must NOT abort the rest of the transaction.
        sql_op(
            "INSERT INTO t_5 (id, code, label, score, payload, c_6) VALUES (2, 0, 'dup', 0.0, NULL, 0);",
        ),
        sql_op("UPDATE t_5 SET c_6 = 2553 WHERE id = 2;"),
        sql_op(&format!(
            "INSERT INTO t_5 (id, code, label, score, payload, c_6) VALUES (7, 1, '{long_label}', -323.625, X'6A', -47);"
        )),
        SimOp::Commit,
    ];

    let boundaries = discover_boundaries(&ops, None, ps).expect("discover boundaries");
    let update_read_occ = boundaries
        .iter()
        .find(|b| b.sim_step == 4 && b.op == FaultOp::StoreReadPage)
        .expect("expected StoreReadPage boundary during UPDATE inside BEGIN")
        .global_occurrence;

    for pos in [FaultPosition::Before, FaultPosition::After] {
        let cfg = FaultRunConfig {
            spec: FaultSpec {
                mode: FaultMode::TransientIo,
                op: FaultOp::StoreReadPage,
                target_occurrence: update_read_occ,
                position: pos,
                phase: FaultPhase::Normal,
                torn_policy: TornWritePolicy::DropUnsynced,
                recovery_spec: None,
            },
            step_filter: None,
            page_size: ps,
            external_sqlite_check: oracle,
        };
        let ok = run_fault_scenario(&ops, &cfg)
            .unwrap_or_else(|e| panic!("StoreReadPage {pos:?} inside BEGIN failed: {e}"));
        assert!(
            !ok.committed_post_tx,
            "TransientIo {pos:?} during UPDATE inside BEGIN must roll back atomically (pre-tx snapshot + integrity_check ok)"
        );
    }

    // Confirm without fault that the ordinary duplicate-key error is absorbed and both following writes commit.
    let clean_cfg = FaultRunConfig {
        spec: FaultSpec {
            mode: FaultMode::None,
            op: FaultOp::StoreReadPage,
            target_occurrence: 1,
            position: FaultPosition::Before,
            phase: FaultPhase::Normal,
            torn_policy: TornWritePolicy::DropUnsynced,
            recovery_spec: None,
        },
        step_filter: None,
        page_size: ps,
        external_sqlite_check: oracle,
    };
    run_fault_scenario(&ops, &clean_cfg).expect("unfaulted negative probe inside BEGIN succeeds");
}

#[test]
fn ci_disk_wal_simulation_with_optional_differential() {
    let oracle_available = resolve_sqlite3_bin().is_file();
    for profile in [SimProfile::FullMix, SimProfile::PreparedAndSchema] {
        let config = SimConfig {
            seeds: vec![0xA, 0xB],
            steps: 60,
            profile,
            mode: StoreMode::Disk,
            journal_mode: SimJournalMode::Wal,
            differential: oracle_available,
            shrink_on_fail: true,
            page_size: default_ps(),
            output_dir: PathBuf::from("target/sim-failures"),
            swarm: false,
            doublecheck: false,
            check_properties: false,
        };
        let report = run_simulation(&config);
        assert!(
            report.is_clean(),
            "disk WAL sim (differential={oracle_available}) failed for {}: {:?}",
            profile.as_str(),
            report.failures
        );
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn ci_fault_wal_commit_and_checkpoint_boundaries() {
    let ps = default_ps();
    let oracle = resolve_sqlite3_bin().is_file();
    let pad = "W".repeat(900);

    // 1. WAL commit crash sweep (FULL & NORMAL) across header, frames, and sync.
    for sync_pragma in ["PRAGMA synchronous = FULL;", "PRAGMA synchronous = NORMAL;"] {
        let mut ops = vec![
            sql_op("PRAGMA journal_mode = WAL;"),
            sql_op("PRAGMA wal_autocheckpoint = 0;"),
            sql_op("CREATE TABLE w_items (id INTEGER PRIMARY KEY, k TEXT, pad TEXT);"),
            sql_op(&format!("INSERT INTO w_items VALUES (1, 'seed', '{pad}');")),
            sql_op(sync_pragma),
            SimOp::Begin,
        ];
        for id in 2..=8 {
            ops.push(sql_op(&format!(
                "INSERT INTO w_items VALUES ({id}, 'k_{id}', '{pad}');"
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
        assert!(
            report.failures.is_empty(),
            "WAL commit sweep ({sync_pragma}) failed: {:?}",
            report.failures
        );

        // Torn WAL header (< 32B) and torn mid-frame during commit.
        let boundaries = discover_boundaries(&ops, Some(commit_step), ps).unwrap();
        if let Some(hdr_b) = boundaries.iter().find(|b| b.op == FaultOp::WalWriteHeader) {
            let cfg = FaultRunConfig {
                spec: FaultSpec {
                    mode: FaultMode::TornCrash,
                    op: FaultOp::WalWriteHeader,
                    target_occurrence: hdr_b.step_occurrence,
                    position: FaultPosition::After,
                    phase: FaultPhase::Normal,
                    torn_policy: TornWritePolicy::DurablePlusTornPrefix { keep_bytes: 16 },
                    recovery_spec: None,
                },
                step_filter: Some(commit_step),
                page_size: ps,
                external_sqlite_check: oracle,
            };
            let ok = run_fault_scenario(&ops, &cfg).expect("torn WAL header recovers");
            assert!(!ok.committed_post_tx);
        }
        if let Some(frm_b) = boundaries.iter().find(|b| b.op == FaultOp::WalWriteFrames) {
            for keep in [12_usize, 24 + 64] {
                let cfg = FaultRunConfig {
                    spec: FaultSpec {
                        mode: FaultMode::TornCrash,
                        op: FaultOp::WalWriteFrames,
                        target_occurrence: frm_b.step_occurrence,
                        position: FaultPosition::After,
                        phase: FaultPhase::Normal,
                        torn_policy: TornWritePolicy::DurablePlusTornPrefix { keep_bytes: keep },
                        recovery_spec: None,
                    },
                    step_filter: Some(commit_step),
                    page_size: ps,
                    external_sqlite_check: oracle,
                };
                let ok = run_fault_scenario(&ops, &cfg).expect("torn WAL frame recovers");
                assert!(!ok.committed_post_tx);
            }

            // Outcome 4: partial physical write + mid-write Err(Io) on WalWriteFrames.
            let p_cfg = FaultRunConfig {
                spec: FaultSpec {
                    mode: FaultMode::PartialWriteIo,
                    op: FaultOp::WalWriteFrames,
                    target_occurrence: frm_b.step_occurrence,
                    position: FaultPosition::Before,
                    phase: FaultPhase::Normal,
                    torn_policy: TornWritePolicy::DurablePlusTornPrefix {
                        keep_bytes: 24 + 64,
                    },
                    recovery_spec: None,
                },
                step_filter: Some(commit_step),
                page_size: ps,
                external_sqlite_check: oracle,
            };
            let p_ok = run_fault_scenario(&ops, &p_cfg).expect("Outcome 4 PartialWriteIo recovers");
            assert!(!p_ok.committed_post_tx);
        }
    }

    // 2. synchronous = FULL durability check: crash AFTER commit returns Ok MUST recover post_commit.
    {
        let ops = vec![
            sql_op("PRAGMA journal_mode = WAL;"),
            sql_op("PRAGMA wal_autocheckpoint = 0;"),
            sql_op("PRAGMA synchronous = FULL;"),
            sql_op("CREATE TABLE dur (id INTEGER PRIMARY KEY, v TEXT);"),
            sql_op("INSERT INTO dur VALUES (1, 'durable');"),
            sql_op("SELECT COUNT(*) FROM dur;"),
        ];
        let boundaries = discover_boundaries(&ops, Some(4), ps).unwrap();
        let sync_b = boundaries
            .iter()
            .rfind(|b| b.op == FaultOp::WalSync)
            .expect("WAL commit syncs");
        let cfg = FaultRunConfig {
            spec: FaultSpec {
                mode: FaultMode::PowerLossCrash,
                op: FaultOp::WalSync,
                target_occurrence: sync_b.step_occurrence,
                position: FaultPosition::After,
                phase: FaultPhase::Normal,
                torn_policy: TornWritePolicy::DropUnsynced,
                recovery_spec: None,
            },
            step_filter: Some(4),
            page_size: ps,
            external_sqlite_check: oracle,
        };
        let ok = run_fault_scenario(&ops, &cfg).expect("post-WalSync crash recovers");
        assert!(
            ok.committed_post_tx,
            "synchronous=FULL crash after WalSync must preserve post_commit"
        );
    }

    // 3. PASSIVE / RESTART / TRUNCATE mid-checkpoint crash sweeps.
    for ckpt_sql in [
        "PRAGMA wal_checkpoint(PASSIVE);",
        "PRAGMA wal_checkpoint(RESTART);",
        "PRAGMA wal_checkpoint(TRUNCATE);",
    ] {
        let ops = vec![
            sql_op("PRAGMA journal_mode = WAL;"),
            sql_op("PRAGMA wal_autocheckpoint = 0;"),
            sql_op("CREATE TABLE ck (id INTEGER PRIMARY KEY, v TEXT);"),
            sql_op(&format!(
                "INSERT INTO ck VALUES (1, '{pad}'), (2, '{pad}');"
            )),
            sql_op(ckpt_sql),
            sql_op(&format!("INSERT INTO ck VALUES (3, '{pad}');")),
        ];
        let rep = run_fault_sweep(
            &ops,
            Some(4),
            true,
            TornWritePolicy::DropUnsynced,
            ps,
            oracle,
        );
        assert!(
            rep.failures.is_empty(),
            "checkpoint sweep ({ckpt_sql}) failed: {:?}",
            rep.failures
        );
    }
}

#[test]
fn large_transaction_over_cache_capacity_commit_rollback_and_crash_recovery() {
    let ps = PageSize::new(4096).expect("4096");
    let oracle = resolve_sqlite3_bin().is_file();
    let pad = "Z".repeat(3500);

    for mode_prefix in [None, Some("PRAGMA journal_mode = WAL;")] {
        // Build a single explicit transaction that dirties > 80 distinct pages (exceeding default 64).
        let mut commit_ops = Vec::new();
        if let Some(p) = mode_prefix {
            commit_ops.push(sql_op(p));
        }
        commit_ops.push(sql_op(
            "CREATE TABLE big_tx (id INTEGER PRIMARY KEY, body TEXT);",
        ));
        commit_ops.push(SimOp::Begin);
        for i in 1_i64..=90 {
            commit_ops.push(sql_op(&format!(
                "INSERT INTO big_tx VALUES ({i}, '{pad}');"
            )));
        }
        commit_ops.push(SimOp::Commit);
        commit_ops.push(sql_op("SELECT COUNT(*) FROM big_tx;"));

        let commit_step = commit_ops.len() - 2;
        let rep = run_fault_sweep(
            &commit_ops,
            Some(commit_step),
            true,
            TornWritePolicy::DropUnsynced,
            ps,
            oracle,
        );
        assert!(
            rep.failures.is_empty(),
            "large-tx (>64 dirty pages) crash sweep failed ({mode_prefix:?}): {:?}",
            rep.failures
        );

        // Also verify explicit ROLLBACK after dirtying > 80 pages leaves 0 rows.
        let mut rb_ops = Vec::new();
        if let Some(p) = mode_prefix {
            rb_ops.push(sql_op(p));
        }
        rb_ops.push(sql_op(
            "CREATE TABLE big_rb (id INTEGER PRIMARY KEY, body TEXT);",
        ));
        rb_ops.push(SimOp::Begin);
        for i in 1_i64..=90 {
            rb_ops.push(sql_op(&format!(
                "INSERT INTO big_rb VALUES ({i}, '{pad}');"
            )));
        }
        rb_ops.push(SimOp::Rollback);
        rb_ops.push(sql_op("SELECT COUNT(*) FROM big_rb;"));

        let rb_step = rb_ops.len() - 2;
        let rb_rep = run_fault_sweep(
            &rb_ops,
            Some(rb_step),
            false,
            TornWritePolicy::DropUnsynced,
            ps,
            oracle,
        );
        assert!(
            rb_rep.failures.is_empty(),
            "large-tx (>64 dirty pages) rollback sweep failed ({mode_prefix:?}): {:?}",
            rb_rep.failures
        );
    }
}

#[test]
fn ci_swarm_multi_seed_delete_and_wal() {
    for journal_mode in [SimJournalMode::Delete, SimJournalMode::Wal] {
        let config = SimConfig {
            seeds: vec![0x101, 0x102, 0x103, 0x104],
            steps: 75,
            profile: SimProfile::FullMix,
            mode: StoreMode::Disk,
            journal_mode,
            differential: false,
            shrink_on_fail: false,
            page_size: default_ps(),
            output_dir: PathBuf::from("target/sim-failures"),
            swarm: true,
            doublecheck: false,
            check_properties: false,
        };
        let report = run_simulation(&config);
        assert!(
            report.is_clean(),
            "swarm multi-seed failed ({journal_mode:?}): {:?}",
            report.failures
        );
    }
}

#[test]
fn ci_doublecheck_determinism_with_swarm() {
    for journal_mode in [SimJournalMode::Delete, SimJournalMode::Wal] {
        let config = SimConfig {
            seeds: vec![0x42, 0x43],
            steps: 60,
            profile: SimProfile::FullMix,
            mode: StoreMode::Disk,
            journal_mode,
            differential: false,
            shrink_on_fail: false,
            page_size: default_ps(),
            output_dir: PathBuf::from("target/sim-failures"),
            swarm: true,
            doublecheck: true,
            check_properties: false,
        };
        let report = run_simulation(&config);
        assert!(
            report.is_clean(),
            "doublecheck determinism failed ({journal_mode:?}): {:?}",
            report.failures
        );
    }
}

#[test]
fn ci_embedded_properties_spill_and_optimizer_equivalence() {
    for journal_mode in [SimJournalMode::Delete, SimJournalMode::Wal] {
        let config = SimConfig {
            seeds: vec![0x201],
            steps: 50,
            profile: SimProfile::FullMix,
            mode: StoreMode::Disk,
            journal_mode,
            differential: false,
            shrink_on_fail: false,
            page_size: default_ps(),
            output_dir: PathBuf::from("target/sim-failures"),
            swarm: false,
            doublecheck: false,
            check_properties: true,
        };
        let report = run_simulation(&config);
        assert!(
            report.is_clean(),
            "embedded properties failed ({journal_mode:?}): {:?}",
            report.failures
        );
    }
}
