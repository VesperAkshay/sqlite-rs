//! Fast deterministic CI simulation tests (~2-5s total across all OS runners).
#![forbid(unsafe_code)]

use std::path::PathBuf;

use sqlite_sim::op::{ParityPolicy, SimOp, SimProfile, StoreMode, parse_trace, serialize_trace};
use sqlite_sim::oracle::resolve_sqlite3_bin;
use sqlite_sim::runner::{FailureKind, SimConfig, run_simulation};
use sqlite_sim::{generate_trace, shrink_failing_trace};
use sqlite_storage::PageSize;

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
    // Inject a deterministic RsOnlyErr-policy failure that unexpectedly succeeds.
    ops.push(SimOp::ExecSql {
        sql: "SELECT 1;".to_owned(),
        policy: ParityPolicy::RsOnlyErr,
    });
    let config = SimConfig {
        seeds: vec![0],
        steps: ops.len(),
        profile: SimProfile::DmlHeavy,
        mode: StoreMode::Memory,
        differential: false,
        shrink_on_fail: false,
        page_size: PageSize::new(4096).expect("4096 is valid page size"),
        output_dir: PathBuf::from("target/sim-failures"),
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
            differential: false,
            shrink_on_fail: true,
            page_size: PageSize::new(4096).expect("4096 is valid page size"),
            output_dir: PathBuf::from("target/sim-failures"),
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
            differential: oracle_available,
            shrink_on_fail: true,
            page_size: PageSize::new(4096).expect("4096 is valid page size"),
            output_dir: PathBuf::from("target/sim-failures"),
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
