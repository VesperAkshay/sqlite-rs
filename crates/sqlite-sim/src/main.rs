//! CLI entry point for deterministic simulation, differential verification,
//! and storage fault/crash-consistency campaigns.
#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use sqlite_sim::backend::{DiskBackend, InMemoryBackend};
use sqlite_sim::fault::{
    FaultMode, FaultOp, FaultPhase, FaultPosition, FaultSpec, RecoveryFaultSpec, TornWritePolicy,
};
use sqlite_sim::fault_runner::{
    FaultFailure, FaultRunConfig, discover_boundaries, run_fault_scenario, run_fault_sweep,
    run_recovery_sweep,
};
use sqlite_sim::generator::generate_trace;
use sqlite_sim::op::{
    ParityPolicy, SimJournalMode, SimOp, SimProfile, StoreMode, export_sql_script, parse_trace,
    serialize_trace,
};
use sqlite_sim::oracle::resolve_sqlite3_bin;
use sqlite_sim::rng::SimRng;
use sqlite_sim::runner::{SimConfig, SimFailure, replay_trace, run_simulation};
use sqlite_sim::shrink::shrink_fault_failure;
use sqlite_storage::PageSize;

fn print_usage() {
    println!(
        "Usage: sqlite-sim [OPTIONS]\n\
         \n\
         Simulation Options:\n\
         \x20 --seed <u64|0xHEX>              Starting seed (default: 0x1)\n\
         \x20 --seeds <N>                     Consecutive seeds to run (default: 1)\n\
         \x20 --steps <N>                     Steps per seed trace (default: 200)\n\
         \x20 --profile <name>                dml-heavy|ddl-churn|prepared-and-schema|full-mix\n\
         \x20 --mode <name>                   memory|disk (default: disk)\n\
         \x20 --journal-mode <name>           delete|wal (default: delete)\n\
         \x20 --differential                  Require SQLite differential oracle (auto-enabled if sqlite3 is found)\n\
         \x20 --no-differential               Disable differential oracle\n\
         \x20 --swarm                         Enable per-seed feature masking & budget randomization\n\
         \x20 --doublecheck                   Re-run each seed and assert determinism\n\
         \x20 --check-properties              Run embedded spill & optimizer equivalence checks\n\
         \x20 --shrink                        Minimize failing traces via delta-debugging\n\
         \x20 --replay <path>                 Replay a serialized .simtrace file\n\
         \x20 --output-dir <dir>              Directory for failure artifacts (default: target/sim-failures)\n\
         \n\
         Fault Injection Options (N3.2):\n\
         \x20 --fault-mode <mode>             none|io|crash|torn|recovery-crash\n\
         \x20 --fault-op <op>                 store-read|store-write|store-write-contiguous|\n\
         \x20                                 store-alloc|store-truncate|store-sync|\n\
         \x20                                 journal-create|journal-append|journal-write-start|\n\
         \x20                                 journal-sync|journal-remove|journal-read\n\
         \x20 --fault-at <N>                  1-based occurrence index (default: 1)\n\
         \x20 --fault-position <before|after> Fault timing relative to side effect (default: before)\n\
         \x20 --fault-phase <normal|recovery> Phase where fault triggers (default: normal)\n\
         \x20 --torn-bytes <N>                Keep prefix of N bytes on torn crash writes\n\
         \x20 --torn-subset <mask|auto>       Bitmask subset of unsynced writes persisted on torn crash\n\
         \x20 --recovery-fault-op <op>        Recovery op faulted in Mode C recovery-crash\n\
         \x20 --recovery-fault-at <N>         1-based occurrence in recovery pass (default: 1)\n\
         \x20 --recovery-fault-position <pos> before|after in recovery pass (default: before)\n\
         \x20 --fault-sweep                   Exhaustive 1..=K before/after boundary sweep\n\
         \x20 --fault-sweep-io                Include Mode A TransientIo checks inside --fault-sweep\n\
         \x20 -h, --help                      Print this help message"
    );
}

fn parse_u64_hex_or_dec(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u64::from_str_radix(hex, 16).map_err(|e| format!("invalid hex '{raw}': {e}"))
    } else {
        trimmed
            .parse::<u64>()
            .map_err(|e| format!("invalid integer '{raw}': {e}"))
    }
}

#[derive(Clone, Copy)]
enum TornSubsetOpt {
    None,
    Explicit(u64),
    Auto,
}

#[allow(clippy::struct_excessive_bools)]
struct CliArgs {
    start_seed: u64,
    num_seeds: u64,
    steps: usize,
    profile: SimProfile,
    mode: StoreMode,
    journal_mode: SimJournalMode,
    differential: Option<bool>,
    swarm: bool,
    doublecheck: bool,
    check_properties: bool,
    shrink: bool,
    replay_path: Option<PathBuf>,
    output_dir: PathBuf,
    fault_mode: FaultMode,
    fault_op: Option<FaultOp>,
    fault_at: usize,
    fault_position: FaultPosition,
    fault_phase: FaultPhase,
    torn_bytes: Option<usize>,
    torn_subset: TornSubsetOpt,
    recovery_fault_op: Option<FaultOp>,
    recovery_fault_at: usize,
    recovery_fault_position: FaultPosition,
    fault_sweep: bool,
    fault_sweep_io: bool,
}

impl Default for CliArgs {
    fn default() -> Self {
        Self {
            start_seed: 1,
            num_seeds: 1,
            steps: 200,
            profile: SimProfile::FullMix,
            mode: StoreMode::Disk,
            journal_mode: SimJournalMode::Delete,
            differential: None,
            swarm: false,
            doublecheck: false,
            check_properties: false,
            shrink: false,
            replay_path: None,
            output_dir: PathBuf::from("target/sim-failures"),
            fault_mode: FaultMode::None,
            fault_op: None,
            fault_at: 1,
            fault_position: FaultPosition::Before,
            fault_phase: FaultPhase::Normal,
            torn_bytes: None,
            torn_subset: TornSubsetOpt::None,
            recovery_fault_op: None,
            recovery_fault_at: 1,
            recovery_fault_position: FaultPosition::Before,
            fault_sweep: false,
            fault_sweep_io: false,
        }
    }
}

fn parse_args() -> Result<Option<CliArgs>, String> {
    let mut parsed = CliArgs::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                print_usage();
                return Ok(None);
            }
            "--seed" => {
                parsed.start_seed = parse_u64_hex_or_dec(&next_arg(&mut args, "--seed")?)?;
            }
            "--seeds" => {
                parsed.num_seeds = parse_usize_arg(&mut args, "--seeds")? as u64;
            }
            "--steps" => parsed.steps = parse_usize_arg(&mut args, "--steps")?,
            "--profile" => parsed.profile = next_arg(&mut args, "--profile")?.parse()?,
            "--mode" => parsed.mode = next_arg(&mut args, "--mode")?.parse()?,
            "--journal-mode" => {
                parsed.journal_mode = next_arg(&mut args, "--journal-mode")?.parse()?;
            }
            "--differential" => parsed.differential = Some(true),
            "--no-differential" => parsed.differential = Some(false),
            "--swarm" => parsed.swarm = true,
            "--doublecheck" => parsed.doublecheck = true,
            "--check-properties" => parsed.check_properties = true,
            "--shrink" => parsed.shrink = true,
            "--replay" => {
                parsed.replay_path = Some(PathBuf::from(next_arg(&mut args, "--replay")?));
            }
            "--output-dir" => {
                parsed.output_dir = PathBuf::from(next_arg(&mut args, "--output-dir")?);
            }
            "--fault-mode" => parsed.fault_mode = next_arg(&mut args, "--fault-mode")?.parse()?,
            "--fault-op" => parsed.fault_op = Some(next_arg(&mut args, "--fault-op")?.parse()?),
            "--fault-at" => parsed.fault_at = parse_usize_arg(&mut args, "--fault-at")?,
            "--fault-position" => {
                parsed.fault_position = next_arg(&mut args, "--fault-position")?.parse()?;
            }
            "--fault-phase" => {
                parsed.fault_phase = next_arg(&mut args, "--fault-phase")?.parse()?;
            }
            "--torn-bytes" => parsed.torn_bytes = Some(parse_usize_arg(&mut args, "--torn-bytes")?),
            "--torn-subset" => {
                let v = next_arg(&mut args, "--torn-subset")?;
                if v.eq_ignore_ascii_case("auto") {
                    parsed.torn_subset = TornSubsetOpt::Auto;
                } else {
                    parsed.torn_subset = TornSubsetOpt::Explicit(parse_u64_hex_or_dec(&v)?);
                }
            }
            "--recovery-fault-op" => {
                parsed.recovery_fault_op =
                    Some(next_arg(&mut args, "--recovery-fault-op")?.parse()?);
            }
            "--recovery-fault-at" => {
                parsed.recovery_fault_at = parse_usize_arg(&mut args, "--recovery-fault-at")?;
            }
            "--recovery-fault-position" => {
                parsed.recovery_fault_position =
                    next_arg(&mut args, "--recovery-fault-position")?.parse()?;
            }
            "--fault-sweep" => parsed.fault_sweep = true,
            "--fault-sweep-io" => parsed.fault_sweep_io = true,
            other => return Err(format!("unknown option '{other}'")),
        }
    }
    if parsed.replay_path.is_none() && parsed.num_seeds == 0 {
        return Err("--seeds must be >= 1".to_owned());
    }
    Ok(Some(parsed))
}

fn next_arg(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn parse_usize_arg(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<usize, String> {
    let raw = next_arg(args, flag)?;
    raw.parse::<usize>()
        .map_err(|e| format!("invalid integer for {flag} '{raw}': {e}"))
}

fn torn_policy_from_args(args: &CliArgs, seed: u64) -> TornWritePolicy {
    if let Some(bytes) = args.torn_bytes {
        TornWritePolicy::DurablePlusTornPrefix { keep_bytes: bytes }
    } else {
        match args.torn_subset {
            TornSubsetOpt::Explicit(mask) => TornWritePolicy::DurablePlusSubset { mask },
            TornSubsetOpt::Auto => {
                let mut rng = SimRng::from_seed(seed ^ 0xA5A5_5A5A);
                TornWritePolicy::DurablePlusSubset {
                    mask: rng.next_u64() | 1,
                }
            }
            TornSubsetOpt::None => TornWritePolicy::DropUnsynced,
        }
    }
}

fn build_explicit_fault_spec(args: &CliArgs, ops: &[SimOp], seed: u64) -> FaultSpec {
    let torn_policy = torn_policy_from_args(args, seed);
    let recovery_spec = args.recovery_fault_op.map(|rop| RecoveryFaultSpec {
        op: rop,
        target_occurrence: args.recovery_fault_at,
        position: args.recovery_fault_position,
        torn_policy,
    });

    if let Some(op) = args.fault_op {
        return FaultSpec {
            mode: args.fault_mode,
            op,
            target_occurrence: args.fault_at,
            position: args.fault_position,
            phase: args.fault_phase,
            torn_policy,
            recovery_spec,
        };
    }

    // Seed-derived fault target from observed boundaries.
    let ps = PageSize::new(4096).expect("4096 valid");
    let boundaries = discover_boundaries(ops, None, ps).unwrap_or_default();
    let mut rng = SimRng::from_seed(seed ^ 0xF00D_F00D);
    if boundaries.is_empty() {
        FaultSpec {
            mode: args.fault_mode,
            op: FaultOp::StoreWritePage,
            target_occurrence: 1,
            position: FaultPosition::Before,
            phase: args.fault_phase,
            torn_policy,
            recovery_spec,
        }
    } else {
        let ev = &boundaries[rng.gen_usize(boundaries.len())];
        let pos = if rng.chance_pct(50) {
            FaultPosition::Before
        } else {
            FaultPosition::After
        };
        FaultSpec {
            mode: args.fault_mode,
            op: ev.op,
            target_occurrence: ev.global_occurrence,
            position: pos,
            phase: args.fault_phase,
            torn_policy,
            recovery_spec,
        }
    }
}

fn save_diff_failure(output_dir: &Path, failure: &SimFailure) {
    if std::fs::create_dir_all(output_dir).is_err() {
        return;
    }
    let stem = format!(
        "fail-seed-{:016x}-{}",
        failure.seed,
        failure.profile.as_str()
    );
    let trace_path = output_dir.join(format!("{stem}.simtrace"));
    let sql_path = output_dir.join(format!("{stem}.sql"));
    let _ = std::fs::write(&trace_path, serialize_trace(&failure.trace));
    let _ = std::fs::write(&sql_path, export_sql_script(&failure.trace));
    eprintln!(
        "Saved failure trace: {} ({} op(s)) and SQL: {}",
        trace_path.display(),
        failure.trace.len(),
        sql_path.display()
    );
}

fn save_fault_failure(output_dir: &Path, seed: u64, profile: SimProfile, failure: &FaultFailure) {
    if std::fs::create_dir_all(output_dir).is_err() {
        return;
    }
    let stem = format!("fault-fail-seed-{seed:016x}-{}", profile.as_str());
    let trace_path = output_dir.join(format!("{stem}.simtrace"));
    let sql_path = output_dir.join(format!("{stem}.sql"));
    let _ = std::fs::write(&trace_path, serialize_trace(&failure.trace));
    let _ = std::fs::write(&sql_path, export_sql_script(&failure.trace));
    eprintln!("FAILURE: {failure}");
    eprintln!(
        "Replay command:\n  sqlite-sim --replay {} --mode disk {}",
        trace_path.display(),
        failure.spec.to_cli_args()
    );
}

fn run_replay_mode(args: &CliArgs, differential: bool) -> ExitCode {
    let replay_path = args.replay_path.as_deref().expect("replay path set");
    let raw = match std::fs::read_to_string(replay_path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error reading {}: {e}", replay_path.display());
            return ExitCode::from(2);
        }
    };
    let ops = match parse_trace(&raw) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("error parsing trace {}: {e}", replay_path.display());
            return ExitCode::from(2);
        }
    };
    let ps = PageSize::new(4096).expect("4096 valid");

    if args.fault_sweep {
        let fault_ops = with_journal_mode_prefix(args.journal_mode, ops);
        return execute_fault_sweep_cmd(args, &fault_ops, ps, differential);
    }
    if args.fault_mode != FaultMode::None {
        let fault_ops = with_journal_mode_prefix(args.journal_mode, ops);
        let spec = build_explicit_fault_spec(args, &fault_ops, args.start_seed);
        let cfg = FaultRunConfig {
            spec,
            step_filter: None,
            page_size: ps,
            external_sqlite_check: differential,
        };
        return match run_fault_scenario(&fault_ops, &cfg) {
            Ok(ok) => {
                println!(
                    "Replay fault OK (committed_post_tx={}, step={})",
                    ok.committed_post_tx, ok.triggered_step
                );
                ExitCode::SUCCESS
            }
            Err(f) => {
                eprintln!("Replay fault FAILED: {f}");
                ExitCode::FAILURE
            }
        };
    }

    let config = SimConfig {
        seeds: vec![0],
        steps: ops.len(),
        profile: args.profile,
        mode: args.mode,
        journal_mode: args.journal_mode,
        differential,
        shrink_on_fail: args.shrink,
        page_size: ps,
        output_dir: args.output_dir.clone(),
        swarm: args.swarm,
        doublecheck: args.doublecheck,
        check_properties: args.check_properties,
    };
    let res = match config.mode {
        StoreMode::Memory => replay_trace(&ops, &config, &mut InMemoryBackend::new()),
        StoreMode::Disk => {
            let dir =
                std::env::temp_dir().join(format!("sqlite-sim-replay-{}", std::process::id()));
            replay_trace(&ops, &config, &mut DiskBackend::new(dir))
        }
    };
    match res {
        Ok(()) => {
            println!("Replay OK ({} ops, differential={differential})", ops.len());
            ExitCode::SUCCESS
        }
        Err(failure) => {
            eprintln!("Replay FAILED: {}", failure.kind);
            ExitCode::FAILURE
        }
    }
}

fn execute_fault_sweep_cmd(
    args: &CliArgs,
    ops: &[SimOp],
    ps: PageSize,
    external_sqlite: bool,
) -> ExitCode {
    let torn = torn_policy_from_args(args, args.start_seed);
    let report = if args.fault_mode == FaultMode::RecoveryCrash {
        let primary = build_explicit_fault_spec(args, ops, args.start_seed);
        run_recovery_sweep(ops, &primary, None, ps, external_sqlite)
    } else {
        run_fault_sweep(ops, None, args.fault_sweep_io, torn, ps, external_sqlite)
    };

    if !report.live_handle_findings.is_empty() {
        println!(
            "Live handle TransientIo observations ({}):",
            report.live_handle_findings.len()
        );
        for lf in report.live_handle_findings.iter().take(5) {
            println!(
                "  - {} #{} ({}): usable={}, note={:?}",
                lf.op,
                lf.occurrence,
                lf.position.as_str(),
                lf.usable,
                lf.note
            );
        }
    }

    if report.failures.is_empty() {
        println!(
            "FAULT SWEEP OK: {} boundary case(s) passed (rolled_back={}, committed={}, external_sqlite={external_sqlite})",
            report.cases_run, report.rolled_back_to_pre, report.committed_to_post
        );
        ExitCode::SUCCESS
    } else {
        eprintln!("FAULT SWEEP FAILED: {} failure(s)", report.failures.len());
        for f in &report.failures {
            let mut f = f.clone();
            if args.shrink {
                let cfg = FaultRunConfig {
                    spec: f.spec.clone(),
                    step_filter: None,
                    page_size: ps,
                    external_sqlite_check: external_sqlite,
                };
                f = shrink_fault_failure(&f, &cfg).failure;
            }
            save_fault_failure(&args.output_dir, args.start_seed, args.profile, &f);
        }
        ExitCode::FAILURE
    }
}

fn with_journal_mode_prefix(journal_mode: SimJournalMode, mut ops: Vec<SimOp>) -> Vec<SimOp> {
    if journal_mode == SimJournalMode::Wal {
        let already_wal = ops.first().is_some_and(|op| {
            matches!(
                op,
                SimOp::ExecSql { sql, .. } if sql.to_ascii_uppercase().contains("JOURNAL_MODE")
            )
        });
        if !already_wal {
            ops.insert(
                0,
                SimOp::ExecSql {
                    sql: "PRAGMA journal_mode = WAL;".to_owned(),
                    policy: ParityPolicy::Strict,
                },
            );
        }
    }
    ops
}

fn run_fault_campaign(args: &CliArgs, ps: PageSize, external_sqlite: bool) -> ExitCode {
    if args.fault_sweep {
        let ops = with_journal_mode_prefix(
            args.journal_mode,
            generate_trace(args.start_seed, args.profile, StoreMode::Disk, args.steps),
        );
        return execute_fault_sweep_cmd(args, &ops, ps, external_sqlite);
    }

    let mut total_cases = 0_usize;
    let mut rolled_back = 0_usize;
    let mut committed = 0_usize;
    let mut live_notes = 0_usize;

    for offset in 0..args.num_seeds {
        let seed = args.start_seed.wrapping_add(offset);
        let ops = with_journal_mode_prefix(
            args.journal_mode,
            generate_trace(seed, args.profile, StoreMode::Disk, args.steps),
        );
        let spec = build_explicit_fault_spec(args, &ops, seed);
        let cfg = FaultRunConfig {
            spec,
            step_filter: None,
            page_size: ps,
            external_sqlite_check: external_sqlite,
        };
        total_cases += 1;
        match run_fault_scenario(&ops, &cfg) {
            Ok(ok) => {
                if ok.committed_post_tx {
                    committed += 1;
                } else {
                    rolled_back += 1;
                }
                if ok.live_finding.as_ref().is_some_and(|lf| !lf.usable) {
                    live_notes += 1;
                }
            }
            Err(f) => {
                let final_fail = if args.shrink {
                    shrink_fault_failure(&f, &cfg).failure
                } else {
                    *f
                };
                save_fault_failure(&args.output_dir, seed, args.profile, &final_fail);
                return ExitCode::FAILURE;
            }
        }
    }

    println!(
        "FAULT CAMPAIGN OK: {total_cases} seed(s), mode={}, profile={}, rolled_back={rolled_back}, committed={committed}, live_unusable_notes={live_notes}",
        args.fault_mode.as_str(),
        args.profile.as_str()
    );
    ExitCode::SUCCESS
}

fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(Some(a)) => a,
        Ok(None) => return ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::from(2);
        }
    };

    let oracle_bin = resolve_sqlite3_bin();
    let oracle_available = oracle_bin.is_file();
    let differential = match args.differential {
        Some(true) => {
            if !oracle_available {
                eprintln!(
                    "error: --differential requested, but sqlite3 binary not found (checked {})",
                    oracle_bin.display()
                );
                return ExitCode::from(2);
            }
            true
        }
        Some(false) => false,
        None => oracle_available,
    };

    if args.replay_path.is_some() {
        return run_replay_mode(&args, differential);
    }

    let ps = PageSize::new(4096).expect("4096 is valid page size");
    if args.fault_sweep || args.fault_mode != FaultMode::None {
        return run_fault_campaign(&args, ps, differential);
    }

    let seeds: Vec<u64> = (0..args.num_seeds)
        .map(|i| args.start_seed.wrapping_add(i))
        .collect();
    let config = SimConfig {
        seeds,
        steps: args.steps,
        profile: args.profile,
        mode: args.mode,
        journal_mode: args.journal_mode,
        differential,
        shrink_on_fail: args.shrink,
        page_size: ps,
        output_dir: args.output_dir.clone(),
        swarm: args.swarm,
        doublecheck: args.doublecheck,
        check_properties: args.check_properties,
    };

    let report = run_simulation(&config);
    if report.is_clean() {
        println!(
            "OK: {} seed(s), {} steps/seed, profile={}, mode={}, differential={differential}",
            report.seeds_run,
            config.steps,
            config.profile.as_str(),
            config.mode.as_str()
        );
        ExitCode::SUCCESS
    } else {
        eprintln!(
            "FAILED: {}/{} seed(s) failed (profile={}, mode={}, differential={differential})",
            report.failures.len(),
            report.seeds_run,
            config.profile.as_str(),
            config.mode.as_str()
        );
        for f in &report.failures {
            eprintln!(
                "\n[seed=0x{:x} step={} profile={}] {}",
                f.seed,
                f.step,
                f.profile.as_str(),
                f.kind
            );
            save_diff_failure(&config.output_dir, f);
        }
        ExitCode::FAILURE
    }
}
