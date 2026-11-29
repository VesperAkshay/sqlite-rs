//! CLI entry point for deterministic simulation campaigns and trace replay.
#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use sqlite_sim::backend::{DiskBackend, InMemoryBackend};
use sqlite_sim::op::{SimProfile, StoreMode, export_sql_script, parse_trace, serialize_trace};
use sqlite_sim::oracle::resolve_sqlite3_bin;
use sqlite_sim::runner::{SimConfig, SimFailure, replay_trace, run_simulation};
use sqlite_storage::PageSize;

fn print_usage() {
    println!(
        "Usage: sqlite-sim [OPTIONS]\n\
         \n\
         Options:\n\
         \x20 --seed <u64|0xHEX>     Starting seed (default: 0x1)\n\
         \x20 --seeds <N>            Number of consecutive seeds to run (default: 1)\n\
         \x20 --steps <N>            Steps per seed trace (default: 200)\n\
         \x20 --profile <name>       dml-heavy|ddl-churn|prepared-and-schema|full-mix (default: full-mix)\n\
         \x20 --mode <name>          memory|disk (default: disk)\n\
         \x20 --differential         Require SQLite 3.55.0 differential oracle\n\
         \x20 --no-differential      Disable differential oracle\n\
         \x20 --shrink               Minimize failing traces via delta-debugging\n\
         \x20 --replay <path>        Replay a serialized .simtrace file\n\
         \x20 --output-dir <dir>     Directory for failure artifacts (default: target/sim-failures)\n\
         \x20 -h, --help             Print this help message"
    );
}

fn parse_seed(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u64::from_str_radix(hex, 16).map_err(|e| format!("invalid hex seed '{raw}': {e}"))
    } else {
        trimmed
            .parse::<u64>()
            .map_err(|e| format!("invalid decimal seed '{raw}': {e}"))
    }
}

struct CliArgs {
    start_seed: u64,
    num_seeds: u64,
    steps: usize,
    profile: SimProfile,
    mode: StoreMode,
    differential: Option<bool>,
    shrink: bool,
    replay_path: Option<PathBuf>,
    output_dir: PathBuf,
}

fn parse_args() -> Result<Option<CliArgs>, String> {
    let mut parsed = CliArgs {
        start_seed: 1,
        num_seeds: 1,
        steps: 200,
        profile: SimProfile::FullMix,
        mode: StoreMode::Disk,
        differential: None,
        shrink: false,
        replay_path: None,
        output_dir: PathBuf::from("target/sim-failures"),
    };

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                print_usage();
                return Ok(None);
            }
            "--seed" => {
                let v = args.next().ok_or("--seed requires a value")?;
                parsed.start_seed = parse_seed(&v)?;
            }
            "--seeds" => {
                let v = args.next().ok_or("--seeds requires a count")?;
                parsed.num_seeds = v
                    .parse::<u64>()
                    .map_err(|e| format!("invalid --seeds value '{v}': {e}"))?;
            }
            "--steps" => {
                let v = args.next().ok_or("--steps requires a count")?;
                parsed.steps = v
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --steps value '{v}': {e}"))?;
            }
            "--profile" => {
                let v = args.next().ok_or("--profile requires a value")?;
                parsed.profile = v.parse::<SimProfile>()?;
            }
            "--mode" => {
                let v = args.next().ok_or("--mode requires a value")?;
                parsed.mode = v.parse::<StoreMode>()?;
            }
            "--differential" => parsed.differential = Some(true),
            "--no-differential" => parsed.differential = Some(false),
            "--shrink" => parsed.shrink = true,
            "--replay" => {
                let v = args.next().ok_or("--replay requires a file path")?;
                parsed.replay_path = Some(PathBuf::from(v));
            }
            "--output-dir" => {
                let v = args
                    .next()
                    .ok_or("--output-dir requires a directory path")?;
                parsed.output_dir = PathBuf::from(v);
            }
            other => return Err(format!("unknown option '{other}'")),
        }
    }
    Ok(Some(parsed))
}

fn save_failure_artifacts(output_dir: &std::path::Path, failure: &SimFailure) {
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

fn run_replay_file(
    replay_path: &std::path::Path,
    profile: SimProfile,
    mode: StoreMode,
    differential: bool,
    shrink: bool,
    output_dir: PathBuf,
) -> ExitCode {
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
    let config = SimConfig {
        seeds: vec![0],
        steps: ops.len(),
        profile,
        mode,
        differential,
        shrink_on_fail: shrink,
        page_size: PageSize::new(4096).expect("4096 is valid page size"),
        output_dir,
    };
    let res = match config.mode {
        StoreMode::Memory => {
            let mut backend = InMemoryBackend::new();
            replay_trace(&ops, &config, &mut backend)
        }
        StoreMode::Disk => {
            let dir =
                std::env::temp_dir().join(format!("sqlite-sim-replay-{}", std::process::id()));
            let mut backend = DiskBackend::new(dir);
            replay_trace(&ops, &config, &mut backend)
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

    if let Some(replay_path) = &args.replay_path {
        return run_replay_file(
            replay_path,
            args.profile,
            args.mode,
            differential,
            args.shrink,
            args.output_dir,
        );
    }

    let seeds: Vec<u64> = (0..args.num_seeds)
        .map(|i| args.start_seed.wrapping_add(i))
        .collect();
    let config = SimConfig {
        seeds,
        steps: args.steps,
        profile: args.profile,
        mode: args.mode,
        differential,
        shrink_on_fail: args.shrink,
        page_size: PageSize::new(4096).expect("4096 is valid page size"),
        output_dir: args.output_dir.clone(),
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
            save_failure_artifacts(&config.output_dir, f);
        }
        ExitCode::FAILURE
    }
}
