//! Core simulation runner: trace replay, differential oracle comparison,
//! periodic integrity checks, and per-failure reporting.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use sqlite_core::{
    Database, EngineError, ExecutionResult, JournalStore, PreparedStatement, QueryResult,
    TransactionSession, Value,
};
use sqlite_storage::{LockableStore, PageSize, WritablePageStore};

use crate::backend::{DiskBackend, InMemoryBackend, SimBackend};
use crate::op::{ParityPolicy, PreparedBinding, SimJournalMode, SimOp, SimProfile, StoreMode};
use crate::oracle::{OracleOutcome, OracleStep, SqliteOracle, check_external_sqlite_integrity};
use crate::snapshot::{rows_equal, sorted_rows};

/// How often (every N commits) to run `PRAGMA integrity_check` during a run.
const INTEGRITY_CHECK_INTERVAL: usize = 25;

static NEXT_TEMP_ID: AtomicUsize = AtomicUsize::new(1);

/// Classification of a simulation failure.
#[derive(Debug, Clone)]
pub enum FailureKind {
    /// Mismatch between `sqlite-rs` result and SQLite 3.55.0 oracle.
    ResultMismatch {
        /// Step index where the mismatch occurred.
        step: usize,
        /// SQL executed at that step.
        sql: String,
        /// `sqlite-rs` outcome summary.
        rs_summary: String,
        /// SQLite oracle outcome summary.
        oracle_summary: String,
    },
    /// `sqlite-rs` panicked — caught via `catch_unwind`.
    PanicCaught(String),
    /// `PRAGMA integrity_check` or post-`VACUUM` check failed.
    IntegrityFailed(String),
    /// Backend or oracle subprocess setup/framing failed unexpectedly.
    OracleError(String),
}

impl FailureKind {
    /// Returns a short variant tag for matching in shrinker comparisons.
    #[must_use]
    pub const fn variant_name(&self) -> &'static str {
        match self {
            Self::ResultMismatch { .. } => "ResultMismatch",
            Self::PanicCaught(_) => "PanicCaught",
            Self::IntegrityFailed(_) => "IntegrityFailed",
            Self::OracleError(_) => "OracleError",
        }
    }
}

impl std::fmt::Display for FailureKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ResultMismatch {
                step,
                sql,
                rs_summary,
                oracle_summary,
            } => write!(
                f,
                "ResultMismatch at step {step}: {sql:?}\n  rs:     {rs_summary}\n  oracle: {oracle_summary}"
            ),
            Self::PanicCaught(msg) => write!(f, "PanicCaught: {msg}"),
            Self::IntegrityFailed(msg) => write!(f, "IntegrityFailed: {msg}"),
            Self::OracleError(msg) => write!(f, "OracleError: {msg}"),
        }
    }
}

/// A single identified simulation failure.
#[derive(Debug, Clone)]
pub struct SimFailure {
    /// Seed that produced this failure.
    pub seed: u64,
    /// Workload profile used.
    pub profile: SimProfile,
    /// Step index where the failure occurred.
    pub step: usize,
    /// Failure classification.
    pub kind: FailureKind,
    /// Failing trace (minimized when `shrink_on_fail` is enabled).
    pub trace: Vec<SimOp>,
}

/// Aggregated report for a [`run_simulation`] call.
#[derive(Debug, Default)]
pub struct SimReport {
    /// Total number of seeds exercised.
    pub seeds_run: usize,
    /// All identified failures (at most one per seed).
    pub failures: Vec<SimFailure>,
}

impl SimReport {
    /// Returns `true` when no failures were detected.
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.failures.is_empty()
    }
}

/// Configuration for a simulation run.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)]
pub struct SimConfig {
    /// Seeds to run. Each produces a deterministic trace.
    pub seeds: Vec<u64>,
    /// Steps per seed trace.
    pub steps: usize,
    /// Workload shape profile.
    pub profile: SimProfile,
    /// Backing store mode.
    pub mode: StoreMode,
    /// Journal mode for disk-backed runs (`DELETE` or `WAL`).
    pub journal_mode: SimJournalMode,
    /// Enable SQLite 3.55.0 differential oracle.
    pub differential: bool,
    /// Run the trace shrinker when a failure is detected.
    pub shrink_on_fail: bool,
    /// Database page size for simulation runs.
    pub page_size: PageSize,
    /// Directory for dumping `.simtrace` / `.sql` failure artifacts.
    pub output_dir: PathBuf,
    /// Enable per-seed `--swarm` feature masking, weight scaling, and budget randomization.
    pub swarm: bool,
    /// Re-run each seed from scratch and assert step-by-step & final-state determinism.
    pub doublecheck: bool,
    /// Run embedded spill-equivalence and optimizer-equivalence properties.
    pub check_properties: bool,
}

impl SimConfig {
    /// Constructs a fast default config (memory mode, `FullMix`, 200 steps, no differential).
    ///
    /// # Panics
    /// Cannot panic: `4096` is always a valid [`PageSize`].
    #[must_use]
    pub fn default_fast() -> Self {
        Self {
            seeds: vec![0x1, 0x2, 0x3],
            steps: 200,
            profile: SimProfile::FullMix,
            mode: StoreMode::Memory,
            journal_mode: SimJournalMode::Delete,
            differential: false,
            shrink_on_fail: false,
            page_size: PageSize::new(4096).expect("4096 is valid page size"),
            output_dir: PathBuf::from("target/sim-failures"),
            swarm: false,
            doublecheck: false,
            check_properties: false,
        }
    }
}

struct TempWorkspace {
    root: PathBuf,
}

impl TempWorkspace {
    fn new(tag: &str) -> Self {
        let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let root =
            std::env::temp_dir().join(format!("sqlite-sim-{}-{}-{id}", std::process::id(), tag));
        Self { root }
    }
}

impl Drop for TempWorkspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[derive(Debug, Clone)]
pub(crate) enum RsOutcome {
    Ok(Vec<Vec<Value>>),
    Err(String),
}

struct RecordedStep {
    step_idx: usize,
    sql_display: String,
    policy: ParityPolicy,
    rs_outcome: RsOutcome,
    oracle_step_id: Option<usize>,
}

struct ReplayContext {
    step_idx: usize,
    next_oracle_id: usize,
    commits: usize,
    oracle: SqliteOracle,
    oracle_steps: Vec<OracleStep>,
    recorded: Vec<RecordedStep>,
    verified_offset: usize,
}

impl ReplayContext {
    fn new(
        oracle_db: Option<PathBuf>,
        script_dir: PathBuf,
        journal_mode: SimJournalMode,
        auto_vacuum: sqlite_types::AutoVacuumMode,
    ) -> Self {
        Self {
            step_idx: 0,
            next_oracle_id: 1,
            commits: 0,
            oracle: SqliteOracle::new_with_journal_mode(oracle_db, script_dir, journal_mode)
                .with_auto_vacuum(auto_vacuum),
            oracle_steps: Vec::new(),
            recorded: Vec::new(),
            verified_offset: 0,
        }
    }

    fn alloc_oracle_id(&mut self) -> usize {
        let id = self.next_oracle_id;
        self.next_oracle_id += 1;
        id
    }

    fn push_raw_oracle(&mut self, sql: &str, expects_rows: bool) -> usize {
        let id = self.alloc_oracle_id();
        self.oracle_steps.push(OracleStep {
            id,
            sql: sql.to_owned(),
            expects_rows,
        });
        id
    }
}

type SimResult<T = ()> = Result<T, Box<SimFailure>>;
type PreparedSlots = BTreeMap<usize, (PreparedStatement, bool)>;

enum ExecTarget<'a, 'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    Db(&'a mut Database<S, J>),
    Tx(&'a mut TransactionSession<'tx, S, J>),
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> ExecTarget<'_, '_, S, J> {
    fn execute(&mut self, sql: &str) -> Result<Vec<ExecutionResult>, EngineError> {
        match self {
            Self::Db(db) => db.execute(sql),
            Self::Tx(tx) => tx.execute(sql),
        }
    }

    fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, EngineError> {
        match self {
            Self::Db(db) => db.prepare(sql),
            Self::Tx(tx) => tx.prepare(sql),
        }
    }

    fn execute_prepared(
        &mut self,
        stmt: &mut PreparedStatement,
    ) -> Result<ExecutionResult, EngineError> {
        match self {
            Self::Db(db) => db.execute_prepared(stmt),
            Self::Tx(tx) => tx.execute_prepared(stmt),
        }
    }

    fn query_prepared(&mut self, stmt: &mut PreparedStatement) -> Result<QueryResult, EngineError> {
        match self {
            Self::Db(db) => db.query_prepared(stmt),
            Self::Tx(tx) => tx.query_prepared(stmt),
        }
    }
}

fn boxed_fail(
    seed: u64,
    profile: SimProfile,
    step: usize,
    kind: FailureKind,
    trace: &[SimOp],
) -> Box<SimFailure> {
    Box::new(SimFailure {
        seed,
        profile,
        step,
        kind,
        trace: trace.to_vec(),
    })
}

/// Runs all seeds configured in `config` and returns the aggregated [`SimReport`].
#[must_use]
pub fn run_simulation(config: &SimConfig) -> SimReport {
    let mut report = SimReport::default();
    for &seed in &config.seeds {
        report.seeds_run += 1;
        let swarm_cfg = config
            .swarm
            .then(|| crate::swarm::SwarmConfig::from_seed(seed));
        let trace = crate::generator::generate_trace_with_swarm(
            seed,
            config.profile,
            config.mode,
            config.steps,
            swarm_cfg.as_ref(),
        );
        let result =
            run_single_trace_summary(&trace, config, seed).and_then(|(steps_a, dump_a)| {
                if config.doublecheck {
                    let (steps_b, dump_b) = run_single_trace_summary(&trace, config, seed)?;
                    crate::properties::verify_doublecheck_determinism(
                        seed, &steps_a, &steps_b, &dump_a, &dump_b,
                    )
                    .map_err(|msg| {
                        boxed_fail(
                            seed,
                            config.profile,
                            0,
                            FailureKind::IntegrityFailed(format!("doublecheck failed: {msg}")),
                            &trace,
                        )
                    })?;
                }
                Ok(())
            });
        if let Err(failure) = result {
            let mut failure = *failure;
            if let Some(ref sc) = swarm_cfg {
                failure.kind = match failure.kind {
                    FailureKind::IntegrityFailed(m) => {
                        FailureKind::IntegrityFailed(format!("{m} [{sc}]"))
                    }
                    FailureKind::PanicCaught(m) => FailureKind::PanicCaught(format!("{m} [{sc}]")),
                    FailureKind::OracleError(m) => FailureKind::OracleError(format!("{m} [{sc}]")),
                    other @ FailureKind::ResultMismatch { .. } => other,
                };
            }
            if config.shrink_on_fail {
                let shrunk = crate::shrink::shrink_failing_trace(&trace, config, &failure.kind);
                report.failures.push(SimFailure {
                    trace: shrunk.minimized,
                    ..failure
                });
            } else {
                report.failures.push(failure);
            }
        }
    }
    report
}

/// Replays an arbitrary `ops` trace according to `config` using an isolated backend.
///
/// # Errors
/// Returns the first [`SimFailure`] encountered during replay or differential comparison.
pub fn replay_trace<B: SimBackend>(
    ops: &[SimOp],
    config: &SimConfig,
    backend: &mut B,
) -> SimResult {
    replay_trace_with_seed(ops, config, backend, 0)
}

fn run_single_trace_summary(
    ops: &[SimOp],
    config: &SimConfig,
    seed: u64,
) -> SimResult<(Vec<crate::properties::DoublecheckStepTrace>, Vec<String>)> {
    let ws = TempWorkspace::new(&format!("run-{seed:016x}"));
    match config.mode {
        StoreMode::Memory => {
            let mut backend = InMemoryBackend::new();
            replay_trace_with_seed_in(ops, config, &mut backend, seed, &ws)
        }
        StoreMode::Disk => {
            let mut backend = DiskBackend::new(ws.root.join("rs"));
            replay_trace_with_seed_in(ops, config, &mut backend, seed, &ws)
        }
    }
}

fn replay_trace_with_seed<B: SimBackend>(
    ops: &[SimOp],
    config: &SimConfig,
    backend: &mut B,
    seed: u64,
) -> SimResult {
    let ws = TempWorkspace::new(&format!("replay-{seed:016x}"));
    replay_trace_with_seed_in(ops, config, backend, seed, &ws).map(|_| ())
}

fn replay_trace_with_seed_in<B: SimBackend>(
    ops: &[SimOp],
    config: &SimConfig,
    backend: &mut B,
    seed: u64,
    ws: &TempWorkspace,
) -> SimResult<(Vec<crate::properties::DoublecheckStepTrace>, Vec<String>)> {
    let oracle_db = if backend.is_in_memory() {
        None
    } else {
        let oracle_dir = ws.root.join("oracle");
        let _ = std::fs::create_dir_all(&oracle_dir);
        Some(oracle_dir.join("oracle.db"))
    };
    let script_dir = ws.root.join("scripts");
    let current_step = AtomicUsize::new(0);

    let unwind_res = catch_unwind(AssertUnwindSafe(|| {
        replay_trace_inner(
            ops,
            config,
            backend,
            seed,
            oracle_db,
            script_dir,
            &current_step,
        )
    }));

    match unwind_res {
        Ok(res) => res,
        Err(payload) => {
            let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                (*s).to_owned()
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.clone()
            } else {
                "unknown panic payload".to_owned()
            };
            Err(boxed_fail(
                seed,
                config.profile,
                current_step.load(Ordering::Relaxed),
                FailureKind::PanicCaught(msg),
                ops,
            ))
        }
    }
}

#[allow(clippy::too_many_lines)]
fn replay_trace_inner<B: SimBackend>(
    ops: &[SimOp],
    config: &SimConfig,
    backend: &mut B,
    seed: u64,
    oracle_db: Option<PathBuf>,
    script_dir: PathBuf,
    panic_step: &AtomicUsize,
) -> SimResult<(Vec<crate::properties::DoublecheckStepTrace>, Vec<String>)> {
    let mut db = backend.open_initial(config.page_size).map_err(|e| {
        boxed_fail(
            seed,
            config.profile,
            0,
            FailureKind::OracleError(format!("backend open_initial failed: {e}")),
            ops,
        )
    })?;

    let swarm_cfg = config
        .swarm
        .then(|| crate::swarm::SwarmConfig::from_seed(seed));
    let auto_vacuum = if !backend.is_in_memory()
        && let Some(ref cfg) = swarm_cfg
    {
        cfg.budgets.auto_vacuum
    } else {
        sqlite_types::AutoVacuumMode::None
    };
    if !backend.is_in_memory() {
        let av_sql = match auto_vacuum {
            sqlite_types::AutoVacuumMode::None => None,
            sqlite_types::AutoVacuumMode::Full => Some("PRAGMA auto_vacuum = FULL;"),
            sqlite_types::AutoVacuumMode::Incremental => Some("PRAGMA auto_vacuum = INCREMENTAL;"),
        };
        if let Some(sql) = av_sql {
            db.execute(sql).map_err(|e| {
                boxed_fail(
                    seed,
                    config.profile,
                    0,
                    FailureKind::OracleError(format!("{sql} failed: {e}")),
                    ops,
                )
            })?;
        }
    }

    if !backend.is_in_memory() && config.journal_mode == SimJournalMode::Wal {
        db.execute("PRAGMA journal_mode = WAL;").map_err(|e| {
            boxed_fail(
                seed,
                config.profile,
                0,
                FailureKind::OracleError(format!("PRAGMA journal_mode = WAL failed: {e}")),
                ops,
            )
        })?;
    }

    if let Some(ref cfg) = swarm_cfg {
        db.set_max_operator_memory(cfg.budgets.max_operator_memory);
        db.set_max_dirty_pages(cfg.budgets.max_dirty_pages);
        db.set_temp_store(cfg.budgets.temp_store);
    }

    let mut slots: PreparedSlots = BTreeMap::new();
    let mut ctx = ReplayContext::new(oracle_db, script_dir, config.journal_mode, auto_vacuum);

    let mut i = 0_usize;
    while i < ops.len() {
        panic_step.store(ctx.step_idx, Ordering::Relaxed);
        backend.on_step(ctx.step_idx, &ops[i]);
        i = dispatch_top_op(
            ops, i, config, backend, &mut db, &mut slots, &mut ctx, seed, panic_step,
        )?;
    }

    let mut final_dump = Vec::new();
    let mut prop_queries: Vec<(String, bool)> = Vec::new();
    if (config.doublecheck || config.check_properties)
        && let Ok(res) = db.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name;",
        )
        && let Some(ExecutionResult::Query(q)) = res.into_iter().next()
    {
        for r in &q.rows {
            final_dump.push(format!("{r:?}"));
            if config.check_properties
                && let Some(Value::Text(t)) = r.first()
                && t == "table"
                && let Some(Value::Text(tname)) = r.get(1)
            {
                prop_queries.push((format!("SELECT * FROM {tname} ORDER BY 1;"), true));
            }
        }
    }

    drop(slots);
    drop(db);

    verify_recorded_outcomes(config, &mut ctx, seed, ops)?;
    if config.differential {
        verify_external_disk_integrity(backend, config.profile, &ctx, seed, ops)?;
    }

    if config.check_properties
        && !backend.is_in_memory()
        && !prop_queries.is_empty()
        && let Some(disk_path) = backend.disk_path()
    {
        let query_refs: Vec<(&str, bool)> = prop_queries
            .iter()
            .take(3)
            .map(|(s, o)| (s.as_str(), *o))
            .collect();
        crate::properties::verify_spill_equivalence(disk_path, config.journal_mode, &query_refs)
            .map_err(|msg| {
                boxed_fail(
                    seed,
                    config.profile,
                    ctx.step_idx,
                    FailureKind::IntegrityFailed(format!("spill property failed: {msg}")),
                    ops,
                )
            })?;
    }

    let step_traces = ctx
        .recorded
        .into_iter()
        .map(|rec| crate::properties::DoublecheckStepTrace {
            step: rec.step_idx,
            outcome: match rec.rs_outcome {
                RsOutcome::Ok(rows) => format!("Ok({})", rows.len()),
                RsOutcome::Err(e) => format!("Err({e})"),
            },
        })
        .collect();
    Ok((step_traces, final_dump))
}

#[allow(clippy::too_many_arguments)]
fn dispatch_top_op<B: SimBackend>(
    ops: &[SimOp],
    idx: usize,
    config: &SimConfig,
    backend: &mut B,
    db: &mut Database<B::Store, B::Journal>,
    slots: &mut PreparedSlots,
    ctx: &mut ReplayContext,
    seed: u64,
    panic_step: &AtomicUsize,
) -> SimResult<usize> {
    match &ops[idx] {
        SimOp::Begin => {
            let close_idx = find_tx_close(ops, idx + 1);
            let end_slice = close_idx.unwrap_or(ops.len());
            execute_explicit_tx(
                &ops[idx + 1..end_slice],
                close_idx.map(|c| &ops[c]),
                config,
                backend,
                db,
                slots,
                ctx,
                seed,
                ops,
                panic_step,
            )?;
            maybe_run_periodic_integrity(config, db, ctx, seed, ops)?;
            Ok(close_idx.map_or(ops.len(), |c| c + 1))
        }
        SimOp::WithTransactionBatch {
            ops: inner,
            abort_intentionally,
        } => {
            execute_with_tx_batch(
                inner,
                *abort_intentionally,
                config,
                backend,
                db,
                slots,
                ctx,
                seed,
                ops,
            )?;
            maybe_run_periodic_integrity(config, db, ctx, seed, ops)?;
            Ok(idx + 1)
        }
        SimOp::ReopenMainHandle => {
            if config.differential && !backend.is_in_memory() {
                verify_recorded_outcomes(config, ctx, seed, ops)?;
            }
            let reopened = backend.reopen().map_err(|e| {
                boxed_fail(
                    seed,
                    config.profile,
                    ctx.step_idx,
                    FailureKind::OracleError(format!("reopen failed: {e}")),
                    ops,
                )
            })?;
            *db = reopened;
            slots.clear();
            ctx.step_idx += 1;
            Ok(idx + 1)
        }
        SimOp::PeerHandleRead { sql, policy } => {
            run_peer_read(sql, *policy, config, backend, ctx, seed, ops)?;
            Ok(idx + 1)
        }
        op => {
            let mut target = ExecTarget::Db(db);
            execute_single_target_op(op, &mut target, slots, ctx, config, seed, ops)?;
            ctx.step_idx += 1;
            Ok(idx + 1)
        }
    }
}

fn run_peer_read<B: SimBackend>(
    sql: &str,
    policy: ParityPolicy,
    config: &SimConfig,
    backend: &mut B,
    ctx: &mut ReplayContext,
    seed: u64,
    ops: &[SimOp],
) -> SimResult {
    let peer_res = backend.open_peer().map_err(|e| {
        boxed_fail(
            seed,
            config.profile,
            ctx.step_idx,
            FailureKind::OracleError(format!("open_peer failed: {e}")),
            ops,
        )
    })?;
    if let Some(mut peer) = peer_res {
        let rs_outcome = extract_exec_rows(peer.execute(sql));
        let oracle_step_id = if config.differential && policy != ParityPolicy::RsOnlyErr {
            Some(ctx.push_raw_oracle(sql, true))
        } else {
            None
        };
        ctx.recorded.push(RecordedStep {
            step_idx: ctx.step_idx,
            sql_display: sql.to_owned(),
            policy,
            rs_outcome,
            oracle_step_id,
        });
    }
    ctx.step_idx += 1;
    Ok(())
}

fn verify_recorded_outcomes(
    config: &SimConfig,
    ctx: &mut ReplayContext,
    seed: u64,
    ops: &[SimOp],
) -> SimResult {
    if !config.differential {
        for rec in &ctx.recorded[ctx.verified_offset..] {
            validate_rs_only(
                &rec.rs_outcome,
                rec.policy,
                rec.step_idx,
                &rec.sql_display,
                config.profile,
                seed,
                ops,
            )?;
        }
        ctx.verified_offset = ctx.recorded.len();
        return Ok(());
    }

    let outcomes = ctx
        .oracle
        .run_epoch(&ctx.oracle_steps)
        .map_err(|e| boxed_fail(seed, config.profile, 0, FailureKind::OracleError(e), ops))?;

    for rec in &ctx.recorded[ctx.verified_offset..] {
        if let Some(oracle_id) = rec.oracle_step_id {
            let Some(oracle_outcome) = outcomes.get(&oracle_id) else {
                return Err(boxed_fail(
                    seed,
                    config.profile,
                    rec.step_idx,
                    FailureKind::OracleError(format!(
                        "missing oracle outcome for step {} ({})",
                        rec.step_idx, rec.sql_display
                    )),
                    ops,
                ));
            };
            compare_outcomes(
                &rec.rs_outcome,
                oracle_outcome,
                rec.policy,
                rec.step_idx,
                &rec.sql_display,
                config.profile,
                seed,
                ops,
            )?;
        } else {
            validate_rs_only(
                &rec.rs_outcome,
                rec.policy,
                rec.step_idx,
                &rec.sql_display,
                config.profile,
                seed,
                ops,
            )?;
        }
    }
    ctx.oracle_steps.clear();
    ctx.verified_offset = ctx.recorded.len();
    Ok(())
}

fn verify_external_disk_integrity<B: SimBackend>(
    backend: &B,
    profile: SimProfile,
    ctx: &ReplayContext,
    seed: u64,
    ops: &[SimOp],
) -> SimResult {
    if !backend.is_in_memory()
        && let Some(disk_path) = backend.disk_path()
        && disk_path.exists()
        && let Err(msg) = check_external_sqlite_integrity(disk_path)
    {
        return Err(boxed_fail(
            seed,
            profile,
            ctx.step_idx,
            FailureKind::IntegrityFailed(msg),
            ops,
        ));
    }
    Ok(())
}

pub(crate) fn find_tx_close(ops: &[SimOp], start: usize) -> Option<usize> {
    for (offset, op) in ops[start..].iter().enumerate() {
        match op {
            SimOp::Commit | SimOp::Rollback => return Some(start + offset),
            SimOp::ReopenMainHandle => return None,
            _ => {}
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn execute_explicit_tx<B: SimBackend>(
    inner: &[SimOp],
    closer: Option<&SimOp>,
    config: &SimConfig,
    backend: &mut B,
    db: &mut Database<B::Store, B::Journal>,
    slots: &mut PreparedSlots,
    ctx: &mut ReplayContext,
    seed: u64,
    full_trace: &[SimOp],
    panic_step: &AtomicUsize,
) -> SimResult {
    if config.differential {
        let begin_oid = ctx.push_raw_oracle("BEGIN;", false);
        ctx.recorded.push(RecordedStep {
            step_idx: ctx.step_idx,
            sql_display: "BEGIN;".to_owned(),
            policy: ParityPolicy::Strict,
            rs_outcome: RsOutcome::Ok(Vec::new()),
            oracle_step_id: Some(begin_oid),
        });
    }
    ctx.step_idx += 1;

    let mut inner_failure: Option<Box<SimFailure>> = None;

    let tx_res = db.with_transaction(|session| {
        let mut target = ExecTarget::Tx(session);
        for op in inner {
            panic_step.store(ctx.step_idx, Ordering::Relaxed);
            backend.on_step(ctx.step_idx, op);
            if let Err(f) =
                execute_single_target_op(op, &mut target, slots, ctx, config, seed, full_trace)
            {
                inner_failure = Some(f);
                return Err(EngineError::Execution("sim inner failure".to_owned()));
            }
            ctx.step_idx += 1;
        }
        close_explicit_tx(&mut target, closer, config.differential, ctx)
    });

    if let Some(f) = inner_failure {
        return Err(f);
    }
    if closer.is_some()
        && let Err(err) = tx_res
    {
        return Err(boxed_fail(
            seed,
            config.profile,
            ctx.step_idx.saturating_sub(1),
            FailureKind::IntegrityFailed(format!("transaction block failed: {err}")),
            full_trace,
        ));
    }
    Ok(())
}

fn close_explicit_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
    target: &mut ExecTarget<'_, '_, S, J>,
    closer: Option<&SimOp>,
    differential: bool,
    ctx: &mut ReplayContext,
) -> Result<(), EngineError> {
    match closer {
        Some(SimOp::Commit) => {
            let rs_outcome = extract_exec_rows(target.execute("COMMIT;"));
            let oid = if differential {
                Some(ctx.push_raw_oracle("COMMIT;", false))
            } else {
                None
            };
            ctx.recorded.push(RecordedStep {
                step_idx: ctx.step_idx,
                sql_display: "COMMIT;".to_owned(),
                policy: ParityPolicy::Strict,
                rs_outcome,
                oracle_step_id: oid,
            });
            ctx.commits += 1;
            ctx.step_idx += 1;
            Ok(())
        }
        Some(SimOp::Rollback) => {
            let rs_outcome = extract_exec_rows(target.execute("ROLLBACK;"));
            let oid = if differential {
                Some(ctx.push_raw_oracle("ROLLBACK;", false))
            } else {
                None
            };
            ctx.recorded.push(RecordedStep {
                step_idx: ctx.step_idx,
                sql_display: "ROLLBACK;".to_owned(),
                policy: ParityPolicy::Strict,
                rs_outcome,
                oracle_step_id: oid,
            });
            ctx.step_idx += 1;
            Ok(())
        }
        _ => Err(EngineError::Execution("unterminated sim tx".to_owned())),
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_with_tx_batch<B: SimBackend>(
    inner: &[SimOp],
    abort_intentionally: bool,
    config: &SimConfig,
    backend: &mut B,
    db: &mut Database<B::Store, B::Journal>,
    slots: &mut PreparedSlots,
    ctx: &mut ReplayContext,
    seed: u64,
    full_trace: &[SimOp],
) -> SimResult {
    if config.differential {
        let oid = ctx.push_raw_oracle("BEGIN;", false);
        ctx.recorded.push(RecordedStep {
            step_idx: ctx.step_idx,
            sql_display: "BEGIN; (WithTransactionBatch)".to_owned(),
            policy: ParityPolicy::Strict,
            rs_outcome: RsOutcome::Ok(Vec::new()),
            oracle_step_id: Some(oid),
        });
    }

    let mut inner_failure: Option<Box<SimFailure>> = None;
    let res = db.with_transaction(|session| {
        let mut target = ExecTarget::Tx(session);
        for op in inner {
            backend.on_step(ctx.step_idx, op);
            if let Err(f) =
                execute_single_target_op(op, &mut target, slots, ctx, config, seed, full_trace)
            {
                inner_failure = Some(f);
                return Err(EngineError::Execution("sim batch failure".to_owned()));
            }
        }
        if abort_intentionally {
            Err(EngineError::Execution("intentional abort".to_owned()))
        } else {
            Ok(())
        }
    });

    if let Some(f) = inner_failure {
        return Err(f);
    }

    record_batch_close(res, abort_intentionally, config, ctx, seed, full_trace)?;
    ctx.step_idx += 1;
    Ok(())
}

fn record_batch_close(
    res: Result<(), EngineError>,
    abort_intentionally: bool,
    config: &SimConfig,
    ctx: &mut ReplayContext,
    seed: u64,
    full_trace: &[SimOp],
) -> SimResult {
    if abort_intentionally {
        if config.differential {
            let oid = ctx.push_raw_oracle("ROLLBACK;", false);
            ctx.recorded.push(RecordedStep {
                step_idx: ctx.step_idx,
                sql_display: "ROLLBACK; (WithTransactionBatch)".to_owned(),
                policy: ParityPolicy::Strict,
                rs_outcome: RsOutcome::Ok(Vec::new()),
                oracle_step_id: Some(oid),
            });
        }
        return Ok(());
    }

    res.map_err(|e| {
        boxed_fail(
            seed,
            config.profile,
            ctx.step_idx,
            FailureKind::IntegrityFailed(format!("WithTransactionBatch commit failed: {e}")),
            full_trace,
        )
    })?;
    if config.differential {
        let oid = ctx.push_raw_oracle("COMMIT;", false);
        ctx.recorded.push(RecordedStep {
            step_idx: ctx.step_idx,
            sql_display: "COMMIT; (WithTransactionBatch)".to_owned(),
            policy: ParityPolicy::Strict,
            rs_outcome: RsOutcome::Ok(Vec::new()),
            oracle_step_id: Some(oid),
        });
    }
    ctx.commits += 1;
    Ok(())
}

fn execute_single_target_op<S: LockableStore + WritablePageStore, J: JournalStore>(
    op: &SimOp,
    target: &mut ExecTarget<'_, '_, S, J>,
    slots: &mut PreparedSlots,
    ctx: &mut ReplayContext,
    config: &SimConfig,
    seed: u64,
    full_trace: &[SimOp],
) -> SimResult {
    match op {
        SimOp::ExecSql { sql, policy } => {
            let rs_outcome = extract_exec_rows(target.execute(sql));
            record_sql_step(sql, *policy, rs_outcome, config.differential, ctx);
            if !sql.trim_start().to_ascii_uppercase().starts_with("SELECT")
                && !sql.trim_start().to_ascii_uppercase().starts_with("PRAGMA")
            {
                ctx.commits += 1;
            }
        }
        SimOp::Begin => {
            let rs = extract_exec_rows(target.execute("BEGIN;"));
            record_sql_step("BEGIN;", ParityPolicy::Strict, rs, config.differential, ctx);
        }
        SimOp::Commit => {
            let rs = extract_exec_rows(target.execute("COMMIT;"));
            record_sql_step(
                "COMMIT;",
                ParityPolicy::Strict,
                rs,
                config.differential,
                ctx,
            );
        }
        SimOp::Rollback => {
            let rs = extract_exec_rows(target.execute("ROLLBACK;"));
            record_sql_step(
                "ROLLBACK;",
                ParityPolicy::Strict,
                rs,
                config.differential,
                ctx,
            );
        }
        SimOp::Prepare {
            slot,
            sql,
            param_names,
            expect_ok,
        } => {
            execute_prepare_op(
                *slot,
                sql,
                param_names,
                *expect_ok,
                target,
                slots,
                ctx,
                config.profile,
                seed,
                full_trace,
            )?;
        }
        SimOp::BindAndExec {
            slot,
            clear_before,
            use_reset,
            bindings,
            policy,
        } => {
            execute_bind_exec_op(
                *slot,
                *clear_before,
                *use_reset,
                bindings,
                *policy,
                target,
                slots,
                ctx,
                config.differential,
            );
        }
        SimOp::WithTransactionBatch { .. }
        | SimOp::ReopenMainHandle
        | SimOp::PeerHandleRead { .. } => {}
    }
    Ok(())
}

fn record_sql_step(
    sql: &str,
    policy: ParityPolicy,
    rs_outcome: RsOutcome,
    differential: bool,
    ctx: &mut ReplayContext,
) {
    let oracle_step_id = if differential && policy != ParityPolicy::RsOnlyErr {
        Some(ctx.push_raw_oracle(sql, policy_expects_rows(policy, sql)))
    } else {
        None
    };
    ctx.recorded.push(RecordedStep {
        step_idx: ctx.step_idx,
        sql_display: sql.to_owned(),
        policy,
        rs_outcome,
        oracle_step_id,
    });
}

#[allow(clippy::too_many_arguments)]
fn execute_prepare_op<S: LockableStore + WritablePageStore, J: JournalStore>(
    slot: usize,
    sql: &str,
    param_names: &[String],
    expect_ok: bool,
    target: &mut ExecTarget<'_, '_, S, J>,
    slots: &mut PreparedSlots,
    ctx: &mut ReplayContext,
    profile: SimProfile,
    seed: u64,
    full_trace: &[SimOp],
) -> SimResult {
    match target.prepare(sql) {
        Ok(stmt) => {
            if !expect_ok {
                return Err(boxed_fail(
                    seed,
                    profile,
                    ctx.step_idx,
                    FailureKind::ResultMismatch {
                        step: ctx.step_idx,
                        sql: sql.to_owned(),
                        rs_summary: "Prepare Ok (unexpected)".to_owned(),
                        oracle_summary: "Expected Prepare Err".to_owned(),
                    },
                    full_trace,
                ));
            }
            let is_query = sql.trim_start().to_ascii_uppercase().starts_with("SELECT");
            slots.insert(slot, (stmt, is_query));
            ctx.oracle.record_prepare(slot, sql, param_names, true);
        }
        Err(_) => {
            if expect_ok {
                slots.remove(&slot);
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn execute_bind_exec_op<S: LockableStore + WritablePageStore, J: JournalStore>(
    slot: usize,
    clear_before: bool,
    use_reset: bool,
    bindings: &[PreparedBinding],
    policy: ParityPolicy,
    target: &mut ExecTarget<'_, '_, S, J>,
    slots: &mut PreparedSlots,
    ctx: &mut ReplayContext,
    differential: bool,
) {
    let Some((stmt, is_query)) = slots.get_mut(&slot) else {
        return;
    };
    let is_query = *is_query;
    if use_reset {
        stmt.reset();
    }
    if clear_before {
        stmt.clear_bindings();
    }
    for b in bindings {
        match b {
            PreparedBinding::Positional { index, value } => {
                let _ = stmt.bind(*index, value.clone());
            }
            PreparedBinding::Named { name, value } => {
                let _ = stmt.bind_named(name, value.clone());
            }
        }
    }
    let rs_outcome = if is_query {
        match target.query_prepared(stmt) {
            Ok(qr) => RsOutcome::Ok(qr.rows),
            Err(e) => RsOutcome::Err(e.to_string()),
        }
    } else {
        match target.execute_prepared(stmt) {
            Ok(_) => RsOutcome::Ok(Vec::new()),
            Err(e) => RsOutcome::Err(e.to_string()),
        }
    };
    let rendered_sql = ctx
        .oracle
        .render_bind_and_exec(slot, clear_before, bindings)
        .unwrap_or_default();
    let oracle_step_id =
        if differential && policy != ParityPolicy::RsOnlyErr && !rendered_sql.is_empty() {
            Some(ctx.push_raw_oracle(&rendered_sql, is_query))
        } else {
            None
        };
    ctx.recorded.push(RecordedStep {
        step_idx: ctx.step_idx,
        sql_display: rendered_sql,
        policy,
        rs_outcome,
        oracle_step_id,
    });
}

fn policy_expects_rows(policy: ParityPolicy, sql: &str) -> bool {
    if matches!(
        policy,
        ParityPolicy::OkOnly | ParityPolicy::PostVacuumFreelistZero | ParityPolicy::IntegrityOk
    ) {
        return true;
    }
    let upper = sql.trim_start().to_ascii_uppercase();
    upper.starts_with("SELECT")
        || upper.starts_with("WITH")
        || upper.contains(" RETURNING ")
        || (upper.starts_with("PRAGMA") && !sql.contains('='))
}

fn maybe_run_periodic_integrity<S: LockableStore + WritablePageStore, J: JournalStore>(
    config: &SimConfig,
    db: &mut Database<S, J>,
    ctx: &ReplayContext,
    seed: u64,
    full_trace: &[SimOp],
) -> SimResult {
    if ctx.commits == 0 || !ctx.commits.is_multiple_of(INTEGRITY_CHECK_INTERVAL) {
        return Ok(());
    }
    let rs = extract_exec_rows(db.execute("PRAGMA integrity_check;"));
    validate_rs_only(
        &rs,
        ParityPolicy::IntegrityOk,
        ctx.step_idx,
        "PRAGMA integrity_check; (periodic)",
        config.profile,
        seed,
        full_trace,
    )
}

fn extract_exec_rows(res: Result<Vec<ExecutionResult>, EngineError>) -> RsOutcome {
    match res {
        Ok(list) => {
            let mut rows = Vec::new();
            for item in list {
                if let ExecutionResult::Query(qr) = item {
                    rows.extend(qr.rows);
                }
            }
            RsOutcome::Ok(rows)
        }
        Err(e) => RsOutcome::Err(e.to_string()),
    }
}

#[allow(clippy::too_many_arguments)]
fn compare_outcomes(
    rs: &RsOutcome,
    oracle: &OracleOutcome,
    policy: ParityPolicy,
    step: usize,
    sql: &str,
    profile: SimProfile,
    seed: u64,
    trace: &[SimOp],
) -> SimResult {
    let mismatch = match policy {
        ParityPolicy::RsOnlyErr => {
            return validate_rs_only(rs, policy, step, sql, profile, seed, trace);
        }
        ParityPolicy::OkOnly => {
            matches!(rs, RsOutcome::Err(_)) || matches!(oracle, OracleOutcome::Err(_))
        }
        ParityPolicy::PostVacuumFreelistZero => {
            let rs_ok = matches!(
                rs,
                RsOutcome::Ok(r) if r.first().and_then(|row| row.first()) == Some(&Value::Integer(0))
            );
            let oc_ok = matches!(
                oracle,
                OracleOutcome::Ok(r) if r.first().and_then(|row| row.first()) == Some(&Value::Integer(0))
            );
            !rs_ok || !oc_ok
        }
        ParityPolicy::IntegrityOk => {
            let rs_ok = matches!(
                rs,
                RsOutcome::Ok(r)
                    if matches!(r.first().and_then(|row| row.first()), Some(Value::Text(s)) if s == "ok")
            );
            let oc_ok = matches!(
                oracle,
                OracleOutcome::Ok(r)
                    if matches!(r.first().and_then(|row| row.first()), Some(Value::Text(s)) if s == "ok")
            );
            !rs_ok || !oc_ok
        }
        ParityPolicy::Strict => match (rs, oracle) {
            (RsOutcome::Ok(a), OracleOutcome::Ok(b)) => !rows_equal(a, b),
            (RsOutcome::Err(_), OracleOutcome::Err(_)) => false,
            _ => true,
        },
        ParityPolicy::Unordered => match (rs, oracle) {
            (RsOutcome::Ok(a), OracleOutcome::Ok(b)) => {
                !rows_equal(&sorted_rows(a), &sorted_rows(b))
            }
            (RsOutcome::Err(_), OracleOutcome::Err(_)) => false,
            _ => true,
        },
    };

    if mismatch {
        return Err(boxed_fail(
            seed,
            profile,
            step,
            FailureKind::ResultMismatch {
                step,
                sql: sql.to_owned(),
                rs_summary: summarize_rs(rs),
                oracle_summary: summarize_oracle(oracle),
            },
            trace,
        ));
    }
    Ok(())
}

fn validate_rs_only(
    rs: &RsOutcome,
    policy: ParityPolicy,
    step: usize,
    sql: &str,
    profile: SimProfile,
    seed: u64,
    trace: &[SimOp],
) -> SimResult {
    match policy {
        ParityPolicy::RsOnlyErr => {
            if matches!(rs, RsOutcome::Ok(_)) {
                return Err(boxed_fail(
                    seed,
                    profile,
                    step,
                    FailureKind::ResultMismatch {
                        step,
                        sql: sql.to_owned(),
                        rs_summary: summarize_rs(rs),
                        oracle_summary: "Expected strict Err".to_owned(),
                    },
                    trace,
                ));
            }
        }
        ParityPolicy::PostVacuumFreelistZero => {
            let ok = matches!(
                rs,
                RsOutcome::Ok(r) if r.first().and_then(|row| row.first()) == Some(&Value::Integer(0))
            );
            if !ok {
                return Err(boxed_fail(
                    seed,
                    profile,
                    step,
                    FailureKind::IntegrityFailed(format!(
                        "PRAGMA freelist_count not 0 after VACUUM at step {step}: {sql:?}, got {}",
                        summarize_rs(rs)
                    )),
                    trace,
                ));
            }
        }
        ParityPolicy::IntegrityOk => {
            let ok = matches!(
                rs,
                RsOutcome::Ok(r)
                    if matches!(r.first().and_then(|row| row.first()), Some(Value::Text(s)) if s == "ok")
            );
            if !ok {
                return Err(boxed_fail(
                    seed,
                    profile,
                    step,
                    FailureKind::IntegrityFailed(format!(
                        "integrity check failed at step {step}: {sql:?}, got {}",
                        summarize_rs(rs)
                    )),
                    trace,
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

fn summarize_rs(rs: &RsOutcome) -> String {
    match rs {
        RsOutcome::Err(e) => format!("Err({e})"),
        RsOutcome::Ok(r) if r.is_empty() => "Ok([])".to_owned(),
        RsOutcome::Ok(r) => format!("Ok({} row(s): {:?})", r.len(), &r[..r.len().min(3)]),
    }
}

fn summarize_oracle(oracle: &OracleOutcome) -> String {
    match oracle {
        OracleOutcome::Err(e) => format!("Err({e})"),
        OracleOutcome::Ok(r) if r.is_empty() => "Ok([])".to_owned(),
        OracleOutcome::Ok(r) => format!("Ok({} row(s): {:?})", r.len(), &r[..r.len().min(3)]),
    }
}
