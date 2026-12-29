//! Fault-injection execution engine (`TransientIo`, `PowerLossCrash`, `TornCrash`,
//! `RecoveryCrash`), `--fault-sweep` discovery/execution, live vs. fresh handle
//! verification, and dual-state ACID snapshot checks.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use sqlite_core::__internal::TransactionManager;
use sqlite_core::__internal::{FileJournalStore, JournalStore};
use sqlite_core::{
    Database, EngineError, ExecutionResult, PreparedStatement, TransactionSession, Value,
};
use sqlite_journal::FileWalStore;
use sqlite_storage::{DatabaseFile, LockableStore, PageSize, WritablePageStore};

use crate::backend::{FaultDiskBackend, SimBackend};
use crate::fault::{
    BoundaryEvent, CrashImage, FaultController, FaultInjectingJournal, FaultInjectingStore,
    FaultInjectingWal, FaultMode, FaultOp, FaultPhase, FaultPosition, FaultSpec, RecoveryFaultSpec,
    TornWritePolicy,
};
use crate::op::{PreparedBinding, SimOp};
use crate::oracle::{check_external_sqlite_integrity, resolve_sqlite3_bin};
use crate::runner::find_tx_close;
use crate::snapshot::LogicalDbSnapshot;

static FAULT_TEMP_ID: AtomicUsize = AtomicUsize::new(1);

/// High-level failure classification enforced by shrinker signature preservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureClass {
    /// Recovered DB equals neither `S_pre_commit` nor `S_post_commit`.
    AtomicityViolation,
    /// `PRAGMA integrity_check` failed on `sqlite-rs` or SQLite 3.55.0.
    IntegrityFailure,
    /// Opening/recovering the crash image failed unexpectedly.
    RecoveryFailure,
    /// Engine panicked (trapped via `catch_unwind`).
    PanicCaught,
    /// Scheduled fault never fired during execution.
    FaultNotTriggered,
}

impl FailureClass {
    /// Returns the human-readable tag for this failure class.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AtomicityViolation => "AtomicityViolation",
            Self::IntegrityFailure => "IntegrityFailure",
            Self::RecoveryFailure => "RecoveryFailure",
            Self::PanicCaught => "PanicCaught",
            Self::FaultNotTriggered => "FaultNotTriggered",
        }
    }
}

/// Complete signature preserved when delta-shrinking a failing fault trace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultSignature {
    /// Failure classification (`AtomicityViolation` must never degrade to `IntegrityFailure`).
    pub class: FailureClass,
    /// Fault mode that triggered the failure.
    pub mode: FaultMode,
    /// Phase (`Normal` vs `Recovery`) where primary fault fired.
    pub phase: FaultPhase,
    /// Target boundary operation.
    pub op: FaultOp,
    /// Relative 1-based occurrence of `op` within the targeted step (or global if unscoped).
    pub relative_occurrence: usize,
    /// `Before` vs `After` side-effect position.
    pub position: FaultPosition,
    /// Whether the underlying side effect had completed before the fault returned/crashed.
    pub side_effect_completed: bool,
    /// Secondary recovery-pass fault signature (`FaultMode::RecoveryCrash`).
    pub recovery_op: Option<(FaultOp, usize, FaultPosition)>,
}

/// Surviving live `Database` handle usability finding recorded during `TransientIo` runs.
#[derive(Debug, Clone)]
pub struct LiveHandleFinding {
    /// Fault boundary that produced the transient I/O error.
    pub op: FaultOp,
    /// Boundary occurrence index.
    pub occurrence: usize,
    /// `Before` vs `After`.
    pub position: FaultPosition,
    /// Whether subsequent `PRAGMA integrity_check;` + read queries succeeded on the live handle.
    pub usable: bool,
    /// Whether `PRAGMA integrity_check;` returned `"ok"` on the live handle.
    pub integrity_ok: bool,
    /// Whether the live handle's snapshot matched the fresh-recovered durable snapshot.
    pub matches_fresh_snapshot: bool,
    /// Optional diagnostic when the live handle became unusable or invalidated.
    pub note: Option<String>,
}

/// Detailed failure report returned by [`run_fault_scenario`].
#[derive(Debug, Clone)]
pub struct FaultFailure {
    /// Failure signature used for reproduction and shrinker matching.
    pub signature: FaultSignature,
    /// Detailed error description.
    pub message: String,
    /// Failing trace snapshot.
    pub trace: Vec<SimOp>,
    /// Exact [`FaultSpec`] (with updated global `target_occurrence` if shrunk).
    pub spec: FaultSpec,
    /// Active top-level trace step when the fault fired.
    pub triggered_step: usize,
}

impl std::fmt::Display for FaultFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} [mode={} op={} at={} pos={} step={}]: {}",
            self.signature.class.as_str(),
            self.spec.mode.as_str(),
            self.spec.op.as_str(),
            self.spec.target_occurrence,
            self.spec.position.as_str(),
            self.triggered_step,
            self.message
        )
    }
}

/// Configuration for executing a single fault-injection scenario.
#[derive(Debug, Clone)]
pub struct FaultRunConfig {
    /// Fault specification (`mode`, `op`, `target_occurrence`, `position`, etc.).
    pub spec: FaultSpec,
    /// Optional top-level step index filter (used when anchored or sweeping a single step).
    pub step_filter: Option<usize>,
    /// Database page size.
    pub page_size: PageSize,
    /// Require external SQLite 3.55.0 verification (`false` skips if binary absent).
    pub external_sqlite_check: bool,
}

/// Successful outcome metrics from [`run_fault_scenario`].
#[derive(Debug, Clone)]
pub struct FaultRunSuccess {
    /// Which transaction outcome survived durability (`false` = `S_pre_commit`, `true` = `S_post_commit`).
    pub committed_post_tx: bool,
    /// Step where fault fired.
    pub triggered_step: usize,
    /// 1-based relative occurrence inside `triggered_step`.
    pub relative_occurrence: usize,
    /// Live handle usability result (populated for `TransientIo`).
    pub live_finding: Option<LiveHandleFinding>,
}

/// Summary produced by [`run_fault_sweep`] and [`run_recovery_sweep`].
#[derive(Debug, Default)]
pub struct FaultSweepReport {
    /// Total `(boundary, position, mode)` cases executed.
    pub cases_run: usize,
    /// Cases where recovered durable state equaled `S_pre_commit`.
    pub rolled_back_to_pre: usize,
    /// Cases where recovered durable state equaled `S_post_commit`.
    pub committed_to_post: usize,
    /// Distinct boundary/position findings where `TransientIo` left the live handle unusable/errored.
    pub live_handle_findings: Vec<LiveHandleFinding>,
    /// Failure encountered during the sweep (stops on first failure or collects all).
    pub failures: Vec<FaultFailure>,
}

struct ScratchDir {
    root: PathBuf,
}

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let id = FAULT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "sqlite-sim-fault-{}-{}-{id}",
            std::process::id(),
            tag
        ));
        Self { root }
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

type FaultResult<T = FaultRunSuccess> = Result<T, Box<FaultFailure>>;

fn fail_box(
    class: FailureClass,
    spec: &FaultSpec,
    triggered_step: usize,
    rel_occ: usize,
    side_effect_completed: bool,
    message: String,
    trace: &[SimOp],
) -> Box<FaultFailure> {
    let rec_sig = spec
        .recovery_spec
        .as_ref()
        .map(|r| (r.op, r.target_occurrence, r.position));
    Box::new(FaultFailure {
        signature: FaultSignature {
            class,
            mode: spec.mode,
            phase: spec.phase,
            op: spec.op,
            relative_occurrence: rel_occ,
            position: spec.position,
            side_effect_completed,
            recovery_op: rec_sig,
        },
        message,
        trace: trace.to_vec(),
        spec: spec.clone(),
        triggered_step,
    })
}

// ---------------------------------------------------------------------------
// Boundary Discovery
// ---------------------------------------------------------------------------

/// Executes `ops` once without injecting errors to enumerate every `(op, global_occurrence)`
/// boundary, optionally filtered to a single top-level step `step_filter`.
///
/// # Errors
/// Returns a string if execution of the unfaulted trace fails unexpectedly.
pub fn discover_boundaries(
    ops: &[SimOp],
    step_filter: Option<usize>,
    page_size: PageSize,
) -> Result<Vec<BoundaryEvent>, String> {
    let ws = ScratchDir::new("discover");
    let ctrl = Arc::new(Mutex::new(FaultController::new(
        Vec::new(),
        None,
        None,
        true,
    )));
    {
        let mut guard = ctrl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.set_step_filter(step_filter);
    }
    let mut backend = FaultDiskBackend::new(ws.root.join("db"), Arc::clone(&ctrl));
    let mut db = backend
        .open_initial(page_size)
        .map_err(|e| format!("discover open_initial failed: {e}"))?;
    let mut slots: BTreeMap<usize, (PreparedStatement, bool)> = BTreeMap::new();
    let mut idx = 0_usize;
    let mut step = 0_usize;
    while idx < ops.len() {
        idx = exec_trace_unit(
            ops,
            idx,
            &mut step,
            &mut backend,
            &mut db,
            &mut slots,
            &ctrl,
        );
    }
    let guard = ctrl
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut boundaries = guard.telemetry().boundaries;
    if let Some(target_step) = step_filter {
        boundaries.retain(|b| b.sim_step == target_step);
    }
    Ok(boundaries)
}

// ---------------------------------------------------------------------------
// Single Scenario Runner (Modes A, B, C)
// ---------------------------------------------------------------------------

/// Runs a single fault-injection scenario according to `config` over `ops`, enforcing
/// dual-state ACID invariants (`S_recovered in {S_pre_commit, S_post_commit}`), both-engine
/// `PRAGMA integrity_check`, and live-vs-fresh handle separation.
///
/// # Errors
/// Returns [`FaultFailure`] if atomicity, integrity, recovery, or trigger expectations fail.
pub fn run_fault_scenario(ops: &[SimOp], config: &FaultRunConfig) -> FaultResult {
    let spec = &config.spec;
    let ws = ScratchDir::new("scenario");
    let ctrl = Arc::new(Mutex::new(FaultController::new(
        Vec::new(),
        None,
        Some(spec.clone()),
        true,
    )));
    {
        let mut guard = ctrl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.set_step_filter(config.step_filter);
    }

    let mut backend = FaultDiskBackend::new(ws.root.join("live"), Arc::clone(&ctrl));
    let disk_db_path = backend
        .disk_path()
        .map_or_else(|| ws.root.join("live").join("sim.db"), Path::to_path_buf);

    let (triggered_step, rel_occ, side_effect_completed, live_finding) =
        run_trace_until_fault(ops, config.page_size, &mut backend, &ctrl, spec)?;

    // Determine exact enclosing transaction span [tx_start..=tx_end] for triggered_step.
    let (tx_start, tx_end) = enclosing_tx_span(ops, triggered_step);
    let is_vacuum_tx = ops[tx_start..=tx_end].iter().any(|op| {
        matches!(
            op,
            SimOp::ExecSql { sql, .. } if sql.trim_start().to_ascii_uppercase().starts_with("VACUUM")
        )
    });

    // Compute exact pre-tx and post-tx canonical typed snapshots from unfaulted reference runs.
    let (pre_snap, post_snap) = compute_pre_post_snapshots(ops, tx_start, tx_end, config.page_size)
        .map_err(|msg| {
            fail_box(
                FailureClass::RecoveryFailure,
                spec,
                triggered_step,
                rel_occ,
                side_effect_completed,
                msg,
                ops,
            )
        })?;

    dispatch_fault_mode_verification(
        ops,
        config,
        &ws.root,
        &disk_db_path,
        &ctrl,
        &pre_snap,
        &post_snap,
        triggered_step,
        rel_occ,
        side_effect_completed,
        live_finding,
        is_vacuum_tx,
    )
}

#[allow(clippy::too_many_arguments)]
fn dispatch_fault_mode_verification(
    ops: &[SimOp],
    config: &FaultRunConfig,
    ws_root: &Path,
    disk_db_path: &Path,
    ctrl: &Arc<Mutex<FaultController>>,
    pre_snap: &LogicalDbSnapshot,
    post_snap: &LogicalDbSnapshot,
    triggered_step: usize,
    rel_occ: usize,
    side_effect_completed: bool,
    live_finding: Option<LiveHandleFinding>,
    is_vacuum_tx: bool,
) -> FaultResult {
    let spec = &config.spec;
    match spec.mode {
        FaultMode::None => Ok(FaultRunSuccess {
            committed_post_tx: false,
            triggered_step,
            relative_occurrence: rel_occ,
            live_finding: None,
        }),
        FaultMode::TransientIo | FaultMode::PartialWriteIo => verify_transient_io_fresh(
            disk_db_path,
            ctrl,
            pre_snap,
            post_snap,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            live_finding,
            is_vacuum_tx,
            config.external_sqlite_check,
            ops,
        ),
        FaultMode::PowerLossCrash | FaultMode::TornCrash => {
            let crash_img = ctrl
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .crash_image(spec.torn_policy);
            verify_crash_image_recovery(
                &crash_img,
                &ws_root.join("crash_reopen"),
                pre_snap,
                post_snap,
                spec,
                triggered_step,
                rel_occ,
                side_effect_completed,
                is_vacuum_tx,
                config.external_sqlite_check,
                ops,
            )
        }
        FaultMode::RecoveryCrash => {
            let crash_img_1 = ctrl
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .crash_image(spec.torn_policy);
            let rec_spec = spec.recovery_spec.as_ref().ok_or_else(|| {
                fail_box(
                    FailureClass::FaultNotTriggered,
                    spec,
                    triggered_step,
                    rel_occ,
                    side_effect_completed,
                    "RecoveryCrash requires recovery_spec".to_owned(),
                    ops,
                )
            })?;
            verify_mode_c_recovery_crash(
                &crash_img_1,
                rec_spec,
                ws_root,
                pre_snap,
                post_snap,
                spec,
                triggered_step,
                rel_occ,
                side_effect_completed,
                is_vacuum_tx,
                config.external_sqlite_check,
                ops,
            )
        }
    }
}

fn run_trace_until_fault(
    ops: &[SimOp],
    page_size: PageSize,
    backend: &mut FaultDiskBackend,
    ctrl: &Arc<Mutex<FaultController>>,
    spec: &FaultSpec,
) -> FaultResult<(usize, usize, bool, Option<LiveHandleFinding>)> {
    let unwind_res = catch_unwind(AssertUnwindSafe(|| {
        run_trace_until_fault_inner(ops, page_size, backend, ctrl, spec)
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
            Err(fail_box(
                FailureClass::PanicCaught,
                spec,
                0,
                spec.target_occurrence,
                false,
                msg,
                ops,
            ))
        }
    }
}

fn run_trace_until_fault_inner(
    ops: &[SimOp],
    page_size: PageSize,
    backend: &mut FaultDiskBackend,
    ctrl: &Arc<Mutex<FaultController>>,
    spec: &FaultSpec,
) -> FaultResult<(usize, usize, bool, Option<LiveHandleFinding>)> {
    let mut db = backend.open_initial(page_size).map_err(|e| {
        fail_box(
            FailureClass::RecoveryFailure,
            spec,
            0,
            0,
            false,
            format!("open_initial failed: {e}"),
            ops,
        )
    })?;
    let mut slots: BTreeMap<usize, (PreparedStatement, bool)> = BTreeMap::new();
    let mut idx = 0_usize;
    let mut step = 0_usize;

    while idx < ops.len() {
        ctrl.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reset_tx_commit_tracking();
        let next_idx = exec_trace_unit(ops, idx, &mut step, backend, &mut db, &mut slots, ctrl);

        let telem = ctrl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .telemetry();
        if telem.triggered {
            let live_finding = if matches!(
                spec.mode,
                FaultMode::TransientIo | FaultMode::PartialWriteIo
            ) {
                Some(probe_live_handle(&mut db, &telem))
            } else {
                None
            };
            drop(slots);
            drop(db);
            let rel_occ = find_rel_occurrence(&telem, spec.target_occurrence);
            return Ok((
                telem.triggered_step.unwrap_or(idx),
                rel_occ,
                telem.side_effect_completed,
                live_finding,
            ));
        }
        idx = next_idx;
    }

    if spec.mode == FaultMode::None {
        return Ok((0, 0, false, None));
    }

    Err(fail_box(
        FailureClass::FaultNotTriggered,
        spec,
        0,
        spec.target_occurrence,
        false,
        format!(
            "scheduled fault ({} {} #{} {:?}) was not reached in trace",
            spec.mode.as_str(),
            spec.op.as_str(),
            spec.target_occurrence,
            spec.position
        ),
        ops,
    ))
}

fn find_rel_occurrence(telem: &crate::fault::FaultTelemetry, default: usize) -> usize {
    telem
        .triggered_step
        .and_then(|s| {
            telem.triggered_op.and_then(|op| {
                telem
                    .boundaries
                    .iter()
                    .rev()
                    .find(|b| b.sim_step == s && b.op == op)
                    .map(|b| b.step_occurrence)
            })
        })
        .unwrap_or(default)
}

fn probe_live_handle<S, J>(
    db: &mut Database<S, J>,
    telem: &crate::fault::FaultTelemetry,
) -> LiveHandleFinding
where
    S: LockableStore + WritablePageStore,
    J: JournalStore,
{
    let op = telem.triggered_op.unwrap_or(FaultOp::StoreWritePage);
    let occurrence = telem.triggered_occurrence.unwrap_or(0);
    let position = telem.triggered_position.unwrap_or(FaultPosition::Before);

    let integrity_res = db.query("PRAGMA integrity_check;");
    let (integrity_ok, mut note) = match integrity_res {
        Ok(qr) => {
            let ok = matches!(
                qr.rows.first().and_then(|r| r.first()),
                Some(Value::Text(s)) if s == "ok"
            );
            (
                ok,
                if ok {
                    None
                } else {
                    Some(format!("live integrity_check={:?}", qr.rows))
                },
            )
        }
        Err(e) => (
            false,
            Some(format!("live PRAGMA integrity_check failed: {e}")),
        ),
    };

    let snap_res = LogicalDbSnapshot::capture(db);
    let usable = integrity_ok && snap_res.is_ok();
    if let Err(e) = snap_res
        && note.is_none()
    {
        note = Some(format!("live LogicalDbSnapshot::capture failed: {e}"));
    }

    LiveHandleFinding {
        op,
        occurrence,
        position,
        usable,
        integrity_ok,
        matches_fresh_snapshot: usable,
        note,
    }
}

#[allow(clippy::too_many_arguments)]
fn verify_transient_io_fresh(
    disk_db_path: &Path,
    ctrl: &Arc<Mutex<FaultController>>,
    pre_snap: &LogicalDbSnapshot,
    post_snap: &LogicalDbSnapshot,
    spec: &FaultSpec,
    triggered_step: usize,
    rel_occ: usize,
    side_effect_completed: bool,
    mut live_finding: Option<LiveHandleFinding>,
    is_vacuum_tx: bool,
    external_sqlite_check: bool,
    ops: &[SimOp],
) -> FaultResult {
    // Reopen fresh handle directly on `sim.db` after live handle dropped.
    let mut fresh_db = Database::open(disk_db_path).map_err(|e| {
        fail_box(
            FailureClass::RecoveryFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("fresh handle open failed after TransientIo: {e}"),
            ops,
        )
    })?;

    check_sqlite_rs_integrity(
        &mut fresh_db,
        spec,
        triggered_step,
        rel_occ,
        side_effect_completed,
        ops,
    )?;

    let recovered_snap = LogicalDbSnapshot::capture(&mut fresh_db).map_err(|e| {
        fail_box(
            FailureClass::RecoveryFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("fresh LogicalDbSnapshot failed: {e}"),
            ops,
        )
    })?;

    let crash_img_snapshot = ctrl
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .crash_image(TornWritePolicy::DropUnsynced);
    let is_wal_db = crash_img_snapshot.db_bytes.get(19).copied() == Some(2)
        || crash_img_snapshot.wal_bytes.is_some();
    let expected_post = if is_wal_db {
        recovered_snap.diff(post_snap).is_ok()
    } else {
        crash_img_snapshot.journal_remove_completed
    };

    let vacuum_committed = if is_wal_db {
        spec.op == FaultOp::WalSync && spec.position == FaultPosition::After
    } else {
        expected_post
    };
    if is_vacuum_tx && vacuum_committed {
        check_post_vacuum_freelist_zero(
            &mut fresh_db,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            ops,
        )?;
    }

    drop(fresh_db);

    if external_sqlite_check {
        check_external_integrity(
            disk_db_path,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            ops,
        )?;
    }

    let expected_snap = if expected_post { post_snap } else { pre_snap };
    if let Err(diff) = recovered_snap.diff(expected_snap) {
        return Err(fail_box(
            FailureClass::AtomicityViolation,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!(
                "TransientIo fresh handle mismatch vs {} snapshot: {diff}",
                if expected_post { "post-tx" } else { "pre-tx" }
            ),
            ops,
        ));
    }

    if let Some(ref mut lf) = live_finding
        && !lf.usable
    {
        lf.matches_fresh_snapshot = false;
    }

    Ok(FaultRunSuccess {
        committed_post_tx: expected_post,
        triggered_step,
        relative_occurrence: rel_occ,
        live_finding,
    })
}

#[allow(clippy::too_many_arguments)]
fn verify_crash_image_recovery(
    crash_img: &CrashImage,
    reopen_dir: &Path,
    pre_snap: &LogicalDbSnapshot,
    post_snap: &LogicalDbSnapshot,
    spec: &FaultSpec,
    triggered_step: usize,
    rel_occ: usize,
    side_effect_completed: bool,
    is_vacuum_tx: bool,
    external_sqlite_check: bool,
    ops: &[SimOp],
) -> FaultResult {
    let crash_db_path = crash_img.materialize_to_dir(reopen_dir).map_err(|e| {
        fail_box(
            FailureClass::RecoveryFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("failed to materialize crash image: {e}"),
            ops,
        )
    })?;

    let mut recovered_db = Database::open(&crash_db_path).map_err(|e| {
        fail_box(
            FailureClass::RecoveryFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("recovery Database::open failed: {e}"),
            ops,
        )
    })?;

    check_sqlite_rs_integrity(
        &mut recovered_db,
        spec,
        triggered_step,
        rel_occ,
        side_effect_completed,
        ops,
    )?;

    let recovered_snap = LogicalDbSnapshot::capture(&mut recovered_db).map_err(|e| {
        fail_box(
            FailureClass::RecoveryFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("recovered snapshot capture failed: {e}"),
            ops,
        )
    })?;

    let is_wal_db = crash_img.db_bytes.get(19).copied() == Some(2) || crash_img.wal_bytes.is_some();
    let committed_post = if is_wal_db {
        recovered_snap.diff(post_snap).is_ok()
    } else {
        crash_img.journal_remove_completed && !crash_img.hot_journal_present_with_records
    };
    let vacuum_committed = if is_wal_db {
        spec.op == FaultOp::WalSync && spec.position == FaultPosition::After
    } else {
        committed_post
    };
    if is_vacuum_tx && vacuum_committed {
        check_post_vacuum_freelist_zero(
            &mut recovered_db,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            ops,
        )?;
    }

    drop(recovered_db);

    if external_sqlite_check {
        check_external_integrity(
            &crash_db_path,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            ops,
        )?;
    }

    let expected_snap = if committed_post { post_snap } else { pre_snap };
    if let Err(diff) = recovered_snap.diff(expected_snap) {
        return Err(fail_box(
            FailureClass::AtomicityViolation,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!(
                "Crash recovery ACID violation (journal_remove_completed={committed_post}, hot_journal={}): {diff}",
                crash_img.journal_durably_present
            ),
            ops,
        ));
    }

    Ok(FaultRunSuccess {
        committed_post_tx: committed_post,
        triggered_step,
        relative_occurrence: rel_occ,
        live_finding: None,
    })
}

#[allow(clippy::too_many_arguments)]
fn verify_mode_c_recovery_crash(
    crash_img_1: &CrashImage,
    rec_spec: &RecoveryFaultSpec,
    ws_root: &Path,
    pre_snap: &LogicalDbSnapshot,
    post_snap: &LogicalDbSnapshot,
    spec: &FaultSpec,
    triggered_step: usize,
    rel_occ: usize,
    side_effect_completed: bool,
    is_vacuum_tx: bool,
    external_sqlite_check: bool,
    ops: &[SimOp],
) -> FaultResult {
    let pass2_dir = ws_root.join("pass2_recovery");
    let rec_db_path = crash_img_1.materialize_to_dir(&pass2_dir).map_err(|e| {
        fail_box(
            FailureClass::RecoveryFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("pass 2 materialize failed: {e}"),
            ops,
        )
    })?;

    let pass2_fault = FaultSpec {
        mode: FaultMode::PowerLossCrash,
        op: rec_spec.op,
        target_occurrence: rec_spec.target_occurrence,
        position: rec_spec.position,
        phase: FaultPhase::Recovery,
        torn_policy: rec_spec.torn_policy,
        recovery_spec: None,
    };

    let pass2_ctrl = Arc::new(Mutex::new(FaultController::new_with_wal(
        crash_img_1.db_bytes.clone(),
        crash_img_1.journal_bytes.clone(),
        crash_img_1.wal_bytes.clone(),
        Some(pass2_fault),
        true,
    )));
    pass2_ctrl
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .set_phase(FaultPhase::Recovery);

    run_pass2_recovery_handle(
        &rec_db_path,
        &pass2_ctrl,
        spec,
        triggered_step,
        rel_occ,
        side_effect_completed,
        ops,
    )?;

    let pass2_telem = pass2_ctrl
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .telemetry();
    if !pass2_telem.triggered {
        return Err(fail_box(
            FailureClass::FaultNotTriggered,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!(
                "Mode C recovery fault ({} #{} {:?}) did not fire",
                rec_spec.op.as_str(),
                rec_spec.target_occurrence,
                rec_spec.position
            ),
            ops,
        ));
    }

    let mut crash_img_2 = pass2_ctrl
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .crash_image(rec_spec.torn_policy);
    // Pass 1 commit point governs final semantic expectation (recovery only commits rollback).
    crash_img_2.journal_remove_completed = crash_img_1.journal_remove_completed;

    verify_crash_image_recovery(
        &crash_img_2,
        &ws_root.join("pass3_final"),
        pre_snap,
        post_snap,
        spec,
        triggered_step,
        rel_occ,
        side_effect_completed,
        is_vacuum_tx,
        external_sqlite_check,
        ops,
    )
}

fn run_pass2_recovery_handle(
    rec_db_path: &Path,
    pass2_ctrl: &Arc<Mutex<FaultController>>,
    spec: &FaultSpec,
    triggered_step: usize,
    rel_occ: usize,
    side_effect_completed: bool,
    ops: &[SimOp],
) -> FaultResult<()> {
    let store = DatabaseFile::open_read_write(rec_db_path).map_err(|e| {
        fail_box(
            FailureClass::RecoveryFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("pass 2 open store failed: {e}"),
            ops,
        )
    })?;
    let journal = FileJournalStore::for_database(rec_db_path);
    let wal = FileWalStore::for_database(rec_db_path);
    let f_store = FaultInjectingStore::new(store, Arc::clone(pass2_ctrl));
    let f_journal = FaultInjectingJournal::new(journal, Arc::clone(pass2_ctrl));
    let f_wal = Box::new(FaultInjectingWal::new(wal, Arc::clone(pass2_ctrl)));
    let open_res = catch_unwind(AssertUnwindSafe(|| {
        TransactionManager::open_with_wal(f_store, f_journal, f_wal, 128)
    }));
    if let Err(payload) = open_res {
        let msg = payload
            .downcast_ref::<&str>()
            .copied()
            .unwrap_or("recovery panic");
        return Err(fail_box(
            FailureClass::PanicCaught,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("pass 2 recovery panicked: {msg}"),
            ops,
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Exhaustive Sweeps (Commit, DDL, PRAGMA, VACUUM, Recovery)
// ---------------------------------------------------------------------------

/// Sweeps every `(FaultOp, occurrence)` boundary across `before` + `after` positions on `ops`
/// (optionally scoped to `step_filter`), testing `PowerLossCrash` and optionally `TransientIo`.
#[must_use]
pub fn run_fault_sweep(
    ops: &[SimOp],
    step_filter: Option<usize>,
    include_transient_io: bool,
    torn_policy: TornWritePolicy,
    page_size: PageSize,
    external_sqlite_check: bool,
) -> FaultSweepReport {
    let mut report = FaultSweepReport::default();
    let boundaries = match discover_boundaries(ops, step_filter, page_size) {
        Ok(b) => b,
        Err(msg) => {
            report.failures.push(*fail_box(
                FailureClass::RecoveryFailure,
                &FaultSpec {
                    mode: FaultMode::PowerLossCrash,
                    op: FaultOp::StoreWritePage,
                    target_occurrence: 1,
                    position: FaultPosition::Before,
                    phase: FaultPhase::Normal,
                    torn_policy,
                    recovery_spec: None,
                },
                0,
                0,
                false,
                msg,
                ops,
            ));
            return report;
        }
    };

    let crash_mode = if matches!(torn_policy, TornWritePolicy::DropUnsynced) {
        FaultMode::PowerLossCrash
    } else {
        FaultMode::TornCrash
    };

    for event in boundaries {
        for position in [FaultPosition::Before, FaultPosition::After] {
            // Mode B (crash/torn)
            run_one_sweep_case(
                ops,
                &event,
                position,
                crash_mode,
                torn_policy,
                step_filter,
                page_size,
                external_sqlite_check,
                &mut report,
            );
            // Mode A (transient I/O)
            if include_transient_io {
                run_one_sweep_case(
                    ops,
                    &event,
                    position,
                    FaultMode::TransientIo,
                    TornWritePolicy::DropUnsynced,
                    step_filter,
                    page_size,
                    external_sqlite_check,
                    &mut report,
                );
            }
        }
    }

    report
}

/// Discovers and exhaustively crashes every recovery boundary inside `recover_hot_journal`
/// (`StoreReadPage`, `StoreAllocatePages`, `StoreWritePage`, `StoreTruncatePages`, `StoreSync`,
/// `JournalReadAll`, `JournalRemove`) on both `Before` and `After` sides.
#[must_use]
pub fn run_recovery_sweep(
    ops: &[SimOp],
    primary_spec: &FaultSpec,
    step_filter: Option<usize>,
    page_size: PageSize,
    external_sqlite_check: bool,
) -> FaultSweepReport {
    let mut report = FaultSweepReport::default();
    let ws = ScratchDir::new("rec_discover");
    let ctrl = Arc::new(Mutex::new(FaultController::new(
        Vec::new(),
        None,
        Some(primary_spec.clone()),
        false,
    )));
    ctrl.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .set_step_filter(step_filter);

    let mut backend = FaultDiskBackend::new(ws.root.join("p1"), Arc::clone(&ctrl));
    if let Err(f) = run_trace_until_fault(ops, page_size, &mut backend, &ctrl, primary_spec) {
        report.failures.push(*f);
        return report;
    }

    let crash_img_1 = ctrl
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .crash_image(primary_spec.torn_policy);
    let discover_dir = ws.root.join("p2_discover");
    let rec_db_path = match crash_img_1.materialize_to_dir(&discover_dir) {
        Ok(p) => p,
        Err(e) => {
            report.failures.push(*fail_box(
                FailureClass::RecoveryFailure,
                primary_spec,
                0,
                0,
                false,
                format!("recovery sweep materialize failed: {e}"),
                ops,
            ));
            return report;
        }
    };

    let rec_ctrl = Arc::new(Mutex::new(FaultController::new_with_wal(
        crash_img_1.db_bytes.clone(),
        crash_img_1.journal_bytes.clone(),
        crash_img_1.wal_bytes.clone(),
        None,
        true,
    )));
    rec_ctrl
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .set_phase(FaultPhase::Recovery);
    {
        let Ok(store) = DatabaseFile::open_read_write(&rec_db_path) else {
            return report;
        };
        let journal = FileJournalStore::for_database(&rec_db_path);
        let wal = FileWalStore::for_database(&rec_db_path);
        let _ = TransactionManager::open_with_wal(
            FaultInjectingStore::new(store, Arc::clone(&rec_ctrl)),
            FaultInjectingJournal::new(journal, Arc::clone(&rec_ctrl)),
            Box::new(FaultInjectingWal::new(wal, Arc::clone(&rec_ctrl))),
            128,
        );
    }

    let rec_boundaries = rec_ctrl
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .telemetry()
        .boundaries;

    for b in rec_boundaries {
        for pos in [FaultPosition::Before, FaultPosition::After] {
            let mut spec = primary_spec.clone();
            spec.mode = FaultMode::RecoveryCrash;
            spec.recovery_spec = Some(RecoveryFaultSpec {
                op: b.op,
                target_occurrence: b.global_occurrence,
                position: pos,
                torn_policy: TornWritePolicy::DropUnsynced,
            });
            report.cases_run += 1;
            let cfg = FaultRunConfig {
                spec,
                step_filter,
                page_size,
                external_sqlite_check,
            };
            match run_fault_scenario(ops, &cfg) {
                Ok(ok) => {
                    if ok.committed_post_tx {
                        report.committed_to_post += 1;
                    } else {
                        report.rolled_back_to_pre += 1;
                    }
                }
                Err(f) => report.failures.push(*f),
            }
        }
    }

    report
}

#[allow(clippy::too_many_arguments)]
fn run_one_sweep_case(
    ops: &[SimOp],
    event: &BoundaryEvent,
    position: FaultPosition,
    mode: FaultMode,
    torn_policy: TornWritePolicy,
    step_filter: Option<usize>,
    page_size: PageSize,
    external_sqlite_check: bool,
    report: &mut FaultSweepReport,
) {
    let occurrence = if step_filter.is_some() {
        event.step_occurrence
    } else {
        event.global_occurrence
    };
    let spec = FaultSpec {
        mode,
        op: event.op,
        target_occurrence: occurrence,
        position,
        phase: FaultPhase::Normal,
        torn_policy,
        recovery_spec: None,
    };
    let cfg = FaultRunConfig {
        spec,
        step_filter: if step_filter.is_some() {
            Some(event.sim_step)
        } else {
            None
        },
        page_size,
        external_sqlite_check,
    };
    report.cases_run += 1;
    match run_fault_scenario(ops, &cfg) {
        Ok(ok) => {
            if ok.committed_post_tx {
                report.committed_to_post += 1;
            } else {
                report.rolled_back_to_pre += 1;
            }
            if let Some(lf) = ok.live_finding
                && !lf.usable
            {
                report.live_handle_findings.push(lf);
            }
        }
        Err(f) => report.failures.push(*f),
    }
}

// ---------------------------------------------------------------------------
// Integrity + Snapshot Helpers
// ---------------------------------------------------------------------------

fn check_sqlite_rs_integrity<S, J>(
    db: &mut Database<S, J>,
    spec: &FaultSpec,
    triggered_step: usize,
    rel_occ: usize,
    side_effect_completed: bool,
    ops: &[SimOp],
) -> FaultResult<()>
where
    S: LockableStore + WritablePageStore,
    J: JournalStore,
{
    let qr = db.query("PRAGMA integrity_check;").map_err(|e| {
        fail_box(
            FailureClass::IntegrityFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("sqlite-rs PRAGMA integrity_check errored: {e}"),
            ops,
        )
    })?;
    let ok = matches!(
        qr.rows.first().and_then(|r| r.first()),
        Some(Value::Text(s)) if s == "ok"
    );
    if !ok {
        return Err(fail_box(
            FailureClass::IntegrityFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("sqlite-rs PRAGMA integrity_check returned {:?}", qr.rows),
            ops,
        ));
    }
    Ok(())
}

fn check_post_vacuum_freelist_zero<S, J>(
    db: &mut Database<S, J>,
    spec: &FaultSpec,
    triggered_step: usize,
    rel_occ: usize,
    side_effect_completed: bool,
    ops: &[SimOp],
) -> FaultResult<()>
where
    S: LockableStore + WritablePageStore,
    J: JournalStore,
{
    let qr = db.query("PRAGMA freelist_count;").map_err(|e| {
        fail_box(
            FailureClass::IntegrityFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("PRAGMA freelist_count failed after VACUUM commit: {e}"),
            ops,
        )
    })?;
    if qr.rows.first().and_then(|r| r.first()) != Some(&Value::Integer(0)) {
        return Err(fail_box(
            FailureClass::AtomicityViolation,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            format!("post-VACUUM freelist_count != 0: {:?}", qr.rows),
            ops,
        ));
    }
    Ok(())
}

fn check_external_integrity(
    db_path: &Path,
    spec: &FaultSpec,
    triggered_step: usize,
    rel_occ: usize,
    side_effect_completed: bool,
    ops: &[SimOp],
) -> FaultResult<()> {
    if !resolve_sqlite3_bin().is_file() {
        return Ok(());
    }
    check_external_sqlite_integrity(db_path).map_err(|msg| {
        fail_box(
            FailureClass::IntegrityFailure,
            spec,
            triggered_step,
            rel_occ,
            side_effect_completed,
            msg,
            ops,
        )
    })
}

fn enclosing_tx_span(ops: &[SimOp], step: usize) -> (usize, usize) {
    // Walk backwards from `step` to see if `step` falls inside an explicit `Begin .. Commit/Rollback` span.
    let mut i = 0_usize;
    while i < ops.len() {
        if matches!(ops[i], SimOp::Begin) {
            let end = find_tx_close(ops, i + 1).unwrap_or_else(|| ops.len().saturating_sub(1));
            if step >= i && step <= end {
                return (i, end);
            }
            i = end + 1;
        } else {
            if step == i {
                return (i, i);
            }
            i += 1;
        }
    }
    let clamped = step.min(ops.len().saturating_sub(1));
    (clamped, clamped)
}

fn compute_pre_post_snapshots(
    ops: &[SimOp],
    tx_start: usize,
    tx_end: usize,
    page_size: PageSize,
) -> Result<(LogicalDbSnapshot, LogicalDbSnapshot), String> {
    let ws = ScratchDir::new("ref_snaps");
    let ctrl = Arc::new(Mutex::new(FaultController::new(
        Vec::new(),
        None,
        None,
        false,
    )));
    let mut backend = FaultDiskBackend::new(ws.root.join("ref"), Arc::clone(&ctrl));
    let mut db = backend
        .open_initial(page_size)
        .map_err(|e| format!("ref open failed: {e}"))?;
    let mut slots: BTreeMap<usize, (PreparedStatement, bool)> = BTreeMap::new();
    let mut step = 0_usize;

    let mut idx = 0_usize;
    while idx < tx_start {
        idx = exec_trace_unit(
            ops,
            idx,
            &mut step,
            &mut backend,
            &mut db,
            &mut slots,
            &ctrl,
        );
    }
    let pre = LogicalDbSnapshot::capture(&mut db)?;

    while idx <= tx_end && idx < ops.len() {
        idx = exec_trace_unit(
            ops,
            idx,
            &mut step,
            &mut backend,
            &mut db,
            &mut slots,
            &ctrl,
        );
    }
    let post = LogicalDbSnapshot::capture(&mut db)?;
    Ok((pre, post))
}

// ---------------------------------------------------------------------------
// Minimal Trace Unit Executor (shared by Discovery, Fault Runs, Snapshot Ref)
// ---------------------------------------------------------------------------

enum Target<'a, 'tx, S: LockableStore + WritablePageStore, J: JournalStore> {
    Db(&'a mut Database<S, J>),
    Tx(&'a mut TransactionSession<'tx, S, J>),
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Target<'_, '_, S, J> {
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
        s: &mut PreparedStatement,
    ) -> Result<ExecutionResult, EngineError> {
        match self {
            Self::Db(db) => db.execute_prepared(s),
            Self::Tx(tx) => tx.execute_prepared(s),
        }
    }
}

fn exec_trace_unit<B: SimBackend>(
    ops: &[SimOp],
    idx: usize,
    step: &mut usize,
    backend: &mut B,
    db: &mut Database<B::Store, B::Journal>,
    slots: &mut BTreeMap<usize, (PreparedStatement, bool)>,
    ctrl: &Arc<Mutex<FaultController>>,
) -> usize {
    backend.on_step(*step, &ops[idx]);
    match &ops[idx] {
        SimOp::Begin => {
            let close_idx = find_tx_close(ops, idx + 1);
            let slice_end = close_idx.unwrap_or(ops.len());
            *step += 1;
            let _ = db.with_transaction(|session| {
                let mut target = Target::Tx(session);
                for inner_op in &ops[idx + 1..slice_end] {
                    ctrl.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .set_step(*step);
                    *step += 1;
                    exec_tx_op_with_fault_check(inner_op, &mut target, slots, ctrl)?;
                }
                if let Some(c_idx) = close_idx {
                    ctrl.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .set_step(*step);
                    *step += 1;
                    match ops[c_idx] {
                        SimOp::Commit => {
                            target.execute("COMMIT;")?;
                        }
                        SimOp::Rollback => {
                            target.execute("ROLLBACK;")?;
                        }
                        _ => {}
                    }
                }
                Ok(())
            });
            close_idx.map_or(ops.len(), |c| c + 1)
        }
        SimOp::WithTransactionBatch {
            ops: inner,
            abort_intentionally,
        } => {
            let _ = db.with_transaction(|session| {
                let mut target = Target::Tx(session);
                for inner_op in inner {
                    exec_tx_op_with_fault_check(inner_op, &mut target, slots, ctrl)?;
                }
                if *abort_intentionally {
                    Err(EngineError::Execution("intentional abort".to_owned()))
                } else {
                    Ok(())
                }
            });
            *step += 1;
            idx + 1
        }
        SimOp::ReopenMainHandle => {
            if let Ok(reopened) = backend.reopen() {
                *db = reopened;
                slots.clear();
            }
            *step += 1;
            idx + 1
        }
        SimOp::PeerHandleRead { sql, .. } => {
            if let Ok(Some(mut peer)) = backend.open_peer() {
                let _ = peer.execute(sql);
            }
            *step += 1;
            idx + 1
        }
        op => {
            let mut target = Target::Db(db);
            let _ = exec_single_op(op, &mut target, slots);
            *step += 1;
            idx + 1
        }
    }
}

fn exec_tx_op_with_fault_check<S: LockableStore + WritablePageStore, J: JournalStore>(
    op: &SimOp,
    target: &mut Target<'_, '_, S, J>,
    slots: &mut BTreeMap<usize, (PreparedStatement, bool)>,
    ctrl: &Arc<Mutex<FaultController>>,
) -> Result<(), EngineError> {
    let op_res = exec_single_op(op, target, slots);
    let (triggered, crashed) = {
        let guard = ctrl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (guard.telemetry().triggered, guard.is_crashed())
    };
    if crashed {
        return Err(op_res
            .err()
            .unwrap_or_else(|| EngineError::Execution("crashed".to_owned())));
    }
    if triggered && let Err(err) = op_res {
        return Err(err);
    }
    Ok(())
}

fn exec_single_op<S: LockableStore + WritablePageStore, J: JournalStore>(
    op: &SimOp,
    target: &mut Target<'_, '_, S, J>,
    slots: &mut BTreeMap<usize, (PreparedStatement, bool)>,
) -> Result<(), EngineError> {
    match op {
        SimOp::ExecSql { sql, .. } => {
            target.execute(sql)?;
        }
        SimOp::Prepare { slot, sql, .. } => {
            let stmt = target.prepare(sql)?;
            let is_q = sql.trim_start().to_ascii_uppercase().starts_with("SELECT");
            slots.insert(*slot, (stmt, is_q));
        }
        SimOp::BindAndExec {
            slot,
            clear_before,
            use_reset,
            bindings,
            ..
        } => {
            if let Some((stmt, _)) = slots.get_mut(slot) {
                if *use_reset {
                    stmt.reset();
                }
                if *clear_before {
                    stmt.clear_bindings();
                }
                for b in bindings {
                    match b {
                        PreparedBinding::Positional { index, value } => {
                            stmt.bind(*index, value.clone())?;
                        }
                        PreparedBinding::Named { name, value } => {
                            stmt.bind_named(name, value.clone())?;
                        }
                    }
                }
                target.execute_prepared(stmt)?;
            }
        }
        _ => {}
    }
    Ok(())
}
