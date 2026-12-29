//! Delta-debugging trace shrinker for differential traces (`shrink_failing_trace`)
//! and fault/crash traces (`shrink_fault_failure` with exact `FaultSignature` preservation).

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::backend::{DiskBackend, InMemoryBackend};
use crate::fault_runner::{
    FaultFailure, FaultRunConfig, FaultSignature, discover_boundaries, run_fault_scenario,
};
use crate::op::{SimOp, StoreMode};
use crate::runner::{FailureKind, SimConfig, replay_trace};

static SHRINK_SEQ: AtomicUsize = AtomicUsize::new(1);

/// Result from a [`shrink_failing_trace`] call.
#[derive(Debug)]
pub struct ShrinkResult {
    /// Minimized trace that still triggers the same failure kind.
    pub minimized: Vec<SimOp>,
    /// Total candidate traces evaluated during shrinking.
    pub steps_tried: usize,
}

/// Result from a [`shrink_fault_failure`] call preserving [`FaultSignature`] and
/// updating `updated_spec.target_occurrence` for standalone CLI replay.
#[derive(Debug)]
pub struct FaultShrinkResult {
    /// Minimized failure with updated [`FaultFailure::trace`] and standalone [`FaultFailure::spec`].
    pub failure: FaultFailure,
    /// Total candidate traces evaluated during shrinking.
    pub steps_tried: usize,
}

/// Shrinks `ops` to the smallest subsequence that still triggers a failure
/// matching `target_kind`'s variant name.
#[must_use]
pub fn shrink_failing_trace(
    ops: &[SimOp],
    config: &SimConfig,
    target_kind: &FailureKind,
) -> ShrinkResult {
    let target = target_kind.variant_name();
    let mut best: Vec<SimOp> = ops.to_vec();
    let mut steps_tried: usize = 0;

    best = binary_shrink_prefix(&best, config, target, &mut steps_tried);
    best = eliminate_tx_blocks(&best, config, target, &mut steps_tried);
    best = shrink_batch_inners(&best, config, target, &mut steps_tried);
    best = ddmin(best, |ops| {
        still_fails(ops, config, target, &mut steps_tried)
    });
    best = backward_elimination(&best, config, target, &mut steps_tried);

    ShrinkResult {
        minimized: best,
        steps_tried,
    }
}

/// Shrinks a failing fault-injection [`FaultFailure`] while rejecting any candidate
/// that changes [`FaultSignature`] (`class`, `mode`, `phase`, `op`, `relative_occurrence`,
/// `position`, `side_effect_completed`, or `recovery_op`).
///
/// Recomputes `failure.spec.target_occurrence` to the minimized trace's global
/// occurrence index so the returned `FaultFailure` is directly CLI-replayable.
#[must_use]
pub fn shrink_fault_failure(failure: &FaultFailure, config: &FaultRunConfig) -> FaultShrinkResult {
    let target_sig = &failure.signature;
    let anchor_orig = failure
        .triggered_step
        .min(failure.trace.len().saturating_sub(1));

    // Track (SimOp, is_anchored) pairs so removing prefix items keeps the anchor tracked cleanly.
    let mut best: Vec<(SimOp, bool)> = failure
        .trace
        .iter()
        .enumerate()
        .map(|(i, op)| (op.clone(), i == anchor_orig))
        .collect();
    let mut steps_tried = 0_usize;

    // Pass 1: binary prefix shrink (stopping strictly before the anchor).
    best = binary_shrink_fault_prefix(&best, failure, target_sig, config, &mut steps_tried);

    // Pass 2: remove un-anchored `Begin..Commit/Rollback` spans.
    best = eliminate_unanchored_tx_blocks(&best, failure, target_sig, config, &mut steps_tried);

    best = ddmin(best, |candidate| {
        fault_candidate_matches(candidate, failure, target_sig, config, &mut steps_tried)
    });
    // Pass 3: backward single-op elimination for all un-anchored entries.
    best = backward_fault_elimination(&best, failure, target_sig, config, &mut steps_tried);

    let min_ops: Vec<SimOp> = best.iter().map(|(op, _)| op.clone()).collect();
    let final_anchor = best.iter().position(|(_, a)| *a).unwrap_or(0);

    // Recompute global `--fault-at` occurrence index for standalone replay on the shrunk trace.
    let mut final_spec = failure.spec.clone();
    if let Ok(events) = discover_boundaries(&min_ops, None, config.page_size)
        && let Some(ev) = events.iter().find(|e| {
            e.sim_step == final_anchor
                && e.op == failure.spec.op
                && e.step_occurrence == target_sig.relative_occurrence
        })
    {
        final_spec.target_occurrence = ev.global_occurrence;
    }

    let mut minimized_failure = failure.clone();
    minimized_failure.trace = min_ops;
    minimized_failure.spec = final_spec;
    minimized_failure.triggered_step = final_anchor;

    FaultShrinkResult {
        failure: minimized_failure,
        steps_tried,
    }
}

fn fault_candidate_matches(
    candidate: &[(SimOp, bool)],
    orig_failure: &FaultFailure,
    target_sig: &FaultSignature,
    base_config: &FaultRunConfig,
    tried: &mut usize,
) -> bool {
    let Some(anchor_pos) = candidate.iter().position(|(_, a)| *a) else {
        return false;
    };
    *tried += 1;
    let ops: Vec<SimOp> = candidate.iter().map(|(op, _)| op.clone()).collect();
    if !balanced(&ops) {
        return false;
    }
    let mut spec = orig_failure.spec.clone();
    spec.target_occurrence = target_sig.relative_occurrence;

    let cfg = FaultRunConfig {
        spec,
        step_filter: Some(anchor_pos),
        page_size: base_config.page_size,
        external_sqlite_check: base_config.external_sqlite_check,
    };
    matches!(
        run_fault_scenario(&ops, &cfg),
        Err(f) if f.signature == *target_sig
    )
}

fn binary_shrink_fault_prefix(
    tagged: &[(SimOp, bool)],
    failure: &FaultFailure,
    sig: &FaultSignature,
    config: &FaultRunConfig,
    tried: &mut usize,
) -> Vec<(SimOp, bool)> {
    let mut best = tagged.to_vec();
    let Some(anchor) = best.iter().position(|(_, a)| *a) else {
        return best;
    };
    if anchor == 0 {
        return best;
    }
    let mut lo = 1_usize;
    let mut hi = anchor;
    while lo <= hi {
        let mid = lo + (hi - lo) / 2;
        let cand = best[mid..].to_vec();
        if fault_candidate_matches(&cand, failure, sig, config, tried) {
            best = cand;
            let new_anchor = best.iter().position(|(_, a)| *a).unwrap_or(0);
            if new_anchor == 0 {
                break;
            }
            hi = new_anchor;
            lo = 1;
        } else {
            hi = mid.saturating_sub(1);
            if mid == 0 {
                break;
            }
        }
    }
    best
}

fn eliminate_unanchored_tx_blocks(
    tagged: &[(SimOp, bool)],
    failure: &FaultFailure,
    sig: &FaultSignature,
    config: &FaultRunConfig,
    tried: &mut usize,
) -> Vec<(SimOp, bool)> {
    let mut best = tagged.to_vec();
    let mut i = 0_usize;
    while i < best.len() {
        if matches!(best[i].0, SimOp::Begin)
            && !best[i].1
            && let Some(rel_end) = best[i + 1..]
                .iter()
                .position(|(op, _)| matches!(op, SimOp::Commit | SimOp::Rollback))
        {
            let close_idx = i + 1 + rel_end;
            let contains_anchor = best[i..=close_idx].iter().any(|(_, a)| *a);
            if !contains_anchor {
                let mut cand = Vec::with_capacity(best.len());
                cand.extend_from_slice(&best[..i]);
                cand.extend_from_slice(&best[close_idx + 1..]);
                if fault_candidate_matches(&cand, failure, sig, config, tried) {
                    best = cand;
                    continue;
                }
            }
        }
        i += 1;
    }
    best
}

fn backward_fault_elimination(
    tagged: &[(SimOp, bool)],
    failure: &FaultFailure,
    sig: &FaultSignature,
    config: &FaultRunConfig,
    tried: &mut usize,
) -> Vec<(SimOp, bool)> {
    let mut best = tagged.to_vec();
    let mut i = best.len();
    while i > 0 {
        i -= 1;
        if best[i].1 || best.len() <= 1 {
            continue;
        }
        let mut cand = best.clone();
        cand.remove(i);
        if fault_candidate_matches(&cand, failure, sig, config, tried) {
            best = cand;
        }
    }
    best
}

// ---------------------------------------------------------------------------
// Non-fault Differential Shrinker Passes
// ---------------------------------------------------------------------------

fn still_fails(candidate: &[SimOp], config: &SimConfig, target: &str, tried: &mut usize) -> bool {
    *tried += 1;
    if !balanced(candidate) {
        return false;
    }
    let seq = SHRINK_SEQ.fetch_add(1, Ordering::Relaxed);
    let result = match config.mode {
        StoreMode::Memory => {
            let mut b = InMemoryBackend::new();
            replay_trace(candidate, config, &mut b)
        }
        StoreMode::Disk => {
            let dir = std::env::temp_dir()
                .join(format!("sqlite-sim-shrink-{}-{seq}", std::process::id()));
            let mut b = DiskBackend::new(dir);
            replay_trace(candidate, config, &mut b)
        }
    };
    matches!(result, Err(failure) if failure.kind.variant_name() == target)
}

fn binary_shrink_prefix(
    ops: &[SimOp],
    config: &SimConfig,
    target: &str,
    tried: &mut usize,
) -> Vec<SimOp> {
    let mut best = ops.to_vec();
    let mut lo = 1_usize;
    let mut hi = best.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let candidate = best[mid..].to_vec();
        if !candidate.is_empty() && still_fails(&candidate, config, target, tried) {
            best = candidate;
            hi = best.len();
            lo = 1;
        } else {
            hi = mid;
        }
    }
    best
}

fn eliminate_tx_blocks(
    ops: &[SimOp],
    config: &SimConfig,
    target: &str,
    tried: &mut usize,
) -> Vec<SimOp> {
    let mut best = ops.to_vec();
    let mut i = 0_usize;
    while i < best.len() {
        if matches!(best[i], SimOp::Begin)
            && let Some(rel_end) = best[i + 1..]
                .iter()
                .position(|op| matches!(op, SimOp::Commit | SimOp::Rollback))
        {
            let close_idx = i + 1 + rel_end;
            let mut candidate = Vec::with_capacity(best.len());
            candidate.extend_from_slice(&best[..i]);
            candidate.extend_from_slice(&best[close_idx + 1..]);
            if !candidate.is_empty() && still_fails(&candidate, config, target, tried) {
                best = candidate;
                continue;
            }
        }
        i += 1;
    }
    best
}

fn backward_elimination(
    ops: &[SimOp],
    config: &SimConfig,
    target: &str,
    tried: &mut usize,
) -> Vec<SimOp> {
    let mut best = ops.to_vec();
    let mut i = best.len();
    while i > 0 {
        i -= 1;
        if best.len() <= 1 {
            break;
        }
        let mut candidate = best.clone();
        candidate.remove(i);
        if still_fails(&candidate, config, target, tried) {
            best = candidate;
        }
    }
    best
}

fn shrink_batch_inners(
    ops: &[SimOp],
    config: &SimConfig,
    target: &str,
    tried: &mut usize,
) -> Vec<SimOp> {
    let mut best = ops.to_vec();
    for i in 0..best.len() {
        if let SimOp::WithTransactionBatch {
            ops: inner,
            abort_intentionally,
        } = &best[i]
            && inner.len() > 1
        {
            let shrunk_inner = backward_elimination(inner, config, target, tried);
            if shrunk_inner.len() < inner.len() {
                let mut candidate = best.clone();
                candidate[i] = SimOp::WithTransactionBatch {
                    ops: shrunk_inner,
                    abort_intentionally: *abort_intentionally,
                };
                if still_fails(&candidate, config, target, tried) {
                    best = candidate;
                }
            }
        }
    }
    best
}

// Test complements of progressively smaller chunks. The replay predicate
// retains the fault anchor and exact signature in the fault-injection path.
fn ddmin<T: Clone>(mut trace: Vec<T>, mut reproduces: impl FnMut(&[T]) -> bool) -> Vec<T> {
    let mut parts = 2;
    while trace.len() > 1 {
        let width = trace.len().div_ceil(parts);
        let mut reduced = false;
        for start in (0..trace.len()).step_by(width) {
            let mut trial = trace.clone();
            trial.drain(start..(start + width).min(trace.len()));
            if reproduces(&trial) {
                trace = trial;
                parts = parts.saturating_sub(1).max(2);
                reduced = true;
                break;
            }
        }
        if !reduced {
            if parts >= trace.len() {
                break;
            }
            parts = (parts * 2).min(trace.len());
        }
    }
    trace
}
// Do not turn an anchored failure into a syntax or transaction-state error
// by dropping just half of a transaction or savepoint.
fn balanced(ops: &[SimOp]) -> bool {
    let mut transaction = false;
    let mut saves = Vec::new();
    for op in ops {
        match op {
            SimOp::Begin => {
                if transaction || !saves.is_empty() {
                    return false;
                }
                transaction = true;
            }
            SimOp::Commit | SimOp::Rollback => {
                if !transaction && saves.is_empty() {
                    return false;
                }
                transaction = false;
                saves.clear();
            }
            SimOp::ExecSql { sql, .. } => {
                let upper = sql.trim().trim_end_matches(';').to_ascii_uppercase();
                let words = upper.split_whitespace().collect::<Vec<_>>();
                match words.as_slice() {
                    ["SAVEPOINT", name] => saves.push((*name).to_owned()),
                    ["RELEASE", name]
                    | ["RELEASE", "SAVEPOINT", name]
                    | ["ROLLBACK", "TO", name]
                    | ["ROLLBACK", "TO", "SAVEPOINT", name] => {
                        let Some(i) = saves.iter().rposition(|s| s == name) else {
                            return false;
                        };
                        saves.truncate(i + usize::from(words[0] == "ROLLBACK"));
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    !transaction && saves.is_empty()
}
#[test]
fn minimize_wal_savepoint_failure() {
    use crate::op::ParityPolicy;
    let sql = |s: &str| SimOp::ExecSql {
        sql: s.into(),
        policy: ParityPolicy::Strict,
    };
    let mut trace = vec![
        sql("PRAGMA journal_mode=WAL"),
        SimOp::Begin,
        sql("SAVEPOINT outer"),
    ];
    for _ in 0..8 {
        trace.extend([
            sql("SAVEPOINT inner"),
            sql("SELECT 1"),
            sql("ROLLBACK TO inner"),
            sql("RELEASE inner"),
        ]);
    }
    trace.extend([
        sql("SELECT 2"),
        sql("SELECT 3"),
        sql("SELECT 4"),
        sql("RELEASE outer"),
        SimOp::Commit,
    ]);
    assert_eq!(trace.len(), 40);
    // Synthetic fault on committing a WAL transaction which released "outer".
    let reproduce = |ops: &[SimOp]| {
        if !balanced(ops) {
            return None;
        }
        let mut wal = false;
        let mut in_tx = false;
        let mut released = false;
        for op in ops {
            match op {
                SimOp::Begin => {
                    in_tx = true;
                    released = false;
                }
                SimOp::ExecSql { sql, .. } if sql == "PRAGMA journal_mode=WAL" => wal = true,
                SimOp::ExecSql { sql, .. } if sql == "RELEASE outer" && in_tx => released = true,
                SimOp::Commit if wal && released => return Some(("wal-sync", "outer", 1)),
                SimOp::Commit | SimOp::Rollback => in_tx = false,
                _ => {}
            }
        }
        None
    };
    let signature = reproduce(&trace).unwrap();
    let reduced = ddmin(trace, |ops| reproduce(ops) == Some(signature));
    assert_eq!(reproduce(&reduced), Some(signature));
    assert_eq!(reduced.len(), 5);
}
