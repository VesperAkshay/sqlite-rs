//! Delta-debugging trace shrinker that minimizes failing [`SimOp`] traces
//! to a small reproducer while preserving the original [`FailureKind`] variant.

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::backend::{DiskBackend, InMemoryBackend};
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

    // Pass 1: binary-search prefix truncation.
    best = binary_shrink_prefix(&best, config, target, &mut steps_tried);

    // Pass 2: remove whole transaction spans (BEGIN..COMMIT/ROLLBACK) cleanly.
    best = eliminate_tx_blocks(&best, config, target, &mut steps_tried);

    // Pass 3: shrink WithTransactionBatch inner slices.
    best = shrink_batch_inners(&best, config, target, &mut steps_tried);

    // Pass 4: single-op backward elimination.
    best = backward_elimination(&best, config, target, &mut steps_tried);

    ShrinkResult {
        minimized: best,
        steps_tried,
    }
}

fn still_fails(candidate: &[SimOp], config: &SimConfig, target: &str, tried: &mut usize) -> bool {
    *tried += 1;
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
