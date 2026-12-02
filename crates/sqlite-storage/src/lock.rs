//! SQLite 5-state file locking (`UNLOCKED`, `SHARED`, `RESERVED`, `PENDING`, `EXCLUSIVE`)
//! with both single-process coordination and cross-process OS file locks.

use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::StorageError;

/// SQLite's five rollback-mode locking states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum LockLevel {
    /// No lock is held; neither reads nor writes are permitted.
    Unlocked = 0,
    /// Shared read lock; multiple readers may coexist with at most one `Reserved` writer.
    Shared = 1,
    /// Writer intent lock; serializes writers while allowing concurrent `Shared` readers.
    Reserved = 2,
    /// Exclusive-acquisition gate; blocks new `Shared` readers while draining existing ones.
    Pending = 3,
    /// Full exclusive lock required before overwriting database pages.
    Exclusive = 4,
}

/// Identifies a lockable database resource within the in-process lock registry.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum LockKey {
    File(PathBuf),
    Memory(u64),
}

#[derive(Debug, Default)]
struct ResourceLockState {
    handles: HashMap<u64, LockLevel>,
    os_lock: Option<LockLevel>,
    os_holder: Option<File>,
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static LOCK_REGISTRY: OnceLock<Mutex<HashMap<LockKey, ResourceLockState>>> = OnceLock::new();

fn registry() -> &'static Mutex<HashMap<LockKey, ResourceLockState>> {
    LOCK_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(crate) fn next_lock_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

/// Coordinates 5-state locking across handles in this process and (when backed
/// by a [`File`]) across OS processes via `std::fs::File` locks.
pub(crate) fn transition_lock(
    key: &LockKey,
    handle_id: u64,
    target: LockLevel,
    os_file: Option<&File>,
) -> Result<LockLevel, StorageError> {
    let mut reg = registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let state = reg.entry(key.clone()).or_default();
    let current = state
        .handles
        .get(&handle_id)
        .copied()
        .unwrap_or(LockLevel::Unlocked);

    if current == target {
        return Ok(current);
    }

    if target > current {
        validate_escalation(state, handle_id, current, target)?;
    }

    if target == LockLevel::Unlocked {
        state.handles.remove(&handle_id);
    } else {
        state.handles.insert(handle_id, target);
    }

    let desired_os = compute_aggregate_os_lock(&state.handles);
    if desired_os != state.os_lock {
        if let Err(err) = reconcile_os_lock(state, desired_os, os_file) {
            if current == LockLevel::Unlocked {
                state.handles.remove(&handle_id);
            } else {
                state.handles.insert(handle_id, current);
            }
            return Err(err);
        }
        state.os_lock = desired_os;
    }

    if state.handles.is_empty() && state.os_lock.is_none() {
        reg.remove(key);
    }

    Ok(target)
}

fn validate_escalation(
    state: &ResourceLockState,
    handle_id: u64,
    current: LockLevel,
    target: LockLevel,
) -> Result<(), StorageError> {
    match target {
        LockLevel::Unlocked => Ok(()),
        LockLevel::Shared => {
            if state
                .handles
                .iter()
                .any(|(&id, &lvl)| id != handle_id && lvl >= LockLevel::Pending)
            {
                return Err(StorageError::Busy);
            }
            Ok(())
        }
        LockLevel::Reserved => {
            if current < LockLevel::Shared {
                return Err(StorageError::InvalidLockTransition {
                    from: current,
                    to: target,
                });
            }
            if state
                .handles
                .iter()
                .any(|(&id, &lvl)| id != handle_id && lvl >= LockLevel::Reserved)
            {
                return Err(StorageError::Busy);
            }
            Ok(())
        }
        LockLevel::Pending => {
            if current < LockLevel::Shared {
                return Err(StorageError::InvalidLockTransition {
                    from: current,
                    to: target,
                });
            }
            if state
                .handles
                .iter()
                .any(|(&id, &lvl)| id != handle_id && lvl >= LockLevel::Reserved)
            {
                return Err(StorageError::Busy);
            }
            Ok(())
        }
        LockLevel::Exclusive => {
            if current < LockLevel::Shared {
                return Err(StorageError::InvalidLockTransition {
                    from: current,
                    to: target,
                });
            }
            if state
                .handles
                .iter()
                .any(|(&id, &lvl)| id != handle_id && lvl >= LockLevel::Shared)
            {
                return Err(StorageError::Busy);
            }
            Ok(())
        }
    }
}

fn compute_aggregate_os_lock(handles: &HashMap<u64, LockLevel>) -> Option<LockLevel> {
    let max = handles.values().copied().max()?;
    if max >= LockLevel::Exclusive {
        Some(LockLevel::Exclusive)
    } else if max >= LockLevel::Shared {
        Some(LockLevel::Shared)
    } else {
        None
    }
}

fn reconcile_os_lock(
    state: &mut ResourceLockState,
    desired_os: Option<LockLevel>,
    caller_file: Option<&File>,
) -> Result<(), StorageError> {
    match (state.os_lock, desired_os) {
        (None, Some(LockLevel::Shared)) => {
            let Some(file) = caller_file else {
                return Ok(());
            };
            let holder = file.try_clone()?;
            map_try_lock(holder.try_lock_shared())?;
            state.os_holder = Some(holder);
            Ok(())
        }
        (None, Some(LockLevel::Exclusive)) => {
            let Some(file) = caller_file else {
                return Ok(());
            };
            let holder = file.try_clone()?;
            map_try_lock(holder.try_lock())?;
            state.os_holder = Some(holder);
            Ok(())
        }
        (Some(LockLevel::Shared), Some(LockLevel::Exclusive)) => {
            let Some(old_holder) = state.os_holder.take() else {
                return Ok(());
            };
            old_holder.unlock()?;
            if let Some(file) = caller_file {
                let new_holder = file.try_clone()?;
                if let Err(err) = map_try_lock(new_holder.try_lock()) {
                    let _ = old_holder.try_lock_shared();
                    state.os_holder = Some(old_holder);
                    return Err(err);
                }
                state.os_holder = Some(new_holder);
                Ok(())
            } else {
                if let Err(err) = map_try_lock(old_holder.try_lock()) {
                    let _ = old_holder.try_lock_shared();
                    state.os_holder = Some(old_holder);
                    return Err(err);
                }
                state.os_holder = Some(old_holder);
                Ok(())
            }
        }
        (Some(LockLevel::Exclusive), Some(LockLevel::Shared)) => {
            let Some(holder) = state.os_holder.as_ref() else {
                return Ok(());
            };
            holder.unlock()?;
            map_try_lock(holder.try_lock_shared())
        }
        (Some(_), None) => {
            if let Some(holder) = state.os_holder.take() {
                holder.unlock()?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn map_try_lock(res: Result<(), std::fs::TryLockError>) -> Result<(), StorageError> {
    match res {
        Ok(()) => Ok(()),
        Err(std::fs::TryLockError::WouldBlock) => Err(StorageError::Busy),
        Err(std::fs::TryLockError::Error(err)) => Err(StorageError::Io(err)),
    }
}

/// Suspends or restores the whole-file OS shared lock while an in-process WAL
/// checkpoint backfills frames concurrently with in-process `Shared` readers.
///
/// # Errors
///
/// Returns [`StorageError`] if unlocking or re-acquiring the OS lock fails.
pub fn set_wal_checkpoint_os_lock_suspended(
    key: &LockKey,
    caller_file: Option<&File>,
    suspend: bool,
) -> Result<(), StorageError> {
    let mut map = registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(state) = map.get_mut(key) else {
        return Ok(());
    };
    if suspend {
        if state.os_lock == Some(LockLevel::Shared)
            && let Some(holder) = state.os_holder.take()
        {
            holder.unlock()?;
        }
    } else if state.os_lock == Some(LockLevel::Shared)
        && state.os_holder.is_none()
        && let Some(file) = caller_file
    {
        let holder = file.try_clone()?;
        map_try_lock(holder.try_lock_shared())?;
        state.os_holder = Some(holder);
    }
    Ok(())
}

/// Retries `op` on [`StorageError::Busy`] until `timeout` elapses.
///
/// # Errors
///
/// Returns the final [`StorageError`] once `timeout` expires or a non-`Busy` error occurs.
pub(crate) fn retry_on_busy<T, F>(timeout: Duration, mut op: F) -> Result<T, StorageError>
where
    F: FnMut() -> Result<T, StorageError>,
{
    let start = Instant::now();
    let mut backoff = Duration::from_millis(1);
    loop {
        match op() {
            Ok(val) => return Ok(val),
            Err(StorageError::Busy) if start.elapsed() < timeout => {
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_millis(10));
            }
            Err(err) => return Err(err),
        }
    }
}
