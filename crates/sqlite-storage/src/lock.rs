//! SQLite 5-state file locking (`UNLOCKED`, `SHARED`, `RESERVED`, `PENDING`, `EXCLUSIVE`)
//! with both single-process coordination and cross-process OS file locks.
//!
//! ## Concurrency & Interoperability Scope (`#![forbid(unsafe_code)]`)
//!
//! Because `sqlite-storage` enforces `#![forbid(unsafe_code)]` and uses `std`-only whole-file
//! OS locks (`std::fs::File::lock` / `lock_shared` / `try_lock` / `try_lock_shared`), live
//! concurrent multi-process access is guaranteed for `sqlite-rs <-> sqlite-rs` processes, while
//! `sqlite-rs <-> upstream sqlite3` interoperability is quiescent/serialized (on Unix, `flock`
//! and SQLite's POSIX `fcntl` byte-range locks live in separate kernel lock tables and do not
//! interlock).

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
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
    res_holder: Option<File>,
    pen_holder: Option<File>,
    wal_writer_owner: Option<u64>,
    wal_epoch: u64,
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
    #[cfg(windows)] pending_probe: Option<&mut Option<File>>,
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
        if let Err(err) = reconcile_os_lock(
            key,
            state,
            desired_os,
            os_file,
            #[cfg(windows)]
            pending_probe,
        ) {
            if state.os_lock.is_none() || current == LockLevel::Unlocked {
                state.handles.remove(&handle_id);
            } else {
                state.handles.insert(handle_id, current);
            }
            return Err(err);
        }
        state.os_lock = desired_os;
    }

    if state.handles.is_empty() && state.os_lock.is_none() && state.wal_writer_owner.is_none() {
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
    if max == LockLevel::Unlocked {
        None
    } else {
        Some(max)
    }
}

fn reserved_lock_path_for(db_path: &Path) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push("-res-lck");
    PathBuf::from(os)
}

fn pending_lock_path_for(db_path: &Path) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push("-pen-lck");
    PathBuf::from(os)
}

fn probe_pending_absent(
    db_path: &Path,
    #[cfg(windows)] slot: Option<&mut Option<File>>,
) -> Result<(), StorageError> {
    #[cfg(windows)]
    if let Some(probe) = slot.as_deref().and_then(Option::as_ref) {
        return check_pending(probe);
    }
    let pen_path = pending_lock_path_for(db_path);
    let mut options = OpenOptions::new();
    options.read(true);
    // Windows keeps this sidecar between transactions. Deny replacement while
    // the handle is cached, but allow writers to open and exclusively lock it.
    // Unix writers unlink it on release, so always resolve the current inode.
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(0x1 | 0x2); // FILE_SHARE_READ | FILE_SHARE_WRITE
    }
    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::with_write_profile_mut(|p| p.read_path.sidecar_opens += 1);
    let probe = match options.open(&pen_path) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(map_lck_io_err(&pen_path, err)),
    };
    check_pending(&probe)?;
    #[cfg(windows)]
    if let Some(slot) = slot {
        *slot = Some(probe);
    }
    Ok(())
}

fn check_pending(probe: &File) -> Result<(), StorageError> {
    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::with_write_profile_mut(|p| p.read_path.os_locks += 1);
    map_try_lock(probe.try_lock_shared())?;
    probe.unlock()?;
    Ok(())
}

fn release_sidecar_lock(holder: File, path: Option<&Path>) {
    #[cfg(unix)]
    {
        if let Some(p) = path {
            let _ = std::fs::remove_file(p);
        }
        let _ = holder.unlock();
        drop(holder);
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        let _ = holder.unlock();
        drop(holder);
    }
}

fn acquire_sidecar_exclusive(path: &Path) -> Result<File, StorageError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        for _ in 0..16 {
            let opened = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)?;
            let meta = opened.metadata()?;
            map_try_lock(opened.try_lock())?;
            let expected = (meta.dev(), meta.ino());
            if let Ok(path_meta) = std::fs::metadata(path)
                && expected == (path_meta.dev(), path_meta.ino())
            {
                return Ok(opened);
            }
            let _ = opened.unlock();
        }
        Err(StorageError::Busy)
    }
    #[cfg(not(unix))]
    {
        let opened = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(|err| map_lck_io_err(path, err))?;
        map_try_lock(opened.try_lock())?;
        Ok(opened)
    }
}

#[allow(clippy::too_many_lines)]
fn reconcile_os_lock(
    key: &LockKey,
    state: &mut ResourceLockState,
    desired_os: Option<LockLevel>,
    caller_file: Option<&File>,
    #[cfg(windows)] pending_probe: Option<&mut Option<File>>,
) -> Result<(), StorageError> {
    let prev_os = state.os_lock;
    if desired_os.is_none() {
        if let Some(holder) = state.os_holder.take() {
            holder.unlock()?;
        }
        if let Some(pen) = state.pen_holder.take() {
            let path = match key {
                LockKey::File(db_path) => Some(pending_lock_path_for(db_path)),
                LockKey::Memory(_) => None,
            };
            release_sidecar_lock(pen, path.as_deref());
        }
        if let Some(res) = state.res_holder.take() {
            let path = match key {
                LockKey::File(db_path) => Some(reserved_lock_path_for(db_path)),
                LockKey::Memory(_) => None,
            };
            release_sidecar_lock(res, path.as_deref());
        }
        return Ok(());
    }

    let Some(file) = caller_file else {
        return Ok(());
    };

    let want_res = desired_os >= Some(LockLevel::Reserved);
    let want_pen = desired_os >= Some(LockLevel::Pending);
    let want_excl = desired_os == Some(LockLevel::Exclusive);

    if desired_os > prev_os {
        let mut acquired_shared = false;
        let mut acquired_res = false;
        let mut acquired_pen = false;

        if prev_os.is_none() {
            if state.pen_holder.is_none()
                && let LockKey::File(db_path) = key
            {
                #[cfg(feature = "write-profile")]
                let pending_at = std::time::Instant::now();
                probe_pending_absent(
                    db_path,
                    #[cfg(windows)]
                    pending_probe,
                )?;
                #[cfg(feature = "write-profile")]
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.read_path.pending_ns += pending_at.elapsed().as_nanos();
                });
            }
            let holder = file.try_clone()?;
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| p.read_path.os_locks += 1);
            map_try_lock(holder.try_lock_shared())?;
            state.os_holder = Some(holder);
            acquired_shared = true;
        }

        if want_res
            && state.res_holder.is_none()
            && let LockKey::File(db_path) = key
        {
            match acquire_sidecar_exclusive(&reserved_lock_path_for(db_path)) {
                Ok(res_file) => {
                    state.res_holder = Some(res_file);
                    acquired_res = true;
                }
                Err(err) => {
                    if acquired_shared && let Some(holder) = state.os_holder.take() {
                        let _ = holder.unlock();
                    }
                    return Err(err);
                }
            }
        }

        if want_pen
            && state.pen_holder.is_none()
            && let LockKey::File(db_path) = key
        {
            match acquire_sidecar_exclusive(&pending_lock_path_for(db_path)) {
                Ok(pen_file) => {
                    state.pen_holder = Some(pen_file);
                    acquired_pen = true;
                }
                Err(err) => {
                    if acquired_res && let Some(res) = state.res_holder.take() {
                        release_sidecar_lock(res, Some(&reserved_lock_path_for(db_path)));
                    }
                    if acquired_shared && let Some(holder) = state.os_holder.take() {
                        let _ = holder.unlock();
                    }
                    return Err(err);
                }
            }
        }

        if want_excl && prev_os != Some(LockLevel::Exclusive) {
            let excl_res = {
                #[cfg(unix)]
                {
                    if let Some(holder) = state.os_holder.as_ref() {
                        map_try_lock(holder.try_lock())
                    } else {
                        let new_holder = file.try_clone()?;
                        map_try_lock(new_holder.try_lock())?;
                        state.os_holder = Some(new_holder);
                        Ok(())
                    }
                }
                #[cfg(not(unix))]
                {
                    if let Some(old_holder) = state.os_holder.take() {
                        old_holder.unlock()?;
                        let new_holder = file.try_clone()?;
                        if let Err(err) = map_try_lock(new_holder.try_lock()) {
                            if old_holder.try_lock_shared().is_ok() {
                                state.os_holder = Some(old_holder);
                            } else {
                                state.os_lock = None;
                                if let Some(pen) = state.pen_holder.take() {
                                    let path = match key {
                                        LockKey::File(db_path) => {
                                            Some(pending_lock_path_for(db_path))
                                        }
                                        LockKey::Memory(_) => None,
                                    };
                                    release_sidecar_lock(pen, path.as_deref());
                                }
                                if let Some(res) = state.res_holder.take() {
                                    let path = match key {
                                        LockKey::File(db_path) => {
                                            Some(reserved_lock_path_for(db_path))
                                        }
                                        LockKey::Memory(_) => None,
                                    };
                                    release_sidecar_lock(res, path.as_deref());
                                }
                            }
                            Err(err)
                        } else {
                            state.os_holder = Some(new_holder);
                            Ok(())
                        }
                    } else {
                        let new_holder = file.try_clone()?;
                        map_try_lock(new_holder.try_lock())?;
                        state.os_holder = Some(new_holder);
                        Ok(())
                    }
                }
            };
            if let Err(err) = excl_res {
                if acquired_pen && let Some(pen) = state.pen_holder.take() {
                    let path = match key {
                        LockKey::File(db_path) => Some(pending_lock_path_for(db_path)),
                        LockKey::Memory(_) => None,
                    };
                    release_sidecar_lock(pen, path.as_deref());
                }
                if acquired_res && let Some(res) = state.res_holder.take() {
                    let path = match key {
                        LockKey::File(db_path) => Some(reserved_lock_path_for(db_path)),
                        LockKey::Memory(_) => None,
                    };
                    release_sidecar_lock(res, path.as_deref());
                }
                if acquired_shared && let Some(holder) = state.os_holder.take() {
                    let _ = holder.unlock();
                }
                return Err(err);
            }
        }

        return Ok(());
    }

    // Downgrading (Exclusive -> Shared/Reserved/Pending, Pending -> Shared/Reserved, etc.)
    if prev_os == Some(LockLevel::Exclusive) && !want_excl {
        if let Some(holder) = state.os_holder.as_ref() {
            #[cfg(unix)]
            {
                if let Err(err) = map_try_lock(holder.try_lock_shared()) {
                    state.os_holder = None;
                    state.os_lock = None;
                    return Err(err);
                }
            }
            #[cfg(not(unix))]
            {
                holder.unlock()?;
                if let Err(err) = map_try_lock(holder.try_lock_shared()) {
                    state.os_holder = None;
                    state.os_lock = None;
                    return Err(err);
                }
            }
        } else {
            let new_holder = file.try_clone()?;
            if let Err(err) = map_try_lock(new_holder.try_lock_shared()) {
                state.os_lock = None;
                return Err(err);
            }
            state.os_holder = Some(new_holder);
        }
    }
    if !want_pen && let Some(pen) = state.pen_holder.take() {
        let path = match key {
            LockKey::File(db_path) => Some(pending_lock_path_for(db_path)),
            LockKey::Memory(_) => None,
        };
        release_sidecar_lock(pen, path.as_deref());
    }
    if !want_res && let Some(res) = state.res_holder.take() {
        let path = match key {
            LockKey::File(db_path) => Some(reserved_lock_path_for(db_path)),
            LockKey::Memory(_) => None,
        };
        release_sidecar_lock(res, path.as_deref());
    }
    Ok(())
}

fn map_try_lock(res: Result<(), std::fs::TryLockError>) -> Result<(), StorageError> {
    match res {
        Ok(()) => Ok(()),
        Err(std::fs::TryLockError::WouldBlock) => Err(StorageError::Busy),
        Err(std::fs::TryLockError::Error(err)) => Err(StorageError::Io(err)),
    }
}

/// Returns the WAL writer lock sidecar path (`<db>-wal-lck`) for `db_path`.
#[must_use]
pub(crate) fn wal_lock_path_for(db_path: &Path) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push("-wal-lck");
    PathBuf::from(os)
}

/// Acquires the L1 WAL writer/checkpointer lock (`<db>-wal-lck`) without blocking.
pub(crate) fn acquire_wal_writer_lock(
    key: &LockKey,
    handle_id: u64,
    lck_file: Option<&mut Option<File>>,
    #[cfg(unix)] lck_dev_ino: Option<&mut Option<(u64, u64)>>,
) -> Result<(), StorageError> {
    let mut reg = registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let state = reg.entry(key.clone()).or_default();
    if let Some(owner) = state.wal_writer_owner {
        if owner == handle_id {
            return Ok(());
        }
        return Err(StorageError::Busy);
    }

    if let (LockKey::File(db_path), Some(slot)) = (key, lck_file) {
        let lck_path = wal_lock_path_for(db_path);
        #[cfg(unix)]
        let mut dev_ino_slot = lck_dev_ino;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let mut acquired = false;
            for _ in 0..4 {
                if slot.is_none() {
                    let opened = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .create(true)
                        .truncate(false)
                        .open(&lck_path)?;
                    let meta = opened.metadata()?;
                    if let Some(di) = dev_ino_slot.as_deref_mut() {
                        *di = Some((meta.dev(), meta.ino()));
                    }
                    *slot = Some(opened);
                }
                let f = slot.as_ref().expect("opened above");
                map_try_lock(f.try_lock())?;
                let expected = dev_ino_slot.as_deref().and_then(|d| *d);
                match std::fs::metadata(&lck_path) {
                    Ok(path_meta) if expected == Some((path_meta.dev(), path_meta.ino())) => {
                        acquired = true;
                        break;
                    }
                    Ok(_) | Err(_) => {
                        let _ = f.unlock();
                        *slot = None;
                        if let Some(di) = dev_ino_slot.as_deref_mut() {
                            *di = None;
                        }
                    }
                }
            }
            if !acquired {
                return Err(StorageError::Busy);
            }
        }
        #[cfg(not(unix))]
        {
            if slot.is_none() {
                let opened = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&lck_path)
                    .map_err(|err| map_lck_io_err(&lck_path, err))?;
                *slot = Some(opened);
            }
            let f = slot.as_ref().expect("opened above");
            map_try_lock(f.try_lock())?;
        }
    }

    state.wal_writer_owner = Some(handle_id);
    Ok(())
}

/// Releases the L1 WAL writer/checkpointer lock (`<db>-wal-lck`), keeping the
/// cached file handle open for future transactions.
pub(crate) fn release_wal_writer_lock(
    key: &LockKey,
    handle_id: u64,
    lck_file: Option<&File>,
) -> Result<(), StorageError> {
    let mut reg = registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(state) = reg.get_mut(key) else {
        return Ok(());
    };
    if state.wal_writer_owner == Some(handle_id) {
        state.wal_writer_owner = None;
        let unlock_res = lck_file.map_or(Ok(()), std::fs::File::unlock);
        if state.handles.is_empty() && state.os_lock.is_none() && state.wal_writer_owner.is_none() {
            reg.remove(key);
        }
        unlock_res?;
    } else if state.handles.is_empty()
        && state.os_lock.is_none()
        && state.wal_writer_owner.is_none()
    {
        reg.remove(key);
    }
    Ok(())
}

fn map_lck_io_err(path: &Path, err: std::io::Error) -> StorageError {
    #[cfg(windows)]
    if matches!(err.raw_os_error(), Some(32 | 303)) {
        return StorageError::Busy;
    }
    #[cfg(windows)]
    if err.kind() == std::io::ErrorKind::PermissionDenied
        && std::fs::metadata(path).err().is_some_and(|meta_err| {
            matches!(
                meta_err.kind(),
                std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::NotFound
            )
        })
    {
        return StorageError::Busy;
    }
    let _ = path;
    StorageError::Io(err)
}

/// Reads the 8-byte monotonic WAL checkpoint/reset epoch from `<db>-wal-lck` (or in-memory state).
pub(crate) fn read_wal_checkpoint_epoch(
    key: &LockKey,
    lck_file: Option<&File>,
) -> Result<u64, StorageError> {
    match key {
        LockKey::Memory(_) => {
            let reg = registry()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Ok(reg.get(key).map_or(0, |s| s.wal_epoch))
        }
        LockKey::File(db_path) => {
            let lck_path = wal_lock_path_for(db_path);
            #[cfg(feature = "write-profile")]
            if lck_file.is_none() {
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.read_path.sidecar_opens += 1;
                });
            }
            let tmp_file: Option<File>;
            let mut file_ref = match lck_file {
                Some(f) => f,
                None => match File::open(&lck_path) {
                    Ok(f) => {
                        tmp_file = Some(f);
                        tmp_file.as_ref().expect("just set")
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
                    Err(err) => return Err(map_lck_io_err(&lck_path, err)),
                },
            };
            let mut buf = [0_u8; 8];
            file_ref.seek(SeekFrom::Start(0))?;
            let mut total = 0;
            while total < buf.len() {
                #[cfg(feature = "write-profile")]
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.read_path.file_reads += 1;
                });
                match file_ref.read(&mut buf[total..]) {
                    Ok(0) => return Ok(0),
                    Ok(n) => total += n,
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(err) => return Err(StorageError::Io(err)),
                }
            }
            Ok(u64::from_le_bytes(buf))
        }
    }
}

/// Increments the 8-byte monotonic WAL checkpoint/reset epoch while holding L1.
pub(crate) fn bump_wal_checkpoint_epoch(
    key: &LockKey,
    lck_file: Option<&mut Option<File>>,
) -> Result<u64, StorageError> {
    match key {
        LockKey::Memory(_) => {
            let mut reg = registry()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = reg.entry(key.clone()).or_default();
            state.wal_epoch = state.wal_epoch.wrapping_add(1).max(1);
            Ok(state.wal_epoch)
        }
        LockKey::File(db_path) => {
            let Some(slot) = lck_file else {
                return Ok(0);
            };
            if slot.is_none() {
                let lck_path = wal_lock_path_for(db_path);
                let opened = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&lck_path)
                    .map_err(|err| map_lck_io_err(&lck_path, err))?;
                *slot = Some(opened);
            }
            let f = slot.as_mut().expect("opened above");
            let mut buf = [0_u8; 8];
            f.seek(SeekFrom::Start(0))?;
            let mut total = 0;
            let curr = loop {
                if total == buf.len() {
                    break u64::from_le_bytes(buf);
                }
                match f.read(&mut buf[total..]) {
                    Ok(0) => break 0,
                    Ok(n) => total += n,
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(err) => return Err(StorageError::Io(err)),
                }
            };
            let next = curr.wrapping_add(1).max(1);
            f.seek(SeekFrom::Start(0))?;
            f.write_all(&next.to_le_bytes())?;
            Ok(next)
        }
    }
}

/// Probes inside the in-process lock-table mutex whether any external OS process
/// holds a `Shared` lock on `<db>` without leaving `<db>` unprotected across I/O.
pub(crate) fn has_external_shared_readers(
    key: &LockKey,
    caller_file: Option<&File>,
) -> Result<bool, StorageError> {
    let mut reg = registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(state) = reg.get_mut(key) else {
        return Ok(false);
    };
    match state.os_lock {
        Some(LockLevel::Exclusive) => Ok(false),
        Some(LockLevel::Shared | LockLevel::Reserved | LockLevel::Pending) => {
            let Some(holder) = state.os_holder.take() else {
                let Some(file) = caller_file else {
                    return Ok(false);
                };
                return match file.try_lock() {
                    Ok(()) => {
                        let _ = file.unlock();
                        Ok(false)
                    }
                    Err(std::fs::TryLockError::WouldBlock) => Ok(true),
                    Err(std::fs::TryLockError::Error(err)) => Err(StorageError::Io(err)),
                };
            };
            holder.unlock()?;
            let external = match holder.try_lock() {
                Ok(()) => {
                    let _ = holder.unlock();
                    false
                }
                Err(std::fs::TryLockError::WouldBlock) => true,
                Err(std::fs::TryLockError::Error(err)) => {
                    let _ = holder.try_lock_shared();
                    state.os_holder = Some(holder);
                    return Err(StorageError::Io(err));
                }
            };
            map_try_lock(holder.try_lock_shared())?;
            state.os_holder = Some(holder);
            Ok(external)
        }
        Some(LockLevel::Unlocked) | None => {
            let Some(file) = caller_file else {
                return Ok(false);
            };
            match file.try_lock() {
                Ok(()) => {
                    let _ = file.unlock();
                    Ok(false)
                }
                Err(std::fs::TryLockError::WouldBlock) => Ok(true),
                Err(std::fs::TryLockError::Error(err)) => Err(StorageError::Io(err)),
            }
        }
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
        if matches!(
            state.os_lock,
            Some(LockLevel::Shared | LockLevel::Reserved | LockLevel::Pending)
        ) && let Some(holder) = state.os_holder.take()
        {
            holder.unlock()?;
        }
    } else if matches!(
        state.os_lock,
        Some(LockLevel::Shared | LockLevel::Reserved | LockLevel::Pending)
    ) && state.os_holder.is_none()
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
    if timeout.is_zero() || cfg!(target_arch = "wasm32") {
        return op();
    }
    let start = Instant::now();
    let mut backoff = Duration::from_millis(1);
    loop {
        match op() {
            Ok(val) => return Ok(val),
            Err(StorageError::Busy) if start.elapsed() < timeout => {
                let remaining = timeout.saturating_sub(start.elapsed());
                if remaining.is_zero() {
                    return Err(StorageError::Busy);
                }
                std::thread::sleep(backoff.min(remaining));
                backoff = (backoff * 2).min(Duration::from_millis(10));
            }
            Err(err) => return Err(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconcile_os_lock_during_checkpoint_suspension_acquires_exclusive_os_lock() {
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_lock_suspend_test_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("test.db");
        std::fs::write(&db_path, vec![0_u8; 4096]).unwrap();

        let key = LockKey::File(db_path.clone());
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db_path)
            .unwrap();
        let external = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db_path)
            .unwrap();

        assert_eq!(
            transition_lock(
                &key,
                1,
                LockLevel::Shared,
                Some(&file),
                #[cfg(windows)]
                None
            )
            .unwrap(),
            LockLevel::Shared
        );
        set_wal_checkpoint_os_lock_suspended(&key, Some(&file), true).unwrap();

        // While OS lock is suspended, escalating to Exclusive must still acquire a real OS lock.
        assert_eq!(
            transition_lock(
                &key,
                1,
                LockLevel::Exclusive,
                Some(&file),
                #[cfg(windows)]
                None
            )
            .unwrap(),
            LockLevel::Exclusive
        );
        assert!(matches!(
            external.try_lock_shared(),
            Err(std::fs::TryLockError::WouldBlock)
        ));

        transition_lock(
            &key,
            1,
            LockLevel::Unlocked,
            Some(&file),
            #[cfg(windows)]
            None,
        )
        .unwrap();
        drop(external);
        drop(file);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retry_on_busy_caps_sleep_at_remaining_timeout() {
        let timeout = Duration::from_millis(15);
        let start = Instant::now();
        let err = retry_on_busy::<(), _>(timeout, || Err(StorageError::Busy)).unwrap_err();
        let elapsed = start.elapsed();
        assert!(matches!(err, StorageError::Busy));
        assert!(elapsed >= timeout);
        assert!(
            elapsed < Duration::from_millis(80),
            "retry_on_busy overslept: {elapsed:?}"
        );
    }
}
