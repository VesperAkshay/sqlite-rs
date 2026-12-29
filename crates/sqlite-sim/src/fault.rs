//! Deterministic storage fault injection, three-level durability modeling,
//! volatile/durable crash-image construction, and `Before`/`After` side-effect
//! boundaries for `PageStore` and `JournalStore`.
//!
//! # Three-Level Durability Contract
//!
//! This module explicitly distinguishes three levels of durability:
//! 1. **Operation completion**: The underlying `PageStore` or `JournalStore`
//!    method returned `Ok(...)` (e.g. an OS `write`, `sync`, or `unlink`).
//! 2. **Simulator durable state (`FileBufferModel::durable`)**: The deterministic
//!    crash-image state modeled by `FaultController`. Completed `sync()` calls
//!    persist bytes. Directory sync independently persists names, including
//!    unlinks. `DropUnsynced` restores the last synced name and inode.
//! 3. **Physical filesystem durability**: Real OS and filesystem guarantees
//!    (for example, parent-directory `fsync` after `unlink` or hardware write
//!    reordering on power loss). **N3.2 enforces a deterministic simulator
//!    durability contract and does NOT equate API `unlink`/`remove` completion
//!    with guaranteed physical power-loss durability across all filesystems.**

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use sqlite_journal::{
    JournalError, JournalStore, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WalError, WalStore,
    decode_journal_header,
};
use sqlite_storage::{
    LockLevel, LockableStore, PageId, PageSize, PageStore, StorageError, WritablePageStore,
};
use sqlite_types::DatabaseHeader;

// ---------------------------------------------------------------------------
// Enums & Specs
// ---------------------------------------------------------------------------

/// Injectable `PageStore` and `JournalStore` operation boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FaultOp {
    /// `PageStore::read_page`
    StoreReadPage,
    /// `WritablePageStore::write_page`
    StoreWritePage,
    /// `WritablePageStore::write_contiguous_pages`
    StoreWriteContiguous,
    /// `WritablePageStore::allocate_pages`
    StoreAllocatePages,
    /// `WritablePageStore::truncate_pages`
    StoreTruncatePages,
    /// `WritablePageStore::sync`
    StoreSync,
    /// `WritablePageStore::sync_parent_dir`.
    StoreDirSync,
    /// `JournalStore::create_with_header`
    JournalCreate,
    /// `JournalStore::append`
    JournalAppend,
    /// `JournalStore::write_at_start`
    JournalWriteAtStart,
    /// `JournalStore::sync`
    JournalSync,
    /// `JournalStore::sync_dir`.
    JournalDirSync,
    /// `JournalStore::remove`
    JournalRemove,
    /// `JournalStore::read_all`
    JournalReadAll,
    /// `WalStore::write_header`
    WalWriteHeader,
    /// `WalStore::write_frames_at`
    WalWriteFrames,
    /// `WalStore::sync`
    WalSync,
    /// `WalStore::sync_dir`.
    WalDirSync,
    /// `WalStore::truncate`
    WalTruncate,
    /// `WalStore::remove`
    WalRemove,
    /// `WalStore::read_header`
    WalReadHeader,
    /// `WalStore::read_frame_payload_into`
    WalReadFrame,
    /// `WalStore::read_range`
    WalReadRange,
}

impl FaultOp {
    /// Returns all injectable boundary variants in canonical order.
    #[must_use]
    pub const fn all() -> [Self; 23] {
        [
            Self::StoreReadPage,
            Self::StoreWritePage,
            Self::StoreWriteContiguous,
            Self::StoreAllocatePages,
            Self::StoreTruncatePages,
            Self::StoreSync,
            Self::StoreDirSync,
            Self::JournalCreate,
            Self::JournalAppend,
            Self::JournalWriteAtStart,
            Self::JournalSync,
            Self::JournalDirSync,
            Self::JournalRemove,
            Self::JournalReadAll,
            Self::WalWriteHeader,
            Self::WalWriteFrames,
            Self::WalSync,
            Self::WalDirSync,
            Self::WalTruncate,
            Self::WalRemove,
            Self::WalReadHeader,
            Self::WalReadFrame,
            Self::WalReadRange,
        ]
    }

    /// Returns the CLI slug for this operation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StoreReadPage => "store-read",
            Self::StoreWritePage => "store-write",
            Self::StoreWriteContiguous => "store-write-contiguous",
            Self::StoreAllocatePages => "store-alloc",
            Self::StoreTruncatePages => "store-truncate",
            Self::StoreSync => "store-sync",
            Self::StoreDirSync => "store-dir-sync",
            Self::JournalCreate => "journal-create",
            Self::JournalAppend => "journal-append",
            Self::JournalWriteAtStart => "journal-write-start",
            Self::JournalSync => "journal-sync",
            Self::JournalDirSync => "journal-dir-sync",
            Self::JournalRemove => "journal-remove",
            Self::JournalReadAll => "journal-read",
            Self::WalWriteHeader => "wal-write-header",
            Self::WalWriteFrames => "wal-write-frames",
            Self::WalSync => "wal-sync",
            Self::WalDirSync => "wal-dir-sync",
            Self::WalTruncate => "wal-truncate",
            Self::WalRemove => "wal-remove",
            Self::WalReadHeader => "wal-read-header",
            Self::WalReadFrame => "wal-read-frame",
            Self::WalReadRange => "wal-read-range",
        }
    }
}

impl fmt::Display for FaultOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for FaultOp {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "store-read" | "store_read" | "read-page" => Ok(Self::StoreReadPage),
            "store-write" | "store_write" | "write-page" => Ok(Self::StoreWritePage),
            "store-write-contiguous" | "store_write_contiguous" | "write-contiguous" => {
                Ok(Self::StoreWriteContiguous)
            }
            "store-alloc" | "store_alloc" | "allocate-pages" => Ok(Self::StoreAllocatePages),
            "store-truncate" | "store_truncate" | "truncate-pages" => Ok(Self::StoreTruncatePages),
            "store-sync" | "store_sync" => Ok(Self::StoreSync),
            "store-dir-sync" | "store_dir_sync" => Ok(Self::StoreDirSync),
            "journal-create" | "journal_create" | "create" => Ok(Self::JournalCreate),
            "journal-append" | "journal_append" | "append" => Ok(Self::JournalAppend),
            "journal-write-start" | "journal_write_at_start" | "write-at-start" => {
                Ok(Self::JournalWriteAtStart)
            }
            "journal-sync" | "journal_sync" => Ok(Self::JournalSync),
            "journal-dir-sync" | "journal_dir_sync" => Ok(Self::JournalDirSync),
            "journal-remove" | "journal_remove" | "remove" => Ok(Self::JournalRemove),
            "journal-read" | "journal_read" | "read-all" => Ok(Self::JournalReadAll),
            "wal-write-header" | "wal_write_header" => Ok(Self::WalWriteHeader),
            "wal-write-frames" | "wal_write_frames" => Ok(Self::WalWriteFrames),
            "wal-sync" | "wal_sync" => Ok(Self::WalSync),
            "wal-dir-sync" | "wal_dir_sync" => Ok(Self::WalDirSync),
            "wal-truncate" | "wal_truncate" => Ok(Self::WalTruncate),
            "wal-remove" | "wal_remove" => Ok(Self::WalRemove),
            "wal-read-header" | "wal_read_header" => Ok(Self::WalReadHeader),
            "wal-read-frame" | "wal_read_frame" => Ok(Self::WalReadFrame),
            "wal-read-range" | "wal_read_range" => Ok(Self::WalReadRange),
            other => Err(format!("unknown fault op '{other}'")),
        }
    }
}

/// Fault timing relative to the underlying store/journal side effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FaultPosition {
    /// Inject fault before invoking `inner`; no side effect occurs.
    Before,
    /// Invoke `inner` first (updating volatile/durable state), then inject fault/crash.
    After,
}

impl FaultPosition {
    /// Returns the CLI slug.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Before => "before",
            Self::After => "after",
        }
    }
}

impl FromStr for FaultPosition {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "before" => Ok(Self::Before),
            "after" => Ok(Self::After),
            other => Err(format!("unknown fault position '{other}'")),
        }
    }
}

/// Phase in which a scheduled fault is armed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FaultPhase {
    /// Active workload execution (writes, `VACUUM`, transactions).
    Normal,
    /// Subsequent reopen / `recover_hot_journal` execution.
    Recovery,
}

impl FaultPhase {
    /// Returns the CLI slug.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Recovery => "recovery",
        }
    }
}

impl FromStr for FaultPhase {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "normal" => Ok(Self::Normal),
            "recovery" => Ok(Self::Recovery),
            other => Err(format!("unknown fault phase '{other}'")),
        }
    }
}

/// Simulation fault mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FaultMode {
    /// No fault injection (pure boundary observation when armed).
    None,
    /// Mode A: inject a single transient I/O error (`StorageError::Io` / `JournalError::Io`).
    TransientIo,
    /// Outcome 4: write a torn prefix physically, then return `Err(Io)` on live handle.
    PartialWriteIo,
    /// Mode B (clean crash): abruptly drop handle and reopen strictly from durable image.
    PowerLossCrash,
    /// Mode B (torn/reordered crash): reopen from durable + torn prefix / unsynced subset image.
    TornCrash,
    /// Mode C: crash during normal execution, then crash again during `recover_hot_journal`.
    RecoveryCrash,
}

impl FaultMode {
    /// Returns the CLI slug.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::TransientIo => "io",
            Self::PartialWriteIo => "partial-write-io",
            Self::PowerLossCrash => "crash",
            Self::TornCrash => "torn",
            Self::RecoveryCrash => "recovery-crash",
        }
    }
}

impl FromStr for FaultMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "io" | "transient-io" => Ok(Self::TransientIo),
            "partial-write-io" | "partial_write_io" => Ok(Self::PartialWriteIo),
            "crash" | "power-loss" => Ok(Self::PowerLossCrash),
            "torn" | "torn-crash" => Ok(Self::TornCrash),
            "recovery-crash" | "recovery_crash" => Ok(Self::RecoveryCrash),
            other => Err(format!("unknown fault mode '{other}'")),
        }
    }
}

/// Deterministic crash-image policy controlling unsynced writes upon power loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TornWritePolicy {
    /// Image 1: drop all unsynced volatile writes cleanly (pure `durable` state only).
    DropUnsynced,
    /// Image 2: persist a deterministic bitmask subset of unsynced writes out of order.
    DurablePlusSubset {
        /// Bit `i` enables applying pending write index `i % 64`.
        mask: u64,
    },
    /// Image 3: persist prior unsynced writes plus only a torn byte prefix of the final write.
    DurablePlusTornPrefix {
        /// Maximum number of bytes preserved from the final interrupted write payload.
        keep_bytes: usize,
    },
}

/// Secondary fault injected during the recovery pass in [`FaultMode::RecoveryCrash`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryFaultSpec {
    /// Target operation during recovery.
    pub op: FaultOp,
    /// 1-based occurrence count within the recovery pass.
    pub target_occurrence: usize,
    /// `Before` or `After` underlying recovery side effect.
    pub position: FaultPosition,
    /// Crash image policy applied when recovery itself crashes.
    pub torn_policy: TornWritePolicy,
}

/// Complete deterministic specification of a fault injection run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultSpec {
    /// Mode (`TransientIo`, `PowerLossCrash`, `TornCrash`, `RecoveryCrash`).
    pub mode: FaultMode,
    /// Target operation to fault in the primary pass.
    pub op: FaultOp,
    /// 1-based occurrence count across `phase` (or within `target_step_anchor` when scoped).
    pub target_occurrence: usize,
    /// `Before` or `After` side effect.
    pub position: FaultPosition,
    /// Target phase (`Normal` or `Recovery`).
    pub phase: FaultPhase,
    /// Crash image construction policy for `PowerLossCrash` / `TornCrash` / initial pass.
    pub torn_policy: TornWritePolicy,
    /// Secondary recovery-pass fault for `FaultMode::RecoveryCrash`.
    pub recovery_spec: Option<RecoveryFaultSpec>,
}

impl FaultSpec {
    /// Formats exact CLI flags to deterministically reproduce this fault specification.
    #[must_use]
    pub fn to_cli_args(&self) -> String {
        let mut s = format!(
            "--fault-mode {} --fault-op {} --fault-at {} --fault-position {} --fault-phase {}",
            self.mode.as_str(),
            self.op.as_str(),
            self.target_occurrence,
            self.position.as_str(),
            self.phase.as_str(),
        );
        match self.torn_policy {
            TornWritePolicy::DropUnsynced => {}
            TornWritePolicy::DurablePlusSubset { mask } => {
                use std::fmt::Write as _;
                let _ = write!(s, " --torn-subset 0x{mask:x}");
            }
            TornWritePolicy::DurablePlusTornPrefix { keep_bytes } => {
                use std::fmt::Write as _;
                let _ = write!(s, " --torn-bytes {keep_bytes}");
            }
        }
        if let Some(ref rec) = self.recovery_spec {
            use std::fmt::Write as _;
            let _ = write!(
                s,
                " --recovery-fault-op {} --recovery-fault-at {} --recovery-fault-position {}",
                rec.op.as_str(),
                rec.target_occurrence,
                rec.position.as_str()
            );
        }
        s
    }
}

/// Recorded boundary event from an unfaulted discovery pass (for `--fault-sweep` and anchor mapping).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundaryEvent {
    /// Top-level simulation step index active when this store/journal call occurred.
    pub sim_step: usize,
    /// Which boundary operation ran.
    pub op: FaultOp,
    /// Global 1-based occurrence index of `op` in this run.
    pub global_occurrence: usize,
    /// 1-based occurrence index of `op` within `sim_step`.
    pub step_occurrence: usize,
}

// ---------------------------------------------------------------------------
// Volatile vs Durable File Buffer Model
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum PendingWrite {
    DbWrite {
        offset: usize,
        data: Vec<u8>,
    },
    DbResize {
        new_len: usize,
        page_one_bytes: Vec<u8>,
    },
    DbTruncate {
        new_len: usize,
        restored_p1: Option<Vec<u8>>,
    },
    JournalCreate {
        header: Vec<u8>,
    },
    JournalAppend {
        bytes: Vec<u8>,
    },
    JournalWriteStart {
        bytes: Vec<u8>,
    },
    WalWriteAt {
        offset: usize,
        data: Vec<u8>,
    },
    WalTruncate {
        new_len: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitProtocolStage {
    Idle,
    HotJournalSynced,
    DbSyncedAfterJournal,
    CommitPointCompleted,
    RecoveryPlayback,
}

// A removed inode survives in the last durable directory until the next
// directory sync. A subsequent create with the same name is a different inode.
#[derive(Debug, Clone)]
enum Entry {
    Missing,
    Linked,
    Removed(Vec<u8>),
}
impl Entry {
    fn persisted(exists: bool) -> Self {
        if exists { Self::Linked } else { Self::Missing }
    }
    fn unlink(&mut self, bytes: &mut Option<Vec<u8>>) {
        let old = bytes.take();
        if matches!(self, Self::Linked) {
            *self = Self::Removed(old.unwrap_or_default());
        }
    }
    fn restore(&self, bytes: Option<Vec<u8>>) -> Option<Vec<u8>> {
        match self {
            Self::Missing => None,
            Self::Linked => Some(bytes.unwrap_or_default()),
            Self::Removed(old) => Some(old.clone()),
        }
    }
}

/// Unified byte-oriented model separating unsynced `volatile` writes from `durable`
/// synchronized state for both the database file and its rollback journal.
#[derive(Debug, Clone)]
pub struct FileBufferModel {
    db_linked: bool,
    journal_name: Entry,
    wal_name: Entry,
    durable_db: Vec<u8>,
    volatile_db: Vec<u8>,
    durable_journal: Option<Vec<u8>>,
    volatile_journal: Option<Vec<u8>>,
    durable_wal: Option<Vec<u8>>,
    volatile_wal: Option<Vec<u8>>,
    unsynced_db: Vec<PendingWrite>,
    unsynced_journal: Vec<PendingWrite>,
    unsynced_wal: Vec<PendingWrite>,
    stage: CommitProtocolStage,
}

impl FileBufferModel {
    /// Initializes both durable and volatile buffers identically from persisted initial bytes.
    #[must_use]
    pub fn new(initial_db: Vec<u8>, initial_journal: Option<Vec<u8>>) -> Self {
        Self::new_with_wal(initial_db, initial_journal, None)
    }

    /// Initializes durable and volatile buffers including an optional initial `-wal` image.
    #[must_use]
    pub fn new_with_wal(
        initial_db: Vec<u8>,
        initial_journal: Option<Vec<u8>>,
        initial_wal: Option<Vec<u8>>,
    ) -> Self {
        Self {
            db_linked: !initial_db.is_empty(),
            journal_name: Entry::persisted(initial_journal.is_some()),
            wal_name: Entry::persisted(initial_wal.is_some()),
            durable_db: initial_db.clone(),
            volatile_db: initial_db,
            durable_journal: initial_journal.clone(),
            volatile_journal: initial_journal,
            durable_wal: initial_wal.clone(),
            volatile_wal: initial_wal,
            unsynced_db: Vec::new(),
            unsynced_journal: Vec::new(),
            unsynced_wal: Vec::new(),
            stage: CommitProtocolStage::Idle,
        }
    }

    fn apply_write_op(
        db: &mut Vec<u8>,
        journal: &mut Option<Vec<u8>>,
        wal: &mut Option<Vec<u8>>,
        op: &PendingWrite,
        keep_bytes: Option<usize>,
    ) {
        match op {
            PendingWrite::DbWrite { offset, data } => {
                let take = keep_bytes.map_or(data.len(), |k| k.min(data.len()));
                let needed = offset.saturating_add(take);
                if db.len() < needed {
                    db.resize(needed, 0);
                }
                db[*offset..*offset + take].copy_from_slice(&data[..take]);
            }
            PendingWrite::DbResize {
                new_len,
                page_one_bytes,
            } => {
                if let Some(k) = keep_bytes {
                    // Torn resize/header write: extend partial tail or partial Page 1 header.
                    let cur = db.len();
                    let target = cur.saturating_add(k).min(*new_len);
                    db.resize(target, 0);
                    let hdr_take = k.min(page_one_bytes.len()).min(db.len());
                    db[..hdr_take].copy_from_slice(&page_one_bytes[..hdr_take]);
                } else {
                    db.resize(*new_len, 0);
                    if !page_one_bytes.is_empty() && db.len() >= page_one_bytes.len() {
                        db[..page_one_bytes.len()].copy_from_slice(page_one_bytes);
                    }
                }
            }
            PendingWrite::DbTruncate {
                new_len,
                restored_p1,
            } => {
                if keep_bytes.is_none() {
                    db.truncate(*new_len);
                }
                if let Some(p1) = restored_p1 {
                    let take = keep_bytes.map_or(p1.len(), |k| k.min(p1.len()));
                    if db.len() >= take {
                        db[..take].copy_from_slice(&p1[..take]);
                    }
                }
            }
            PendingWrite::JournalCreate { header } => {
                let take = keep_bytes.map_or(header.len(), |k| k.min(header.len()));
                *journal = Some(header[..take].to_vec());
            }
            PendingWrite::JournalAppend { bytes } => {
                if let Some(j) = journal {
                    let take = keep_bytes.map_or(bytes.len(), |k| k.min(bytes.len()));
                    j.extend_from_slice(&bytes[..take]);
                }
            }
            PendingWrite::JournalWriteStart { bytes } => {
                if let Some(j) = journal {
                    let take = keep_bytes.map_or(bytes.len(), |k| k.min(bytes.len()));
                    if j.len() < take {
                        j.resize(take, 0);
                    }
                    j[..take].copy_from_slice(&bytes[..take]);
                }
            }
            PendingWrite::WalWriteAt { offset, data } => {
                let take = keep_bytes.map_or(data.len(), |k| k.min(data.len()));
                let w = wal.get_or_insert_with(Vec::new);
                let needed = offset.saturating_add(take);
                if w.len() < needed {
                    w.resize(needed, 0);
                }
                w[*offset..*offset + take].copy_from_slice(&data[..take]);
            }
            PendingWrite::WalTruncate { new_len } => {
                if keep_bytes.is_none()
                    && let Some(w) = wal
                    && *new_len < w.len()
                {
                    w.truncate(*new_len);
                }
            }
        }
    }

    fn record_db_write(&mut self, op: PendingWrite) {
        Self::apply_write_op(
            &mut self.volatile_db,
            &mut self.volatile_journal,
            &mut self.volatile_wal,
            &op,
            None,
        );
        self.unsynced_db.push(op);
    }

    fn record_journal_write(&mut self, op: PendingWrite) {
        Self::apply_write_op(
            &mut self.volatile_db,
            &mut self.volatile_journal,
            &mut self.volatile_wal,
            &op,
            None,
        );
        self.unsynced_journal.push(op);
    }

    fn record_wal_write(&mut self, op: PendingWrite) {
        Self::apply_write_op(
            &mut self.volatile_db,
            &mut self.volatile_journal,
            &mut self.volatile_wal,
            &op,
            None,
        );
        self.unsynced_wal.push(op);
    }

    fn sync_db_dir(&mut self) {
        self.db_linked = true;
    }
    fn sync_journal_dir(&mut self) {
        self.journal_name = Entry::persisted(self.volatile_journal.is_some());
    }
    fn sync_wal_dir(&mut self) {
        self.wal_name = Entry::persisted(self.volatile_wal.is_some());
    }
    fn sync_wal(&mut self) {
        self.durable_wal.clone_from(&self.volatile_wal);
        self.unsynced_wal.clear();
    }

    fn remove_wal(&mut self) {
        self.wal_name.unlink(&mut self.durable_wal);
        self.volatile_wal = None;
        self.unsynced_wal.clear();
    }

    fn sync_db(&mut self) {
        self.durable_db.clone_from(&self.volatile_db);
        self.unsynced_db.clear();
        if self.stage == CommitProtocolStage::HotJournalSynced {
            self.stage = CommitProtocolStage::DbSyncedAfterJournal;
        }
    }

    fn sync_journal(&mut self) {
        self.durable_journal.clone_from(&self.volatile_journal);
        self.unsynced_journal.clear();
        if self.stage == CommitProtocolStage::Idle
            && self
                .durable_journal
                .as_deref()
                .is_some_and(journal_has_nonzero_records)
        {
            self.stage = CommitProtocolStage::HotJournalSynced;
        }
    }

    fn note_recovery_read(&mut self) {
        if self.stage != CommitProtocolStage::CommitPointCompleted {
            self.stage = CommitProtocolStage::RecoveryPlayback;
        }
    }

    fn remove_journal(&mut self) {
        self.journal_name.unlink(&mut self.durable_journal);
        self.volatile_journal = None;
        self.unsynced_journal.clear();
        if self.stage == CommitProtocolStage::DbSyncedAfterJournal {
            self.stage = CommitProtocolStage::CommitPointCompleted;
        }
    }

    fn apply_write_stream(
        db: &mut Vec<u8>,
        journal: &mut Option<Vec<u8>>,
        wal: &mut Option<Vec<u8>>,
        ops: &[PendingWrite],
        tear_last: Option<usize>,
    ) {
        if let Some(keep_bytes) = tear_last {
            if let Some((last, prior)) = ops.split_last() {
                for op in prior {
                    Self::apply_write_op(db, journal, wal, op, None);
                }
                Self::apply_write_op(db, journal, wal, last, Some(keep_bytes));
            }
        } else {
            for op in ops {
                Self::apply_write_op(db, journal, wal, op, None);
            }
        }
    }

    /// Constructs the durable crash image according to `policy` (never touching live RAM caches).
    #[must_use]
    pub fn build_crash_image(
        &self,
        policy: TornWritePolicy,
        last_target: Option<FaultOp>,
    ) -> CrashImage {
        let mut db = self.durable_db.clone();
        let mut journal = self.durable_journal.clone();
        let mut wal = self.durable_wal.clone();

        match policy {
            TornWritePolicy::DropUnsynced => {
                if !self.db_linked {
                    db.clear();
                }
                journal = self.journal_name.restore(journal);
                wal = self.wal_name.restore(wal);
            }
            TornWritePolicy::DurablePlusSubset { mask } => {
                // Interleave unsynced journal, WAL, and DB writes with deterministic bitmask selection.
                let mut combined: Vec<&PendingWrite> = Vec::with_capacity(
                    self.unsynced_journal.len() + self.unsynced_wal.len() + self.unsynced_db.len(),
                );
                combined.extend(self.unsynced_journal.iter());
                combined.extend(self.unsynced_wal.iter());
                combined.extend(self.unsynced_db.iter());
                for (idx, op) in combined.into_iter().enumerate() {
                    let bit = 1_u64.wrapping_shl(u32::try_from(idx % 64).unwrap_or(0));
                    if (mask & bit) != 0 {
                        Self::apply_write_op(&mut db, &mut journal, &mut wal, op, None);
                    }
                }
            }
            TornWritePolicy::DurablePlusTornPrefix { keep_bytes } => {
                let journal_target = matches!(
                    last_target,
                    Some(
                        FaultOp::JournalCreate
                            | FaultOp::JournalAppend
                            | FaultOp::JournalWriteAtStart
                    )
                );
                let wal_target = matches!(
                    last_target,
                    Some(FaultOp::WalWriteHeader | FaultOp::WalWriteFrames | FaultOp::WalTruncate)
                );
                let db_target = matches!(
                    last_target,
                    Some(
                        FaultOp::StoreWritePage
                            | FaultOp::StoreWriteContiguous
                            | FaultOp::StoreAllocatePages
                            | FaultOp::StoreTruncatePages
                    )
                );
                let tear_j = (journal_target || (!wal_target && !db_target)).then_some(keep_bytes);
                let tear_w = (wal_target || (!journal_target && !db_target)).then_some(keep_bytes);
                let tear_d = (db_target || (!journal_target && !wal_target)).then_some(keep_bytes);
                Self::apply_write_stream(
                    &mut db,
                    &mut journal,
                    &mut wal,
                    &self.unsynced_journal,
                    tear_j,
                );
                Self::apply_write_stream(
                    &mut db,
                    &mut journal,
                    &mut wal,
                    &self.unsynced_wal,
                    tear_w,
                );
                Self::apply_write_stream(
                    &mut db,
                    &mut journal,
                    &mut wal,
                    &self.unsynced_db,
                    tear_d,
                );
            }
        }

        let journal_durably_present = journal.is_some();
        let hot_journal_present_with_records =
            journal.as_deref().is_some_and(journal_has_nonzero_records);

        CrashImage {
            db_present: self.db_linked || !matches!(policy, TornWritePolicy::DropUnsynced),
            db_bytes: db,
            journal_bytes: journal,
            wal_bytes: wal,
            journal_durably_present,
            hot_journal_present_with_records,
            journal_remove_completed: self.stage == CommitProtocolStage::CommitPointCompleted,
        }
    }
}

fn journal_has_nonzero_records(bytes: &[u8]) -> bool {
    let Ok(hdr) = decode_journal_header(bytes) else {
        return false;
    };
    hdr.record_count > 0
}

/// Constructed durable state upon a simulated crash or after transient I/O failure.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)]
pub struct CrashImage {
    /// Whether the database name survives the crash, independent of its length.
    pub db_present: bool,
    /// Database bytes present in the crash image.
    pub db_bytes: Vec<u8>,
    /// Journal bytes present in the crash image (`None` if unlinked/never synced).
    pub journal_bytes: Option<Vec<u8>>,
    /// WAL bytes present in the crash image (`None` if unlinked/never created).
    pub wal_bytes: Option<Vec<u8>>,
    /// True when the journal file exists in `CrashImage`.
    pub journal_durably_present: bool,
    /// True when `journal_bytes` decodes a header with `record_count > 0`.
    pub hot_journal_present_with_records: bool,
    /// True when `JournalStore::remove` completed. An unsynced unlink may still be lost.
    pub journal_remove_completed: bool,
}

impl CrashImage {
    /// Materializes this crash image into `dir/crash.db` (plus `-journal` / `-wal` if present).
    ///
    /// # Errors
    /// Returns an I/O error if writing the scratch files fails.
    pub fn materialize_to_dir(&self, dir: &Path) -> io::Result<PathBuf> {
        std::fs::create_dir_all(dir)?;
        let db_path = dir.join("crash.db");
        let journal_path = dir.join("crash.db-journal");
        let wal_path = dir.join("crash.db-wal");
        let _ = std::fs::remove_file(&journal_path);
        let _ = std::fs::remove_file(&wal_path);
        if self.db_present {
            std::fs::write(&db_path, &self.db_bytes)?;
        } else if db_path.exists() {
            std::fs::remove_file(&db_path)?;
        }
        if let Some(ref jbytes) = self.journal_bytes {
            std::fs::write(&journal_path, jbytes)?;
        }
        if let Some(ref wbytes) = self.wal_bytes {
            std::fs::write(&wal_path, wbytes)?;
        }
        Ok(db_path)
    }
}

// ---------------------------------------------------------------------------
// Shared FaultController
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InternalFaultKind {
    TransientIo,
    CrashInjected,
}

/// Outcome metrics recorded by [`FaultController`] for assertions and shrinking.
#[derive(Debug, Clone)]
pub struct FaultTelemetry {
    /// Whether the scheduled primary fault fired.
    pub triggered: bool,
    /// Whether the simulated run aborted cleanly due to a crash fault.
    pub crashed: bool,
    /// Operation that actually triggered the fault.
    pub triggered_op: Option<FaultOp>,
    /// Global occurrence number that triggered the fault.
    pub triggered_occurrence: Option<usize>,
    /// `Before` / `After` position where the fault triggered.
    pub triggered_position: Option<FaultPosition>,
    /// `sim_step` active when the fault triggered.
    pub triggered_step: Option<usize>,
    /// Whether the underlying side effect completed before returning error/crash.
    pub side_effect_completed: bool,
    /// Recorded boundary events (populated when `record_boundaries` is enabled).
    pub boundaries: Vec<BoundaryEvent>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TriggerState {
    Setup,
    Armed,
    Triggered {
        crashed: bool,
        side_effect_completed: bool,
    },
}

/// Coordinates deterministic fault triggering and volatile/durable modeling across
/// [`FaultInjectingStore`] and [`FaultInjectingJournal`].
#[derive(Debug)]
pub struct FaultController {
    spec: Option<FaultSpec>,
    active_phase: FaultPhase,
    current_step: usize,
    arm_step_filter: Option<usize>,
    record_boundaries: bool,
    global_counts: BTreeMap<FaultOp, usize>,
    step_counts: BTreeMap<FaultOp, usize>,
    model: FileBufferModel,
    trigger: TriggerState,
    triggered_op: Option<FaultOp>,
    triggered_occurrence: Option<usize>,
    triggered_position: Option<FaultPosition>,
    triggered_step: Option<usize>,
    boundaries: Vec<BoundaryEvent>,
}

impl FaultController {
    /// Creates an unfaulted controller initialized from `initial_db` and `initial_journal`.
    #[must_use]
    pub fn new(
        initial_db: Vec<u8>,
        initial_journal: Option<Vec<u8>>,
        spec: Option<FaultSpec>,
        record_boundaries: bool,
    ) -> Self {
        Self::new_with_wal(initial_db, initial_journal, None, spec, record_boundaries)
    }

    /// Creates an unfaulted controller initialized from `initial_db`, `initial_journal`,
    /// and `initial_wal`.
    #[must_use]
    pub fn new_with_wal(
        initial_db: Vec<u8>,
        initial_journal: Option<Vec<u8>>,
        initial_wal: Option<Vec<u8>>,
        spec: Option<FaultSpec>,
        record_boundaries: bool,
    ) -> Self {
        Self {
            spec,
            active_phase: FaultPhase::Normal,
            current_step: 0,
            arm_step_filter: None,
            record_boundaries,
            global_counts: BTreeMap::new(),
            step_counts: BTreeMap::new(),
            model: FileBufferModel::new_with_wal(initial_db, initial_journal, initial_wal),
            trigger: TriggerState::Armed,
            triggered_op: None,
            triggered_occurrence: None,
            triggered_position: None,
            triggered_step: None,
            boundaries: Vec::new(),
        }
    }

    /// Sets the active top-level simulation step (resets per-step occurrence counts).
    pub fn set_step(&mut self, step: usize) {
        if self.current_step != step {
            self.current_step = step;
            self.step_counts.clear();
        }
    }

    /// Restricts fault arming to `Some(step)` (used by `--fault-sweep` and anchor replay).
    pub fn set_step_filter(&mut self, filter: Option<usize>) {
        self.arm_step_filter = filter;
    }

    /// Pauses or resumes boundary counting & triggering (e.g. during harness `open_initial`).
    pub fn set_setup_mode(&mut self, setup: bool) {
        if setup {
            if matches!(self.trigger, TriggerState::Armed) {
                self.trigger = TriggerState::Setup;
            }
        } else if matches!(self.trigger, TriggerState::Setup) {
            self.trigger = TriggerState::Armed;
        }
    }

    /// Switches phase (`FaultPhase::Normal` vs `FaultPhase::Recovery`) and clears per-phase counters.
    pub fn set_phase(&mut self, phase: FaultPhase) {
        self.active_phase = phase;
        self.global_counts.clear();
        self.step_counts.clear();
        if let TriggerState::Triggered { crashed, .. } = &mut self.trigger {
            *crashed = false;
        }
    }

    /// Resets per-transaction commit-protocol tracking cleanly before each transaction.
    pub fn reset_tx_commit_tracking(&mut self) {
        self.model.stage = CommitProtocolStage::Idle;
    }

    /// Replaces the tracked durable/volatile image cleanly (used after resetting between crash passes).
    pub fn reset_model_from_bytes(&mut self, db_bytes: Vec<u8>, journal_bytes: Option<Vec<u8>>) {
        self.reset_model_from_bytes_with_wal(db_bytes, journal_bytes, None);
    }

    /// Replaces the tracked durable/volatile image including `-wal` bytes.
    pub fn reset_model_from_bytes_with_wal(
        &mut self,
        db_bytes: Vec<u8>,
        journal_bytes: Option<Vec<u8>>,
        wal_bytes: Option<Vec<u8>>,
    ) {
        self.model = FileBufferModel::new_with_wal(db_bytes, journal_bytes, wal_bytes);
        if let TriggerState::Triggered { crashed, .. } = &mut self.trigger {
            *crashed = false;
        }
    }

    /// Builds the durable [`CrashImage`] according to `policy`.
    #[must_use]
    pub fn crash_image(&self, policy: TornWritePolicy) -> CrashImage {
        self.model.build_crash_image(policy, self.triggered_op)
    }

    /// Returns a snapshot of telemetry & recorded boundary events.
    #[must_use]
    pub fn telemetry(&self) -> FaultTelemetry {
        let (triggered, crashed, side_effect_completed) = match self.trigger {
            TriggerState::Setup | TriggerState::Armed => (false, false, false),
            TriggerState::Triggered {
                crashed,
                side_effect_completed,
            } => (true, crashed, side_effect_completed),
        };
        FaultTelemetry {
            triggered,
            crashed,
            triggered_op: self.triggered_op,
            triggered_occurrence: self.triggered_occurrence,
            triggered_position: self.triggered_position,
            triggered_step: self.triggered_step,
            side_effect_completed,
            boundaries: self.boundaries.clone(),
        }
    }

    /// Returns `true` if a crash has already frozen the simulator image.
    #[must_use]
    pub const fn is_crashed(&self) -> bool {
        matches!(self.trigger, TriggerState::Triggered { crashed: true, .. })
    }

    fn step_filter_matches(&self) -> bool {
        self.arm_step_filter
            .is_none_or(|target| target == self.current_step)
    }

    fn matches_spec(
        &self,
        op: FaultOp,
        occurrence: usize,
        pos: FaultPosition,
    ) -> Option<InternalFaultKind> {
        let spec = self.spec.as_ref()?;
        if spec.mode == FaultMode::None || !matches!(self.trigger, TriggerState::Armed) {
            return None;
        }
        if spec.phase != self.active_phase || !self.step_filter_matches() {
            return None;
        }
        if spec.op == op && spec.target_occurrence == occurrence && spec.position == pos {
            return Some(match spec.mode {
                FaultMode::None => return None,
                FaultMode::TransientIo | FaultMode::PartialWriteIo => {
                    InternalFaultKind::TransientIo
                }
                FaultMode::PowerLossCrash | FaultMode::TornCrash | FaultMode::RecoveryCrash => {
                    InternalFaultKind::CrashInjected
                }
            });
        }
        None
    }

    fn partial_write_keep_bytes(&self, op: FaultOp, occurrence: usize) -> Option<usize> {
        let spec = self.spec.as_ref()?;
        if spec.mode == FaultMode::PartialWriteIo
            && matches!(self.trigger, TriggerState::Armed)
            && spec.phase == self.active_phase
            && self.step_filter_matches()
            && spec.op == op
            && spec.target_occurrence == occurrence
            && spec.position == FaultPosition::Before
            && let TornWritePolicy::DurablePlusTornPrefix { keep_bytes } = spec.torn_policy
        {
            return Some(keep_bytes);
        }
        None
    }

    fn trigger_fault(
        &mut self,
        kind: InternalFaultKind,
        op: FaultOp,
        occurrence: usize,
        pos: FaultPosition,
        side_effect_completed: bool,
    ) -> io::Error {
        let crashed = matches!(kind, InternalFaultKind::CrashInjected);
        self.trigger = TriggerState::Triggered {
            crashed,
            side_effect_completed,
        };
        self.triggered_op = Some(op);
        self.triggered_occurrence = Some(occurrence);
        self.triggered_position = Some(pos);
        self.triggered_step = Some(self.current_step);
        if crashed {
            io::Error::other(format!(
                "simulated power-loss crash ({pos:?} {op} #{occurrence})"
            ))
        } else {
            io::Error::other(format!(
                "simulated transient I/O error ({pos:?} {op} #{occurrence})"
            ))
        }
    }

    fn advance_boundary(&mut self, op: FaultOp) -> Result<usize, io::Error> {
        if self.is_crashed() {
            return Err(io::Error::other("frozen post-crash handle"));
        }
        if matches!(self.trigger, TriggerState::Setup) {
            return Ok(0);
        }
        let global_occ = self.global_counts.entry(op).or_insert(0);
        *global_occ += 1;
        let global_occ = *global_occ;

        let step_occ = self.step_counts.entry(op).or_insert(0);
        *step_occ += 1;
        let step_occ = *step_occ;

        if self.record_boundaries && self.step_filter_matches() {
            self.boundaries.push(BoundaryEvent {
                sim_step: self.current_step,
                op,
                global_occurrence: global_occ,
                step_occurrence: step_occ,
            });
        }

        let match_occ = if self.arm_step_filter.is_some() {
            step_occ
        } else {
            global_occ
        };
        Ok(match_occ)
    }

    /// Runs `Before` boundary accounting and checks if a pre-effect fault should fire.
    fn before_op(&mut self, op: FaultOp) -> Result<usize, io::Error> {
        let match_occ = self.advance_boundary(op)?;
        if matches!(self.trigger, TriggerState::Setup) {
            return Ok(0);
        }
        if let Some(kind) = self.matches_spec(op, match_occ, FaultPosition::Before) {
            return Err(self.trigger_fault(kind, op, match_occ, FaultPosition::Before, false));
        }
        Ok(match_occ)
    }

    /// Runs `Before` check for `write_contiguous_pages`, distinguishing 0-byte `Abort` from
    /// partial physical write followed by mid-write `TransientIo` failure.
    fn before_write_contiguous_op(&mut self) -> Result<BeforeContiguousDecision, io::Error> {
        let match_occ = self.advance_boundary(FaultOp::StoreWriteContiguous)?;
        if matches!(self.trigger, TriggerState::Setup) {
            return Ok(BeforeContiguousDecision::Proceed(0));
        }
        if let Some(kind) = self.matches_spec(
            FaultOp::StoreWriteContiguous,
            match_occ,
            FaultPosition::Before,
        ) {
            if kind == InternalFaultKind::TransientIo
                && let Some(spec) = self.spec.as_ref()
                && let TornWritePolicy::DurablePlusTornPrefix { keep_bytes } = spec.torn_policy
            {
                return Ok(BeforeContiguousDecision::PartialPhysicalThenFail {
                    occurrence: match_occ,
                    keep_bytes,
                });
            }
            return Err(self.trigger_fault(
                kind,
                FaultOp::StoreWriteContiguous,
                match_occ,
                FaultPosition::Before,
                false,
            ));
        }
        Ok(BeforeContiguousDecision::Proceed(match_occ))
    }

    /// Records a partial physical write into `FileBufferModel` and injects the mid-write error.
    fn fail_after_partial_write_op(
        &mut self,
        op: FaultOp,
        occurrence: usize,
        apply_partial_model: impl FnOnce(&mut FileBufferModel),
    ) -> io::Error {
        apply_partial_model(&mut self.model);
        self.trigger_fault(
            InternalFaultKind::TransientIo,
            op,
            occurrence,
            FaultPosition::Before,
            true,
        )
    }

    /// Updates `FileBufferModel` on `op` completion and checks for `After` fault.
    fn finish_after_op(
        &mut self,
        op: FaultOp,
        occurrence: usize,
        apply_model: impl FnOnce(&mut FileBufferModel),
    ) -> Result<(), io::Error> {
        if self.is_crashed() {
            return Err(io::Error::other("frozen post-crash handle"));
        }
        apply_model(&mut self.model);
        if let Some(kind) = self.matches_spec(op, occurrence, FaultPosition::After) {
            return Err(self.trigger_fault(kind, op, occurrence, FaultPosition::After, true));
        }
        Ok(())
    }
}

enum BeforeContiguousDecision {
    Proceed(usize),
    PartialPhysicalThenFail {
        occurrence: usize,
        keep_bytes: usize,
    },
}

// ---------------------------------------------------------------------------
// FaultInjectingStore<S>
// ---------------------------------------------------------------------------

/// `PageStore + LockableStore + WritablePageStore` wrapper injecting deterministic faults
/// while tracking volatile vs. durable DB state cleanly without holding the controller mutex
/// across inner calls.
#[derive(Debug)]
pub struct FaultInjectingStore<S> {
    inner: S,
    controller: Arc<Mutex<FaultController>>,
}

impl<S> FaultInjectingStore<S> {
    /// Wraps `inner` under `controller`.
    #[must_use]
    pub const fn new(inner: S, controller: Arc<Mutex<FaultController>>) -> Self {
        Self { inner, controller }
    }

    fn lock_ctrl(&self) -> std::sync::MutexGuard<'_, FaultController> {
        self.controller
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl<S: PageStore> PageStore for FaultInjectingStore<S> {
    fn header(&self) -> &DatabaseHeader {
        self.inner.header()
    }

    fn page_size(&self) -> PageSize {
        self.inner.page_size()
    }

    fn usable_size(&self) -> usize {
        self.inner.usable_size()
    }

    fn page_count(&self) -> u32 {
        self.inner.page_count()
    }

    fn is_in_memory(&self) -> bool {
        self.inner.is_in_memory()
    }

    fn read_page(&self, page_id: PageId, buf: &mut [u8]) -> Result<(), StorageError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::StoreReadPage)
            .map_err(StorageError::Io)?;
        let res = self.inner.read_page(page_id, buf);
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::StoreReadPage, occ, |_| {})
                .map_err(StorageError::Io)?;
        }
        res
    }

    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        self.inner.read_version_window()
    }
}

impl<S: LockableStore> LockableStore for FaultInjectingStore<S> {
    fn lock_level(&self) -> LockLevel {
        self.inner.lock_level()
    }

    fn acquire_lock(&mut self, target: LockLevel) -> Result<(), StorageError> {
        self.inner.acquire_lock(target)
    }

    fn set_wal_checkpoint_os_lock_suspended(&mut self, suspend: bool) -> Result<(), StorageError> {
        self.inner.set_wal_checkpoint_os_lock_suspended(suspend)
    }
}

impl<S: WritablePageStore> WritablePageStore for FaultInjectingStore<S> {
    fn is_writable(&self) -> bool {
        self.inner.is_writable()
    }

    fn write_page(&mut self, page_id: PageId, data: &[u8]) -> Result<(), StorageError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::StoreWritePage)
            .map_err(StorageError::Io)?;
        let res = self.inner.write_page(page_id, data);
        if res.is_ok() {
            let offset = usize::try_from(page_id.zero_based_index())
                .unwrap_or(0)
                .saturating_mul(self.inner.page_size().as_usize());
            self.lock_ctrl()
                .finish_after_op(FaultOp::StoreWritePage, occ, |m| {
                    m.record_db_write(PendingWrite::DbWrite {
                        offset,
                        data: data.to_vec(),
                    });
                })
                .map_err(StorageError::Io)?;
        }
        res
    }

    fn write_contiguous_pages(
        &mut self,
        start_page: PageId,
        pages: &[u8],
    ) -> Result<(), StorageError> {
        let ps = self.inner.page_size().as_usize();
        let offset = usize::try_from(start_page.zero_based_index())
            .unwrap_or(0)
            .saturating_mul(ps);
        let decision = self
            .lock_ctrl()
            .before_write_contiguous_op()
            .map_err(StorageError::Io)?;
        match decision {
            BeforeContiguousDecision::Proceed(occ) => {
                let res = self.inner.write_contiguous_pages(start_page, pages);
                if res.is_ok() {
                    self.lock_ctrl()
                        .finish_after_op(FaultOp::StoreWriteContiguous, occ, |m| {
                            m.record_db_write(PendingWrite::DbWrite {
                                offset,
                                data: pages.to_vec(),
                            });
                        })
                        .map_err(StorageError::Io)?;
                }
                res
            }
            BeforeContiguousDecision::PartialPhysicalThenFail {
                occurrence,
                keep_bytes,
            } => {
                let take = keep_bytes.min(pages.len());
                write_partial_prefix(&mut self.inner, start_page, pages, take)?;
                let err = self.lock_ctrl().fail_after_partial_write_op(
                    FaultOp::StoreWriteContiguous,
                    occurrence,
                    |m| {
                        if take > 0 {
                            m.record_db_write(PendingWrite::DbWrite {
                                offset,
                                data: pages[..take].to_vec(),
                            });
                        }
                    },
                );
                Err(StorageError::Io(err))
            }
        }
    }

    fn allocate_pages(&mut self, count: u32) -> Result<Vec<PageId>, StorageError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::StoreAllocatePages)
            .map_err(StorageError::Io)?;
        let res = self.inner.allocate_pages(count);
        if res.is_ok() && count > 0 {
            let ps = self.inner.page_size().as_usize();
            let new_len = usize::try_from(self.inner.page_count())
                .unwrap_or(0)
                .saturating_mul(ps);
            let mut p1_buf = vec![0_u8; ps];
            let has_p1 =
                PageId::new(1).is_ok_and(|p1| self.inner.read_page(p1, &mut p1_buf).is_ok());
            self.lock_ctrl()
                .finish_after_op(FaultOp::StoreAllocatePages, occ, |m| {
                    m.record_db_write(PendingWrite::DbResize {
                        new_len,
                        page_one_bytes: if has_p1 { p1_buf } else { Vec::new() },
                    });
                })
                .map_err(StorageError::Io)?;
        } else if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::StoreAllocatePages, occ, |_| {})
                .map_err(StorageError::Io)?;
        }
        res
    }

    fn truncate_pages(
        &mut self,
        page_count: u32,
        restored_page_one: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::StoreTruncatePages)
            .map_err(StorageError::Io)?;
        let res = self.inner.truncate_pages(page_count, restored_page_one);
        if res.is_ok() {
            let new_len = usize::try_from(page_count)
                .unwrap_or(0)
                .saturating_mul(self.inner.page_size().as_usize());
            let p1 = restored_page_one.map(<[u8]>::to_vec);
            self.lock_ctrl()
                .finish_after_op(FaultOp::StoreTruncatePages, occ, |m| {
                    m.record_db_write(PendingWrite::DbTruncate {
                        new_len,
                        restored_p1: p1,
                    });
                })
                .map_err(StorageError::Io)?;
        }
        res
    }

    fn sync(&mut self) -> Result<(), StorageError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::StoreSync)
            .map_err(StorageError::Io)?;
        let res = self.inner.sync();
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::StoreSync, occ, FileBufferModel::sync_db)
                .map_err(StorageError::Io)?;
        }
        res
    }

    fn sync_parent_dir(&mut self) -> Result<(), StorageError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::StoreDirSync)
            .map_err(StorageError::Io)?;
        let res = self.inner.sync_parent_dir();
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::StoreDirSync, occ, FileBufferModel::sync_db_dir)
                .map_err(StorageError::Io)?;
        }
        res
    }
}

// ---------------------------------------------------------------------------
// FaultInjectingJournal<J>
// ---------------------------------------------------------------------------

/// `JournalStore` wrapper injecting deterministic faults while maintaining volatile vs.
/// durable journal state cleanly outside the mutex during inner calls.
#[derive(Debug)]
pub struct FaultInjectingJournal<J> {
    inner: J,
    controller: Arc<Mutex<FaultController>>,
}

impl<J> FaultInjectingJournal<J> {
    /// Wraps `inner` under `controller`.
    #[must_use]
    pub const fn new(inner: J, controller: Arc<Mutex<FaultController>>) -> Self {
        Self { inner, controller }
    }

    fn lock_ctrl(&self) -> std::sync::MutexGuard<'_, FaultController> {
        self.controller
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl<J: JournalStore> JournalStore for FaultInjectingJournal<J> {
    fn exists(&self) -> Result<bool, JournalError> {
        if self.lock_ctrl().is_crashed() {
            return Err(JournalError::Io(io::Error::other(
                "frozen post-crash handle",
            )));
        }
        self.inner.exists()
    }

    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::JournalReadAll)
            .map_err(JournalError::Io)?;
        let res = self.inner.read_all();
        if let Ok(ref maybe_bytes) = res {
            let has_journal = maybe_bytes.is_some();
            self.lock_ctrl()
                .finish_after_op(FaultOp::JournalReadAll, occ, |m| {
                    if has_journal {
                        m.note_recovery_read();
                    }
                })
                .map_err(JournalError::Io)?;
        }
        res
    }

    fn create_with_header(&mut self, header: &[u8]) -> Result<(), JournalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::JournalCreate)
            .map_err(JournalError::Io)?;
        let res = self.inner.create_with_header(header);
        if res.is_ok() {
            let hdr = header.to_vec();
            self.lock_ctrl()
                .finish_after_op(FaultOp::JournalCreate, occ, |m| {
                    m.record_journal_write(PendingWrite::JournalCreate { header: hdr });
                })
                .map_err(JournalError::Io)?;
        }
        res
    }

    fn append(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::JournalAppend)
            .map_err(JournalError::Io)?;
        let res = self.inner.append(bytes);
        if res.is_ok() {
            let data = bytes.to_vec();
            self.lock_ctrl()
                .finish_after_op(FaultOp::JournalAppend, occ, |m| {
                    m.record_journal_write(PendingWrite::JournalAppend { bytes: data });
                })
                .map_err(JournalError::Io)?;
        }
        res
    }

    fn write_at_start(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::JournalWriteAtStart)
            .map_err(JournalError::Io)?;
        let res = self.inner.write_at_start(bytes);
        if res.is_ok() {
            let data = bytes.to_vec();
            self.lock_ctrl()
                .finish_after_op(FaultOp::JournalWriteAtStart, occ, |m| {
                    m.record_journal_write(PendingWrite::JournalWriteStart { bytes: data });
                })
                .map_err(JournalError::Io)?;
        }
        res
    }

    fn sync(&mut self) -> Result<(), JournalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::JournalSync)
            .map_err(JournalError::Io)?;
        let res = self.inner.sync();
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::JournalSync, occ, FileBufferModel::sync_journal)
                .map_err(JournalError::Io)?;
        }
        res
    }

    fn sync_dir(&mut self) -> Result<(), JournalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::JournalDirSync)
            .map_err(JournalError::Io)?;
        let res = self.inner.sync_dir();
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(
                    FaultOp::JournalDirSync,
                    occ,
                    FileBufferModel::sync_journal_dir,
                )
                .map_err(JournalError::Io)?;
        }
        res
    }

    fn remove(&mut self) -> Result<(), JournalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::JournalRemove)
            .map_err(JournalError::Io)?;
        let res = self.inner.remove();
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::JournalRemove, occ, FileBufferModel::remove_journal)
                .map_err(JournalError::Io)?;
        }
        res
    }
}

fn write_partial_prefix<S: WritablePageStore>(
    inner: &mut S,
    start_page: PageId,
    pages: &[u8],
    take: usize,
) -> Result<(), StorageError> {
    if take == 0 {
        return Ok(());
    }
    let ps = inner.page_size().as_usize();
    let full_pages = take / ps;
    for i in 0..full_pages {
        let off = i * ps;
        let pid = PageId::new(start_page.get() + u32::try_from(i).unwrap_or(0))?;
        inner.write_page(pid, &pages[off..off + ps])?;
    }
    let rem = take % ps;
    if rem > 0 {
        let off = full_pages * ps;
        let pid = PageId::new(start_page.get() + u32::try_from(full_pages).unwrap_or(0))?;
        let mut page_buf = vec![0_u8; ps];
        inner.read_page(pid, &mut page_buf)?;
        page_buf[..rem].copy_from_slice(&pages[off..off + rem]);
        inner.write_page(pid, &page_buf)?;
    }
    Ok(())
}

/// [`WalStore`] wrapper injecting deterministic faults and recording `volatile` vs.
/// `durable` WAL writes under a shared [`FaultController`].
#[derive(Debug)]
pub struct FaultInjectingWal<W> {
    inner: W,
    controller: Arc<Mutex<FaultController>>,
}

impl<W> FaultInjectingWal<W> {
    /// Wraps `inner` under `controller`.
    #[must_use]
    pub const fn new(inner: W, controller: Arc<Mutex<FaultController>>) -> Self {
        Self { inner, controller }
    }

    fn lock_ctrl(&self) -> std::sync::MutexGuard<'_, FaultController> {
        self.controller
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl<W: WalStore> WalStore for FaultInjectingWal<W> {
    fn exists(&self) -> Result<bool, WalError> {
        if self.lock_ctrl().is_crashed() {
            return Err(WalError::Io(io::Error::other("frozen post-crash handle")));
        }
        self.inner.exists()
    }

    fn file_len(&self) -> Result<u64, WalError> {
        if self.lock_ctrl().is_crashed() {
            return Err(WalError::Io(io::Error::other("frozen post-crash handle")));
        }
        self.inner.file_len()
    }

    fn read_header(&self) -> Result<Option<[u8; WAL_HEADER_SIZE]>, WalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::WalReadHeader)
            .map_err(WalError::Io)?;
        let res = self.inner.read_header();
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::WalReadHeader, occ, |_| {})
                .map_err(WalError::Io)?;
        }
        res
    }

    fn read_frame_payload_into(
        &self,
        frame_index: u32,
        page_size: PageSize,
        out: &mut [u8],
    ) -> Result<(), WalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::WalReadFrame)
            .map_err(WalError::Io)?;
        let res = self
            .inner
            .read_frame_payload_into(frame_index, page_size, out);
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::WalReadFrame, occ, |_| {})
                .map_err(WalError::Io)?;
        }
        res
    }

    fn read_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize, WalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::WalReadRange)
            .map_err(WalError::Io)?;
        let res = self.inner.read_range(offset, buf);
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::WalReadRange, occ, |_| {})
                .map_err(WalError::Io)?;
        }
        res
    }

    fn write_header(&mut self, header: &[u8; WAL_HEADER_SIZE]) -> Result<(), WalError> {
        let (occ, partial_keep) = {
            let mut ctrl = self.lock_ctrl();
            let occ = ctrl
                .advance_boundary(FaultOp::WalWriteHeader)
                .map_err(WalError::Io)?;
            if let Some(keep) = ctrl.partial_write_keep_bytes(FaultOp::WalWriteHeader, occ) {
                (occ, Some(keep))
            } else {
                if let Some(kind) =
                    ctrl.matches_spec(FaultOp::WalWriteHeader, occ, FaultPosition::Before)
                {
                    return Err(WalError::Io(ctrl.trigger_fault(
                        kind,
                        FaultOp::WalWriteHeader,
                        occ,
                        FaultPosition::Before,
                        false,
                    )));
                }
                (occ, None)
            }
        };
        if let Some(keep) = partial_keep {
            let take = keep.min(header.len());
            self.inner.write_raw_at(0, &header[..take])?;
            let mut ctrl = self.lock_ctrl();
            ctrl.model.record_wal_write(PendingWrite::WalWriteAt {
                offset: 0,
                data: header[..take].to_vec(),
            });
            return Err(WalError::Io(ctrl.trigger_fault(
                InternalFaultKind::TransientIo,
                FaultOp::WalWriteHeader,
                occ,
                FaultPosition::Before,
                true,
            )));
        }
        let res = self.inner.write_header(header);
        if res.is_ok() {
            let data = header.to_vec();
            self.lock_ctrl()
                .finish_after_op(FaultOp::WalWriteHeader, occ, |m| {
                    m.record_wal_write(PendingWrite::WalWriteAt { offset: 0, data });
                })
                .map_err(WalError::Io)?;
        }
        res
    }

    fn write_frames_at(
        &mut self,
        start_frame: u32,
        page_size: PageSize,
        coalesced_frames: &[u8],
    ) -> Result<(), WalError> {
        let frame_stride = WAL_FRAME_HEADER_SIZE + page_size.as_usize();
        let byte_offset = WAL_HEADER_SIZE
            + usize::try_from(start_frame.saturating_sub(1)).unwrap_or(0) * frame_stride;
        let (occ, partial_keep) = {
            let mut ctrl = self.lock_ctrl();
            let occ = ctrl
                .advance_boundary(FaultOp::WalWriteFrames)
                .map_err(WalError::Io)?;
            if let Some(keep) = ctrl.partial_write_keep_bytes(FaultOp::WalWriteFrames, occ) {
                (occ, Some(keep))
            } else {
                if let Some(kind) =
                    ctrl.matches_spec(FaultOp::WalWriteFrames, occ, FaultPosition::Before)
                {
                    return Err(WalError::Io(ctrl.trigger_fault(
                        kind,
                        FaultOp::WalWriteFrames,
                        occ,
                        FaultPosition::Before,
                        false,
                    )));
                }
                (occ, None)
            }
        };
        if let Some(keep) = partial_keep {
            let take = keep.min(coalesced_frames.len());
            self.inner.write_raw_at(
                u64::try_from(byte_offset).unwrap_or(u64::MAX),
                &coalesced_frames[..take],
            )?;
            let mut ctrl = self.lock_ctrl();
            ctrl.model.record_wal_write(PendingWrite::WalWriteAt {
                offset: byte_offset,
                data: coalesced_frames[..take].to_vec(),
            });
            return Err(WalError::Io(ctrl.trigger_fault(
                InternalFaultKind::TransientIo,
                FaultOp::WalWriteFrames,
                occ,
                FaultPosition::Before,
                true,
            )));
        }
        let res = self
            .inner
            .write_frames_at(start_frame, page_size, coalesced_frames);
        if res.is_ok() {
            let data = coalesced_frames.to_vec();
            self.lock_ctrl()
                .finish_after_op(FaultOp::WalWriteFrames, occ, |m| {
                    m.record_wal_write(PendingWrite::WalWriteAt {
                        offset: byte_offset,
                        data,
                    });
                })
                .map_err(WalError::Io)?;
        }
        res
    }

    fn sync(&mut self) -> Result<(), WalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::WalSync)
            .map_err(WalError::Io)?;
        let res = self.inner.sync();
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::WalSync, occ, FileBufferModel::sync_wal)
                .map_err(WalError::Io)?;
        }
        res
    }

    fn needs_dir_sync(&self) -> bool {
        self.inner.needs_dir_sync()
    }

    fn sync_dir(&mut self) -> Result<(), WalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::WalDirSync)
            .map_err(WalError::Io)?;
        let res = self.inner.sync_dir();
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::WalDirSync, occ, FileBufferModel::sync_wal_dir)
                .map_err(WalError::Io)?;
        }
        res
    }

    fn truncate(&mut self, new_len: u64) -> Result<(), WalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::WalTruncate)
            .map_err(WalError::Io)?;
        let res = self.inner.truncate(new_len);
        if res.is_ok() {
            let len_usize = usize::try_from(new_len).unwrap_or(usize::MAX);
            self.lock_ctrl()
                .finish_after_op(FaultOp::WalTruncate, occ, |m| {
                    m.record_wal_write(PendingWrite::WalTruncate { new_len: len_usize });
                })
                .map_err(WalError::Io)?;
        }
        res
    }

    fn remove(&mut self) -> Result<(), WalError> {
        let occ = self
            .lock_ctrl()
            .before_op(FaultOp::WalRemove)
            .map_err(WalError::Io)?;
        let res = self.inner.remove();
        if res.is_ok() {
            self.lock_ctrl()
                .finish_after_op(FaultOp::WalRemove, occ, FileBufferModel::remove_wal)
                .map_err(WalError::Io)?;
        }
        res
    }

    fn write_raw_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), WalError> {
        self.inner.write_raw_at(offset, bytes)
    }
}

#[cfg(test)]
mod directory_tests {
    use super::*;
    #[test]
    fn file_sync_cannot_persist_a_name() {
        let mut m = FileBufferModel::new(vec![], None);
        m.record_db_write(PendingWrite::DbWrite {
            offset: 0,
            data: vec![1],
        });
        m.record_journal_write(PendingWrite::JournalCreate { header: vec![2] });
        m.record_wal_write(PendingWrite::WalWriteAt {
            offset: 0,
            data: vec![3],
        });
        m.sync_db();
        m.sync_journal();
        m.sync_wal();
        let crash = |m: &FileBufferModel| m.build_crash_image(TornWritePolicy::DropUnsynced, None);
        let lost = crash(&m);
        assert!(!lost.db_present && lost.journal_bytes.is_none() && lost.wal_bytes.is_none());
        m.sync_db_dir();
        m.sync_journal_dir();
        m.sync_wal_dir();
        let saved = crash(&m);
        assert_eq!(saved.db_bytes, [1]);
        assert_eq!(saved.journal_bytes, Some(vec![2]));
        assert_eq!(saved.wal_bytes, Some(vec![3]));
        m.remove_journal();
        m.remove_wal();
        m.record_journal_write(PendingWrite::JournalCreate { header: vec![4] });
        m.sync_journal();
        assert_eq!(crash(&m).journal_bytes, Some(vec![2]));
        assert_eq!(crash(&m).wal_bytes, Some(vec![3]));
        m.sync_journal_dir();
        m.sync_wal_dir();
        assert_eq!(crash(&m).journal_bytes, Some(vec![4]));
        assert!(crash(&m).wal_bytes.is_none());
    }
}
