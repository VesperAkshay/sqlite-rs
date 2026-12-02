//! Storage backend abstractions (`SimBackend`), shared in-memory stores for
//! persistent handle reopens, and disk-backed database workspaces.

use std::collections::BTreeMap;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use sqlite_core::Database;
use sqlite_journal::{FileJournalStore, FileWalStore, JournalError, JournalStore};
use sqlite_storage::{
    DatabaseFile, LockLevel, LockableStore, PageId, PageSize, PageStore, StorageError,
    WritablePageStore, init_empty_database_page_one,
};
use sqlite_types::{DatabaseError, DatabaseHeader, decode_database_header_with_file_len};

use crate::fault::{
    FaultController, FaultInjectingJournal, FaultInjectingStore, FaultInjectingWal,
};
use crate::op::SimOp;

const DEFAULT_CACHE_CAPACITY: usize = 128;

/// Result returning an opened optional peer [`Database`] handle over backend stores.
pub type PeerHandleResult<S, J> = Result<Option<Database<S, J>>, Box<dyn Error>>;

/// Pluggable backend abstraction used by `sqlite-sim` runners (and designed for
/// N3.2 fault-injecting `PageStore` / `JournalStore` wrappers).
pub trait SimBackend {
    /// Concrete database page store handle type.
    type Store: LockableStore + WritablePageStore;
    /// Concrete rollback journal store handle type.
    type Journal: JournalStore;

    /// Opens the initial database handle with `page_size`.
    ///
    /// # Errors
    /// Returns an error if store/journal creation or opening fails.
    fn open_initial(
        &mut self,
        page_size: PageSize,
    ) -> Result<Database<Self::Store, Self::Journal>, Box<dyn Error>>;

    /// Reopens a fresh [`Database`] handle over the same underlying persisted bytes.
    ///
    /// # Errors
    /// Returns an error if reopening fails.
    fn reopen(&mut self) -> Result<Database<Self::Store, Self::Journal>, Box<dyn Error>>;

    /// Optionally opens a peer handle to validate warm cache coherence.
    ///
    /// # Errors
    /// Returns an error if opening the peer handle fails.
    fn open_peer(&mut self) -> PeerHandleResult<Self::Store, Self::Journal>;

    /// Hook invoked before each simulated step (used by N3.2 fault injection).
    fn on_step(&mut self, _step: usize, _op: &SimOp) {}

    /// Returns the on-disk database file path if this backend is file-backed.
    fn disk_path(&self) -> Option<&Path> {
        None
    }

    /// Returns `true` when this backend runs strictly in-memory (`:memory:` semantics).
    fn is_in_memory(&self) -> bool;
}

#[derive(Debug)]
struct SharedMemInner {
    page_size: PageSize,
    bytes: Vec<u8>,
    journal: Option<Vec<u8>>,
    locks: BTreeMap<u64, LockLevel>,
    next_handle_id: u64,
}

impl SharedMemInner {
    fn new(page_size: PageSize) -> Self {
        let mut bytes = vec![0_u8; page_size.as_usize()];
        init_empty_database_page_one(&mut bytes, page_size);
        Self {
            page_size,
            bytes,
            journal: None,
            locks: BTreeMap::new(),
            next_handle_id: 1,
        }
    }

    fn alloc_handle_id(&mut self) -> u64 {
        let id = self.next_handle_id;
        self.next_handle_id = self.next_handle_id.saturating_add(1);
        id
    }

    fn current_header(&self) -> Result<(DatabaseHeader, usize), StorageError> {
        let len = u64::try_from(self.bytes.len())
            .map_err(|_| StorageError::InvalidDatabase(DatabaseError::InvalidFileSize))?;
        if len == 0 {
            let mut empty = vec![0_u8; self.page_size.as_usize()];
            init_empty_database_page_one(&mut empty, self.page_size);
            let (mut hdr, usable) = decode_database_header_with_file_len(
                &empty,
                u64::try_from(empty.len()).unwrap_or(4096),
            )?;
            hdr.page_count = 0;
            return Ok((hdr, usable));
        }
        Ok(decode_database_header_with_file_len(&self.bytes, len)?)
    }

    fn transition_lock(&mut self, handle_id: u64, target: LockLevel) -> Result<(), StorageError> {
        let current = self
            .locks
            .get(&handle_id)
            .copied()
            .unwrap_or(LockLevel::Unlocked);
        if current == target {
            return Ok(());
        }
        if target == LockLevel::Unlocked {
            self.locks.remove(&handle_id);
            return Ok(());
        }
        let max_other = self
            .locks
            .iter()
            .filter(|&(&id, _)| id != handle_id)
            .map(|(_, &lvl)| lvl)
            .max()
            .unwrap_or(LockLevel::Unlocked);

        match target {
            LockLevel::Unlocked => unreachable!(),
            LockLevel::Shared => {
                if current < LockLevel::Shared && max_other >= LockLevel::Pending {
                    return Err(StorageError::Busy);
                }
            }
            LockLevel::Reserved => {
                if current < LockLevel::Shared {
                    return Err(StorageError::InvalidLockTransition {
                        from: current,
                        to: target,
                    });
                }
                if max_other >= LockLevel::Reserved {
                    return Err(StorageError::Busy);
                }
            }
            LockLevel::Pending => {
                if current < LockLevel::Shared {
                    return Err(StorageError::InvalidLockTransition {
                        from: current,
                        to: target,
                    });
                }
                if max_other >= LockLevel::Pending && current < LockLevel::Reserved {
                    return Err(StorageError::Busy);
                }
            }
            LockLevel::Exclusive => {
                if current < LockLevel::Shared {
                    return Err(StorageError::InvalidLockTransition {
                        from: current,
                        to: target,
                    });
                }
                if max_other >= LockLevel::Shared {
                    return Err(StorageError::Busy);
                }
            }
        }
        self.locks.insert(handle_id, target);
        Ok(())
    }
}

/// Shared in-memory [`PageStore`] that preserves committed bytes across handle
/// drop/reopen cycles and supports N3.2 crash-snapshot inspection.
#[derive(Debug)]
pub struct SharedMemStore {
    inner: Arc<Mutex<SharedMemInner>>,
    handle_id: u64,
    lock_level: LockLevel,
    header: DatabaseHeader,
    page_size: PageSize,
    usable_size: usize,
}

impl SharedMemStore {
    fn open_handle(inner: Arc<Mutex<SharedMemInner>>) -> Result<Self, StorageError> {
        let (handle_id, header, page_size, usable_size) = {
            let mut guard = inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let handle_id = guard.alloc_handle_id();
            let (header, usable_size) = guard.current_header()?;
            (handle_id, header, guard.page_size, usable_size)
        };
        Ok(Self {
            inner,
            handle_id,
            lock_level: LockLevel::Unlocked,
            header,
            page_size,
            usable_size,
        })
    }

    /// Returns a cloned byte snapshot of the shared in-memory database.
    #[must_use]
    pub fn snapshot_bytes(&self) -> Vec<u8> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bytes
            .clone()
    }
}

impl Drop for SharedMemStore {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.locks.remove(&self.handle_id);
        }
    }
}

impl PageStore for SharedMemStore {
    fn header(&self) -> &DatabaseHeader {
        &self.header
    }

    fn page_size(&self) -> PageSize {
        self.page_size
    }

    fn usable_size(&self) -> usize {
        self.usable_size
    }

    fn is_in_memory(&self) -> bool {
        true
    }

    fn read_page(&self, page_id: PageId, buf: &mut [u8]) -> Result<(), StorageError> {
        let expected = self.page_size.as_usize();
        if buf.len() != expected {
            return Err(StorageError::BufferLengthMismatch {
                expected,
                actual: buf.len(),
            });
        }
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if page_id.get() > self.header.page_count {
            return Err(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            });
        }
        let start = usize::try_from(page_id.zero_based_index())
            .ok()
            .and_then(|i| i.checked_mul(expected))
            .ok_or(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            })?;
        let end = start + expected;
        if end > guard.bytes.len() {
            return Err(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            });
        }
        buf.copy_from_slice(&guard.bytes[start..end]);
        Ok(())
    }

    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let len = u64::try_from(guard.bytes.len())
            .map_err(|_| StorageError::InvalidDatabase(DatabaseError::InvalidFileSize))?;
        if len < 100 {
            return Ok(None);
        }
        let mut window = [0_u8; 20];
        window.copy_from_slice(&guard.bytes[24..44]);
        Ok(Some((window, len)))
    }
}

impl LockableStore for SharedMemStore {
    fn lock_level(&self) -> LockLevel {
        self.lock_level
    }

    fn acquire_lock(&mut self, target: LockLevel) -> Result<(), StorageError> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.transition_lock(self.handle_id, target)?;
        self.lock_level = target;
        if target >= LockLevel::Shared {
            let (header, usable_size) = guard.current_header()?;
            self.header = header;
            self.usable_size = usable_size;
        }
        Ok(())
    }
}

impl WritablePageStore for SharedMemStore {
    fn is_writable(&self) -> bool {
        true
    }

    fn write_page(&mut self, page_id: PageId, data: &[u8]) -> Result<(), StorageError> {
        let expected = self.page_size.as_usize();
        if data.len() != expected {
            return Err(StorageError::BufferLengthMismatch {
                expected,
                actual: data.len(),
            });
        }
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if page_id.get() > self.header.page_count {
            return Err(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            });
        }
        let start = usize::try_from(page_id.zero_based_index())
            .ok()
            .and_then(|i| i.checked_mul(expected))
            .ok_or(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            })?;
        let end = start + expected;
        if end > guard.bytes.len() {
            return Err(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            });
        }
        guard.bytes[start..end].copy_from_slice(data);
        if page_id.get() == 1 {
            let (header, usable_size) = guard.current_header()?;
            self.header = header;
            self.usable_size = usable_size;
        }
        Ok(())
    }

    fn allocate_pages(&mut self, count: u32) -> Result<Vec<PageId>, StorageError> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let old_count = guard.current_header()?.0.page_count;
        let new_count = old_count
            .checked_add(count)
            .ok_or(StorageError::InvalidPageId(u32::MAX))?;
        let mut ids = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
        for offset in 1..=count {
            ids.push(PageId::new(old_count + offset)?);
        }
        let extra_bytes = usize::try_from(count)
            .ok()
            .and_then(|c| c.checked_mul(self.page_size.as_usize()))
            .ok_or(StorageError::InvalidPageId(u32::MAX))?;
        let new_len = guard
            .bytes
            .len()
            .checked_add(extra_bytes)
            .ok_or(StorageError::InvalidPageId(u32::MAX))?;
        guard.bytes.resize(new_len, 0);
        if old_count == 0 {
            let ps = self.page_size;
            init_empty_database_page_one(&mut guard.bytes, ps);
        }
        guard.bytes[28..32].copy_from_slice(&new_count.to_be_bytes());
        let (header, usable_size) = guard.current_header()?;
        self.header = header;
        self.usable_size = usable_size;
        Ok(ids)
    }

    fn truncate_pages(
        &mut self,
        page_count: u32,
        restored_page_one: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        if page_count == 0 {
            return Err(StorageError::InvalidPageId(0));
        }
        let expected = self.page_size.as_usize();
        if let Some(p1) = restored_page_one
            && p1.len() != expected
        {
            return Err(StorageError::BufferLengthMismatch {
                expected,
                actual: p1.len(),
            });
        }
        let target_len = usize::try_from(page_count)
            .ok()
            .and_then(|c| c.checked_mul(expected))
            .ok_or(StorageError::InvalidPageId(page_count))?;
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.bytes.truncate(target_len);
        if let Some(p1) = restored_page_one {
            guard.bytes[..expected].copy_from_slice(p1);
        }
        let (header, usable_size) = guard.current_header()?;
        self.header = header;
        self.usable_size = usable_size;
        Ok(())
    }

    fn sync(&mut self) -> Result<(), StorageError> {
        Ok(())
    }
}

/// Shared in-memory [`JournalStore`] paired with [`SharedMemStore`].
#[derive(Debug, Clone)]
pub struct SharedMemJournal {
    inner: Arc<Mutex<SharedMemInner>>,
}

impl JournalStore for SharedMemJournal {
    fn exists(&self) -> Result<bool, JournalError> {
        Ok(self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .journal
            .is_some())
    }

    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
        Ok(self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .journal
            .clone())
    }

    fn create_with_header(&mut self, header: &[u8]) -> Result<(), JournalError> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .journal = Some(header.to_vec());
        Ok(())
    }

    fn append(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let buf = guard.journal.as_mut().ok_or(JournalError::InvalidHeader)?;
        buf.extend_from_slice(bytes);
        Ok(())
    }

    fn write_at_start(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let buf = guard.journal.as_mut().ok_or(JournalError::InvalidHeader)?;
        if buf.len() < bytes.len() {
            buf.resize(bytes.len(), 0);
        }
        buf[..bytes.len()].copy_from_slice(bytes);
        Ok(())
    }

    fn sync(&mut self) -> Result<(), JournalError> {
        Ok(())
    }

    fn remove(&mut self) -> Result<(), JournalError> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .journal = None;
        Ok(())
    }
}

/// Persistent shared-memory [`SimBackend`] (`:memory:` semantics with handle reopen).
#[derive(Debug)]
pub struct InMemoryBackend {
    inner: Option<Arc<Mutex<SharedMemInner>>>,
}

impl Default for InMemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryBackend {
    /// Creates a fresh [`InMemoryBackend`].
    #[must_use]
    pub const fn new() -> Self {
        Self { inner: None }
    }
}

impl SimBackend for InMemoryBackend {
    type Store = SharedMemStore;
    type Journal = SharedMemJournal;

    fn open_initial(
        &mut self,
        page_size: PageSize,
    ) -> Result<Database<Self::Store, Self::Journal>, Box<dyn Error>> {
        let inner = Arc::new(Mutex::new(SharedMemInner::new(page_size)));
        self.inner = Some(Arc::clone(&inner));
        self.reopen()
    }

    fn reopen(&mut self) -> Result<Database<Self::Store, Self::Journal>, Box<dyn Error>> {
        let inner = self
            .inner
            .as_ref()
            .ok_or("InMemoryBackend reopened before open_initial")?;
        let store = SharedMemStore::open_handle(Arc::clone(inner))?;
        let journal = SharedMemJournal {
            inner: Arc::clone(inner),
        };
        Ok(Database::from_parts(
            store,
            journal,
            DEFAULT_CACHE_CAPACITY,
        )?)
    }

    fn open_peer(
        &mut self,
    ) -> Result<Option<Database<Self::Store, Self::Journal>>, Box<dyn Error>> {
        Ok(Some(self.reopen()?))
    }

    fn is_in_memory(&self) -> bool {
        true
    }
}

/// File-backed [`SimBackend`] using [`DatabaseFile`] and [`FileJournalStore`]
/// inside an isolated scratch directory cleaned up on drop.
#[derive(Debug)]
pub struct DiskBackend {
    dir: PathBuf,
    db_path: PathBuf,
    page_size: Option<PageSize>,
}

impl DiskBackend {
    /// Creates a disk backend targeting `dir/sim.db`.
    #[must_use]
    pub fn new(dir: PathBuf) -> Self {
        let db_path = dir.join("sim.db");
        Self {
            dir,
            db_path,
            page_size: None,
        }
    }
}

impl Drop for DiskBackend {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl SimBackend for DiskBackend {
    type Store = DatabaseFile;
    type Journal = FileJournalStore;

    fn open_initial(
        &mut self,
        page_size: PageSize,
    ) -> Result<Database<Self::Store, Self::Journal>, Box<dyn Error>> {
        if self.dir.exists() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
        std::fs::create_dir_all(&self.dir)?;
        self.page_size = Some(page_size);
        let store = if self.db_path.exists() {
            DatabaseFile::open_read_write(&self.db_path)?
        } else {
            DatabaseFile::create(&self.db_path, page_size)?
        };
        let journal = FileJournalStore::for_database(&self.db_path);
        Ok(Database::from_parts(
            store,
            journal,
            DEFAULT_CACHE_CAPACITY,
        )?)
    }

    fn reopen(&mut self) -> Result<Database<Self::Store, Self::Journal>, Box<dyn Error>> {
        let _page_size = self
            .page_size
            .ok_or("DiskBackend reopened before open_initial")?;
        let store = DatabaseFile::open_read_write(&self.db_path)?;
        let journal = FileJournalStore::for_database(&self.db_path);
        Ok(Database::from_parts(
            store,
            journal,
            DEFAULT_CACHE_CAPACITY,
        )?)
    }

    fn open_peer(
        &mut self,
    ) -> Result<Option<Database<Self::Store, Self::Journal>>, Box<dyn Error>> {
        Ok(Some(self.reopen()?))
    }

    fn disk_path(&self) -> Option<&Path> {
        Some(&self.db_path)
    }

    fn is_in_memory(&self) -> bool {
        false
    }
}

/// File-backed [`SimBackend`] decorating [`DatabaseFile`] and [`FileJournalStore`]
/// with [`FaultInjectingStore`] and [`FaultInjectingJournal`] driven by a shared
/// deterministic [`FaultController`].
#[derive(Debug)]
pub struct FaultDiskBackend {
    dir: PathBuf,
    db_path: PathBuf,
    page_size: Option<PageSize>,
    controller: Arc<Mutex<FaultController>>,
}

impl FaultDiskBackend {
    /// Creates a fault-injecting disk backend targeting `dir/sim.db`.
    #[must_use]
    pub fn new(dir: PathBuf, controller: Arc<Mutex<FaultController>>) -> Self {
        let db_path = dir.join("sim.db");
        Self {
            dir,
            db_path,
            page_size: None,
            controller,
        }
    }

    /// Returns a cloned handle to the shared [`FaultController`].
    #[must_use]
    pub fn controller(&self) -> Arc<Mutex<FaultController>> {
        Arc::clone(&self.controller)
    }
}

impl Drop for FaultDiskBackend {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl SimBackend for FaultDiskBackend {
    type Store = FaultInjectingStore<DatabaseFile>;
    type Journal = FaultInjectingJournal<FileJournalStore>;

    fn open_initial(
        &mut self,
        page_size: PageSize,
    ) -> Result<Database<Self::Store, Self::Journal>, Box<dyn Error>> {
        if self.dir.exists() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
        std::fs::create_dir_all(&self.dir)?;
        self.page_size = Some(page_size);

        let store = if self.db_path.exists() {
            DatabaseFile::open_read_write(&self.db_path)?
        } else {
            DatabaseFile::create(&self.db_path, page_size)?
        };
        let initial_db = std::fs::read(&self.db_path)?;
        let journal = FileJournalStore::for_database(&self.db_path);
        let initial_journal = journal.read_all()?;

        {
            let mut ctrl = self
                .controller
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ctrl.reset_model_from_bytes(initial_db, initial_journal);
            ctrl.set_setup_mode(true);
        }

        let wal = FileWalStore::for_database(&self.db_path);
        let db = Database::open_with_wal(
            FaultInjectingStore::new(store, Arc::clone(&self.controller)),
            FaultInjectingJournal::new(journal, Arc::clone(&self.controller)),
            Box::new(FaultInjectingWal::new(wal, Arc::clone(&self.controller))),
            DEFAULT_CACHE_CAPACITY,
        )?;
        self.controller
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .set_setup_mode(false);
        Ok(db)
    }

    fn reopen(&mut self) -> Result<Database<Self::Store, Self::Journal>, Box<dyn Error>> {
        let _page_size = self
            .page_size
            .ok_or("FaultDiskBackend reopened before open_initial")?;
        let store = DatabaseFile::open_read_write(&self.db_path)?;
        let journal = FileJournalStore::for_database(&self.db_path);
        let wal = FileWalStore::for_database(&self.db_path);
        Ok(Database::open_with_wal(
            FaultInjectingStore::new(store, Arc::clone(&self.controller)),
            FaultInjectingJournal::new(journal, Arc::clone(&self.controller)),
            Box::new(FaultInjectingWal::new(wal, Arc::clone(&self.controller))),
            DEFAULT_CACHE_CAPACITY,
        )?)
    }

    fn open_peer(&mut self) -> PeerHandleResult<Self::Store, Self::Journal> {
        Ok(Some(self.reopen()?))
    }

    fn on_step(&mut self, step: usize, _op: &SimOp) {
        let mut ctrl = self
            .controller
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ctrl.set_step(step);
    }

    fn disk_path(&self) -> Option<&Path> {
        Some(&self.db_path)
    }

    fn is_in_memory(&self) -> bool {
        false
    }
}
