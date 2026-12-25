//! Page-oriented database file storage and 5-state locking.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlite_types::{DatabaseHeader, decode_database_header_with_file_len};

use crate::lock::{
    LockKey, acquire_wal_writer_lock, bump_wal_checkpoint_epoch, has_external_shared_readers,
    next_lock_id, read_wal_checkpoint_epoch, release_wal_writer_lock, retry_on_busy,
    set_wal_checkpoint_os_lock_suspended, transition_lock, wal_lock_path_for,
};
use crate::{LockLevel, PageId, PageSize, StorageError};

/// Abstraction over a random-access SQLite page store.
pub trait PageStore {
    /// Returns the decoded SQLite database header.
    fn header(&self) -> &DatabaseHeader;

    /// Returns the validated database page size.
    fn page_size(&self) -> PageSize;

    /// Returns the usable byte count per page (`page_size - reserved_space`).
    fn usable_size(&self) -> usize;

    /// Returns the total number of pages in the database.
    fn page_count(&self) -> u32 {
        self.header().page_count
    }

    /// Returns `true` when this store is strictly in-memory (`:memory:`).
    fn is_in_memory(&self) -> bool {
        false
    }

    /// Returns the canonical filesystem path for file-backed stores, or `None`
    /// for in-memory/custom stores.
    fn database_path(&self) -> Option<&Path> {
        None
    }

    /// Reads the exact bytes of `page_id` into `buf`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::BufferLengthMismatch`] if `buf.len()` does not
    /// equal [`PageStore::page_size`], [`StorageError::PageOutOfRange`] if
    /// `page_id` exceeds `page_count`, or an I/O error on short/failed reads.
    fn read_page(&self, page_id: PageId, buf: &mut [u8]) -> Result<(), StorageError>;

    /// Reads the 20-byte header version window at offsets `[24..44)` (the
    /// 16-byte `db_file_vers` at `[24..40)` and 4-byte `schema_cookie` at
    /// `[40..44)`) alongside the backing store's physical byte length.
    ///
    /// Returns `Ok(None)` when the backing store is shorter than 100 bytes
    /// (truncated/uninitialized database header) or when the store implementation
    /// does not support version-window inspection.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if inspecting file length or reading `[24..44)` fails.
    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        Ok(None)
    }

    /// Returns the `(version_window, file_len)` captured during the most recent
    /// header refresh under the active lock, falling back to
    /// [`PageStore::read_version_window`] if no cached window is available.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if falling back to [`PageStore::read_version_window`] fails.
    fn cached_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        self.read_version_window()
    }

    /// Returns the filesystem modification timestamp captured during the most
    /// recent header read, if available.
    fn last_modified(&self) -> Option<std::time::SystemTime> {
        None
    }

    /// Reads the monotonic cross-process WAL checkpoint/reset epoch.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if reading the sidecar fails.
    fn read_wal_checkpoint_epoch(&self) -> Result<u64, StorageError> {
        Ok(0)
    }
}

/// SQLite 5-state lock management for a storage handle.
pub trait LockableStore: PageStore {
    /// Returns the [`LockLevel`] currently held by this handle.
    fn lock_level(&self) -> LockLevel;
    /// Retain a successfully acquired exclusive lock until normal mode resumes.
    fn retain_exclusive(&mut self, _enabled: bool) {}

    /// Transitions this handle's lock to `target` without blocking.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Busy`] on lock contention or
    /// [`StorageError::InvalidLockTransition`] on an illegal escalation.
    fn acquire_lock(&mut self, target: LockLevel) -> Result<(), StorageError>;

    /// Transitions this handle's lock to `target`, retrying on [`StorageError::Busy`]
    /// up to `timeout`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Busy`] if `timeout` expires while contended.
    fn acquire_lock_with_timeout(
        &mut self,
        target: LockLevel,
        timeout: Duration,
    ) -> Result<(), StorageError> {
        retry_on_busy(timeout, || self.acquire_lock(target))
    }

    /// Releases any held lock back to [`LockLevel::Unlocked`].
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if unlocking fails.
    fn release_lock(&mut self) -> Result<(), StorageError> {
        self.acquire_lock(LockLevel::Unlocked)
    }

    /// Temporarily suspends or restores the OS whole-file shared lock during an
    /// in-process WAL partial checkpoint backfill.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if unlocking or re-acquiring the OS lock fails.
    fn set_wal_checkpoint_os_lock_suspended(&mut self, _suspend: bool) -> Result<(), StorageError> {
        Ok(())
    }

    /// Acquires the L1 WAL writer/checkpointer lock (`<db>-wal-lck` on disk) without blocking.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Busy`] on contention or [`StorageError::Io`] on OS failure.
    fn acquire_wal_writer_lock(&mut self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Acquires the L1 WAL writer/checkpointer lock, retrying on [`StorageError::Busy`]
    /// up to `timeout`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Busy`] if `timeout` expires while contended.
    fn acquire_wal_writer_lock_with_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<(), StorageError> {
        retry_on_busy(timeout, || self.acquire_wal_writer_lock())
    }

    /// Releases the L1 WAL writer/checkpointer lock while keeping the cached handle open.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if unlocking fails.
    fn release_wal_writer_lock(&mut self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Increments the monotonic cross-process WAL checkpoint/reset epoch (caller holds L1).
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if updating the sidecar fails.
    fn bump_wal_checkpoint_epoch(&mut self) -> Result<u64, StorageError> {
        Ok(0)
    }

    /// Returns `true` if another OS process holds a `Shared` lock on the database file.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if probing the OS lock fails.
    fn has_external_shared_readers(&mut self) -> Result<bool, StorageError> {
        Ok(false)
    }

    /// Drops the cached L1 handle and removes `<db>-wal-lck` (caller holds L2 `Exclusive`).
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if removing the sidecar fails.
    fn remove_wal_writer_lock_file(&mut self) -> Result<(), StorageError> {
        Ok(())
    }
}

/// Writable extension of [`PageStore`] for mutating and flushing database pages.
pub trait WritablePageStore: PageStore {
    /// Replace a complete journal-protected image with a different page size.
    /// # Errors
    /// Returns an error for unsupported stores, malformed images or failed writes.
    fn replace_image(&mut self, _pages: &[Vec<u8>]) -> Result<(), StorageError> {
        Err(std::io::Error::other("page resize unsupported").into())
    }
    /// Returns `true` if this handle allows writes.
    fn is_writable(&self) -> bool;

    /// Writes `data` to `page_id`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ReadOnly`] if opened read-only,
    /// [`StorageError::BufferLengthMismatch`] if `data.len()` does not match
    /// [`PageStore::page_size`], [`StorageError::PageOutOfRange`] if `page_id`
    /// exceeds `page_count`, or [`StorageError::Io`] on write failure.
    fn write_page(&mut self, page_id: PageId, data: &[u8]) -> Result<(), StorageError>;

    /// Writes a contiguous multi-page buffer `pages` starting at `start_page`.
    ///
    /// The default implementation validates non-empty page-size alignment and range,
    /// then delegates page-by-page to [`WritablePageStore::write_page`].
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ReadOnly`] if opened read-only,
    /// [`StorageError::BufferLengthMismatch`] if `pages` is empty or not aligned to
    /// [`PageStore::page_size`], [`StorageError::PageOutOfRange`] if any page in the run
    /// exceeds `page_count`, [`StorageError::InvalidDatabase`] if a candidate Page 1 header
    /// is invalid, or [`StorageError::Io`] on write failure.
    fn write_contiguous_pages(
        &mut self,
        start_page: PageId,
        pages: &[u8],
    ) -> Result<(), StorageError> {
        let (page_size, _) =
            validate_contiguous_range(self.page_size(), self.page_count(), start_page, pages)?;
        for (idx, chunk) in pages.chunks_exact(page_size).enumerate() {
            let offset = u32::try_from(idx).map_err(|_| StorageError::InvalidPageId(u32::MAX))?;
            let page_num = start_page
                .get()
                .checked_add(offset)
                .ok_or(StorageError::InvalidPageId(u32::MAX))?;
            self.write_page(PageId::new(page_num)?, chunk)?;
        }
        Ok(())
    }

    /// Appends `count` zeroed pages atomically, updates the header page count once,
    /// and returns the newly allocated [`PageId`]s in ascending order.
    ///
    /// On failure, any partially appended bytes and header changes are rolled back.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ReadOnly`] if opened read-only,
    /// [`StorageError::PageOutOfRange`] if `page_count` would overflow `u32`,
    /// or [`StorageError::Io`] on I/O failure.
    fn allocate_pages(&mut self, count: u32) -> Result<Vec<PageId>, StorageError>;

    /// Appends one zeroed page to the database, updates the header page count,
    /// and returns the newly allocated [`PageId`].
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ReadOnly`] if opened read-only,
    /// [`StorageError::PageOutOfRange`] if `page_count` would overflow `u32`,
    /// or [`StorageError::Io`] on I/O failure.
    fn allocate_page(&mut self) -> Result<PageId, StorageError> {
        let mut ids = self.allocate_pages(1)?;
        ids.pop().ok_or(StorageError::InvalidPageId(0))
    }

    /// Truncates the database back to `page_count` pages (used during rollback recovery),
    /// optionally restoring `restored_page_one` in the same step so page 1's header
    /// matches the truncated file length.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ReadOnly`] if opened read-only,
    /// [`StorageError::InvalidPageId`] if `page_count == 0`,
    /// [`StorageError::BufferLengthMismatch`] if `restored_page_one` has the wrong length,
    /// or [`StorageError::Io`] / [`StorageError::InvalidDatabase`] on failure.
    fn truncate_pages(
        &mut self,
        page_count: u32,
        restored_page_one: Option<&[u8]>,
    ) -> Result<(), StorageError>;

    /// Flushes OS file buffers to disk.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::ReadOnly`] if opened read-only or
    /// [`StorageError::Io`] on sync failure.
    fn sync(&mut self) -> Result<(), StorageError>;

    /// Synchronizes the parent directory containing the database file so newly
    /// created directory entries become durable on Unix.
    ///
    /// Defaults to a no-op for in-memory or custom stores without a directory.
    /// On non-Unix platforms (e.g. Windows), this is an intentional no-op
    /// matching SQLite's Windows VFS.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Io`] if opening or syncing the parent directory
    /// fails on Unix.
    fn sync_parent_dir(&mut self) -> Result<(), StorageError> {
        Ok(())
    }
}

/// Synchronizes the parent directory containing `path` to durable storage.
///
/// On Unix, maps `None` or empty `path.parent()` to `.`, opens the directory
/// with [`File::open`], and calls [`File::sync_all`].
///
/// On non-Unix platforms (Windows), this is an intentional no-op because
/// Windows does not support `FlushFileBuffers` on directory handles and
/// `File::open(dir)` returns `ERROR_ACCESS_DENIED`, matching SQLite's Windows
/// VFS (`os_win.c`).
///
/// # Errors
///
/// Returns [`StorageError::Io`] if opening or syncing the directory fails on Unix.
#[cfg(unix)]
pub fn sync_parent_dir(path: &Path) -> Result<(), StorageError> {
    let dir = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let dir_file = File::open(dir)?;
    dir_file.sync_all()?;
    Ok(())
}

/// Synchronizes the parent directory containing `path` to durable storage.
///
/// Intentional no-op on non-Unix platforms (Windows): Windows does not support
/// `FlushFileBuffers` on directory handles and `File::open(dir)` returns
/// `ERROR_ACCESS_DENIED`, matching SQLite's Windows VFS (`os_win.c`).
///
/// # Errors
///
/// Never returns an error on non-Unix platforms.
#[cfg(not(unix))]
#[allow(clippy::unnecessary_wraps)]
pub fn sync_parent_dir(_path: &Path) -> Result<(), StorageError> {
    Ok(())
}

/// Handle to a SQLite database file on disk.
///
/// Reads and writes directly against the main database file; does not replay
/// rollback journals or WAL snapshots.
#[derive(Debug)]
pub struct DatabaseFile {
    file: Mutex<File>,
    lock_file: File,
    #[cfg(windows)]
    pending_probe: Option<File>,
    wal_lck_file: Mutex<Option<File>>,
    #[cfg(unix)]
    wal_lck_dev_ino: Mutex<Option<(u64, u64)>>,
    lock_key: LockKey,
    lock_handle_id: u64,
    retained_writer: bool,
    retain: bool,
    lock_level: LockLevel,
    writable: bool,
    header: DatabaseHeader,
    page_size: PageSize,
    usable_size: usize,
    cached_version_window: Option<([u8; 20], u64)>,
    cached_modified: Option<std::time::SystemTime>,
}

impl DatabaseFile {
    /// Creates a brand-new SQLite database file initialized with a valid 1-page
    /// `sqlite_schema` leaf root and opens it in read-write mode.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if `page_size` is invalid or creating/writing the file fails.
    pub fn create<P: AsRef<Path>>(path: P, page_size: PageSize) -> Result<Self, StorageError> {
        let mut page1 = vec![0_u8; page_size.as_usize()];
        init_empty_database_page_one(&mut page1, page_size);
        {
            let mut file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(path.as_ref())?;
            file.write_all(&page1)?;
            file.sync_all()?;
        }
        sync_parent_dir(path.as_ref())?;
        Self::open_read_write(path)
    }

    /// Opens an existing SQLite database file in read-write mode and validates its header.
    ///
    /// If a rollback journal (`<db>-journal`) is currently present on disk, header
    /// file-size consistency checks are deferred until hot-journal recovery runs.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the file cannot be opened for writing, its
    /// header is truncated or invalid, or its physical size is inconsistent
    /// with its header.
    pub fn open_read_write<P: AsRef<Path>>(path: P) -> Result<Self, StorageError> {
        let canonical = std::fs::canonicalize(path.as_ref())?;
        let file = OpenOptions::new().read(true).write(true).open(&canonical)?;
        let mut journal_os = canonical.as_os_str().to_os_string();
        journal_os.push("-journal");
        let allow_hot_size_mismatch = Path::new(&journal_os).exists();
        Self::from_file(file, canonical, true, allow_hot_size_mismatch)
    }

    /// Opens an existing SQLite database file in read-only mode and validates its header.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the file cannot be opened, its header is
    /// truncated or invalid, or its physical size is inconsistent with its header.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, StorageError> {
        let canonical = std::fs::canonicalize(path.as_ref())?;
        let file = File::open(&canonical)?;
        Self::from_file(file, canonical, false, false)
    }

    /// Re-reads the 100-byte database header from disk and refreshes cached header state
    /// (used after acquiring a `Shared` lock when another writer may have committed).
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if reading or validating the header fails.
    pub fn refresh_header(&mut self) -> Result<(), StorageError> {
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.base_header_validations += 1;
        });
        let mut file = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let meta = file.metadata()?;
        let file_len = meta.len();
        self.cached_modified = meta.modified().ok();
        if file_len == 0 {
            let page_size = PageSize::new(4096)?;
            self.header = DatabaseHeader {
                page_size: page_size.get(),
                page_count: 0,
                write_version: 1,
                read_version: 1,
                largest_root_btree_page: 0,
                incremental_vacuum: 0,
            };
            self.usable_size = page_size.as_usize();
            self.page_size = page_size;
            self.cached_version_window = None;
            return Ok(());
        }
        let mut header_bytes = [0_u8; 100];
        file.seek(SeekFrom::Start(0))?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| p.read_path.file_reads += 1);
        file.read_exact(&mut header_bytes)?;
        let (header, usable_size) = decode_database_header_with_file_len(&header_bytes, file_len)?;
        if header.forces_read_only() {
            self.writable = false;
        }
        self.header = header;
        self.usable_size = usable_size;
        self.page_size = PageSize::new(self.header.page_size)?;
        let mut window = [0_u8; 20];
        window.copy_from_slice(&header_bytes[24..44]);
        self.cached_version_window = Some((window, file_len));
        Ok(())
    }

    fn from_file(
        mut file: File,
        canonical_path: std::path::PathBuf,
        writable: bool,
        allow_hot_size_mismatch: bool,
    ) -> Result<Self, StorageError> {
        let meta = file.metadata()?;
        let file_len = meta.len();
        let cached_modified = meta.modified().ok();
        if file_len == 0 {
            let page_size = PageSize::new(4096)?;
            let header = DatabaseHeader {
                page_size: page_size.get(),
                page_count: 0,
                write_version: 1,
                read_version: 1,
                largest_root_btree_page: 0,
                incremental_vacuum: 0,
            };
            let lock_file = file.try_clone()?;
            return Ok(Self {
                file: Mutex::new(file),
                lock_file,
                #[cfg(windows)]
                pending_probe: None,
                wal_lck_file: Mutex::new(None),
                #[cfg(unix)]
                wal_lck_dev_ino: Mutex::new(None),
                lock_key: LockKey::File(canonical_path),
                lock_handle_id: next_lock_id(),
                retained_writer: false,
                retain: false,
                lock_level: LockLevel::Unlocked,
                writable,
                header,
                page_size,
                usable_size: page_size.as_usize(),
                cached_version_window: None,
                cached_modified,
            });
        }

        let mut header_bytes = [0_u8; 100];
        #[cfg(windows)]
        let (file_len, cached_modified) = {
            const ERROR_LOCK_VIOLATION: i32 = 33;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            loop {
                file.seek(SeekFrom::Start(0))?;
                match file.read_exact(&mut header_bytes) {
                    Ok(()) => {
                        let meta = file.metadata()?;
                        break (meta.len(), meta.modified().ok());
                    }
                    Err(err)
                        if err.raw_os_error() == Some(ERROR_LOCK_VIOLATION)
                            && std::time::Instant::now() < deadline =>
                    {
                        std::thread::sleep(std::time::Duration::from_millis(2));
                    }
                    Err(err) => return Err(err.into()),
                }
            }
        };
        #[cfg(not(windows))]
        {
            file.read_exact(&mut header_bytes)?;
        }

        let (header, usable_size) =
            match decode_database_header_with_file_len(&header_bytes, file_len) {
                Ok(pair) => pair,
                Err(sqlite_types::DatabaseError::InvalidFileSize) if allow_hot_size_mismatch => {
                    // During an interrupted transaction with a hot journal, physical
                    // file size may temporarily diverge from page 1's header count.
                    let mut patched = header_bytes;
                    patched[28..32].copy_from_slice(&0_u32.to_be_bytes());
                    decode_database_header_with_file_len(&patched, file_len)?
                }
                Err(err) => return Err(StorageError::InvalidDatabase(err)),
            };
        let writable = writable && !header.forces_read_only();
        let page_size = PageSize::new(header.page_size)?;
        let lock_file = file.try_clone()?;

        let mut window = [0_u8; 20];
        window.copy_from_slice(&header_bytes[24..44]);
        Ok(Self {
            file: Mutex::new(file),
            lock_file,
            #[cfg(windows)]
            pending_probe: None,
            wal_lck_file: Mutex::new(None),
            #[cfg(unix)]
            wal_lck_dev_ino: Mutex::new(None),
            lock_key: LockKey::File(canonical_path),
            lock_handle_id: next_lock_id(),
            retained_writer: false,
            retain: false,
            lock_level: LockLevel::Unlocked,
            writable,
            header,
            page_size,
            usable_size,
            cached_version_window: Some((window, file_len)),
            cached_modified,
        })
    }

    fn page_byte_offset(&self, page_id: PageId) -> Result<u64, StorageError> {
        if page_id.get() > self.header.page_count {
            return Err(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            });
        }

        page_id
            .zero_based_index()
            .checked_mul(u64::from(self.page_size.get()))
            .ok_or(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            })
    }

    fn validate_buf_len(&self, len: usize) -> Result<(), StorageError> {
        let expected = self.page_size.as_usize();
        if len != expected {
            return Err(StorageError::BufferLengthMismatch {
                expected,
                actual: len,
            });
        }
        Ok(())
    }
}

fn validate_contiguous_range(
    page_size: PageSize,
    page_count: u32,
    start_page: PageId,
    pages: &[u8],
) -> Result<(usize, PageId), StorageError> {
    let expected = page_size.as_usize();
    if pages.is_empty() || !pages.len().is_multiple_of(expected) {
        return Err(StorageError::BufferLengthMismatch {
            expected,
            actual: pages.len(),
        });
    }
    if start_page.get() > page_count {
        return Err(StorageError::PageOutOfRange {
            page_id: start_page,
            page_count,
        });
    }
    let num_pages =
        u32::try_from(pages.len() / expected).map_err(|_| StorageError::InvalidPageId(u32::MAX))?;
    let end_page_num = start_page
        .get()
        .checked_add(num_pages - 1)
        .ok_or(StorageError::InvalidPageId(u32::MAX))?;
    let end_page = PageId::new(end_page_num)?;
    if end_page.get() > page_count {
        return Err(StorageError::PageOutOfRange {
            page_id: end_page,
            page_count,
        });
    }
    Ok((expected, end_page))
}

pub(crate) fn image_header(
    pages: &[Vec<u8>],
) -> Result<(DatabaseHeader, usize, PageSize), StorageError> {
    let invalid = || StorageError::InvalidDatabase(sqlite_types::DatabaseError::InvalidFileSize);
    let first = pages.first().ok_or_else(invalid)?;
    let size = PageSize::new(u32::try_from(first.len()).map_err(|_| invalid())?)?;
    if pages.iter().any(|p| p.len() != first.len()) {
        return Err(invalid());
    }
    let (header, usable) = validate_page_one_candidate(
        first,
        size,
        u32::try_from(pages.len()).map_err(|_| invalid())?,
    )?;
    Ok((header, usable, size))
}

fn validate_page_one_candidate(
    page_one: &[u8],
    expected_page_size: PageSize,
    target_page_count: u32,
) -> Result<(DatabaseHeader, usize), StorageError> {
    if target_page_count == 0 {
        return Err(StorageError::InvalidDatabase(
            sqlite_types::DatabaseError::InvalidFileSize,
        ));
    }
    let expected_file_len = u64::from(target_page_count)
        .checked_mul(u64::from(expected_page_size.get()))
        .ok_or(StorageError::InvalidDatabase(
            sqlite_types::DatabaseError::InvalidFileSize,
        ))?;
    let (header, usable_size) = decode_database_header_with_file_len(page_one, expected_file_len)?;
    if header.page_size != expected_page_size.get() {
        return Err(StorageError::InvalidDatabase(
            sqlite_types::DatabaseError::InvalidPageSize(header.page_size),
        ));
    }
    if header.page_count != target_page_count {
        return Err(StorageError::InvalidDatabase(
            sqlite_types::DatabaseError::InvalidFileSize,
        ));
    }
    Ok((header, usable_size))
}

impl Drop for DatabaseFile {
    fn drop(&mut self) {
        let _ = transition_lock(
            &self.lock_key,
            self.lock_handle_id,
            LockLevel::Unlocked,
            Some(&self.lock_file),
            #[cfg(windows)]
            None,
        );
        let lck_guard = self
            .wal_lck_file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = release_wal_writer_lock(&self.lock_key, self.lock_handle_id, lck_guard.as_ref());
    }
}

impl PageStore for DatabaseFile {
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
        false
    }

    fn database_path(&self) -> Option<&Path> {
        match &self.lock_key {
            LockKey::File(path) => Some(path.as_path()),
            LockKey::Memory(_) => None,
        }
    }

    fn read_page(&self, page_id: PageId, buf: &mut [u8]) -> Result<(), StorageError> {
        self.validate_buf_len(buf.len())?;
        let offset = self.page_byte_offset(page_id)?;

        let mut file = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        file.seek(SeekFrom::Start(offset))?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| p.read_path.file_reads += 1);
        file.read_exact(buf)?;
        Ok(())
    }

    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.base_header_validations += 1;
        });
        let mut file = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let file_len = file.metadata()?.len();
        if file_len < 100 {
            return Ok(None);
        }
        let mut window = [0_u8; 20];
        file.seek(SeekFrom::Start(24))?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| p.read_path.file_reads += 1);
        file.read_exact(&mut window)?;
        Ok(Some((window, file_len)))
    }

    fn cached_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        if let Some(window) = self.cached_version_window {
            return Ok(Some(window));
        }
        self.read_version_window()
    }

    fn last_modified(&self) -> Option<std::time::SystemTime> {
        self.cached_modified
    }

    fn read_wal_checkpoint_epoch(&self) -> Result<u64, StorageError> {
        let lck_guard = self
            .wal_lck_file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        read_wal_checkpoint_epoch(&self.lock_key, lck_guard.as_ref())
    }
}

impl LockableStore for DatabaseFile {
    fn retain_exclusive(&mut self, enabled: bool) {
        self.retain = enabled;
    }

    fn lock_level(&self) -> LockLevel {
        self.lock_level
    }

    fn acquire_lock(&mut self, target: LockLevel) -> Result<(), StorageError> {
        if self.retain && self.lock_level == LockLevel::Exclusive {
            return Ok(());
        }
        let prev_level = self.lock_level;
        let new_level = transition_lock(
            &self.lock_key,
            self.lock_handle_id,
            target,
            Some(&self.lock_file),
            #[cfg(windows)]
            Some(&mut self.pending_probe),
        )?;
        self.lock_level = new_level;
        if target >= LockLevel::Shared {
            #[cfg(feature = "write-profile")]
            let header_at = std::time::Instant::now();
            if let Err(err) = self.refresh_header() {
                let recovery_or_wal_active = match &self.lock_key {
                    LockKey::File(db_path) => {
                        let mut j_os = db_path.as_os_str().to_os_string();
                        j_os.push("-journal");
                        let mut w_os = db_path.as_os_str().to_os_string();
                        w_os.push("-wal");
                        std::path::PathBuf::from(j_os).exists()
                            || (matches!(err, StorageError::InvalidDatabase(_))
                                && std::path::PathBuf::from(w_os).exists())
                    }
                    LockKey::Memory(_) => false,
                };
                if !recovery_or_wal_active {
                    self.cached_version_window = None;
                    if let Ok(rolled_back) = transition_lock(
                        &self.lock_key,
                        self.lock_handle_id,
                        prev_level,
                        Some(&self.lock_file),
                        #[cfg(windows)]
                        None,
                    ) {
                        self.lock_level = rolled_back;
                    }
                    return Err(err);
                }
            }
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.read_path.header_ns += header_at.elapsed().as_nanos();
            });
        } else if target == LockLevel::Unlocked {
            self.cached_version_window = None;
            if self.retained_writer {
                self.release_wal_writer_lock()?;
            }
        }
        Ok(())
    }

    fn set_wal_checkpoint_os_lock_suspended(&mut self, suspend: bool) -> Result<(), StorageError> {
        set_wal_checkpoint_os_lock_suspended(&self.lock_key, Some(&self.lock_file), suspend)
    }

    fn acquire_wal_writer_lock(&mut self) -> Result<(), StorageError> {
        if self.retained_writer {
            return Ok(());
        }
        let mut lck_guard = self
            .wal_lck_file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        #[cfg(unix)]
        let mut dev_ino_guard = self
            .wal_lck_dev_ino
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        acquire_wal_writer_lock(
            &self.lock_key,
            self.lock_handle_id,
            Some(&mut *lck_guard),
            #[cfg(unix)]
            Some(&mut *dev_ino_guard),
        )?;
        self.retained_writer = self.retain;
        Ok(())
    }

    fn release_wal_writer_lock(&mut self) -> Result<(), StorageError> {
        if self.retained_writer
            && self.retain
            && self.lock_level == LockLevel::Exclusive
            && self.header.is_wal_mode()
        {
            return Ok(());
        }
        self.retained_writer = false;

        let lck_guard = self
            .wal_lck_file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        release_wal_writer_lock(&self.lock_key, self.lock_handle_id, lck_guard.as_ref())
    }

    fn bump_wal_checkpoint_epoch(&mut self) -> Result<u64, StorageError> {
        let mut lck_guard = self
            .wal_lck_file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        bump_wal_checkpoint_epoch(&self.lock_key, Some(&mut *lck_guard))
    }

    fn has_external_shared_readers(&mut self) -> Result<bool, StorageError> {
        has_external_shared_readers(&self.lock_key, Some(&self.lock_file))
    }

    fn remove_wal_writer_lock_file(&mut self) -> Result<(), StorageError> {
        let mut lck_guard = self
            .wal_lck_file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(f) = lck_guard.as_mut() {
            let _ = f.set_len(0);
        }
        let _ = release_wal_writer_lock(&self.lock_key, self.lock_handle_id, lck_guard.as_ref());
        *lck_guard = None;
        #[cfg(unix)]
        {
            *self
                .wal_lck_dev_ino
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        }
        if let LockKey::File(db_path) = &self.lock_key {
            let lck_path = wal_lock_path_for(db_path);
            match std::fs::remove_file(&lck_path) {
                Ok(()) => {}
                Err(err)
                    if err.kind() == std::io::ErrorKind::NotFound
                        || err.kind() == std::io::ErrorKind::PermissionDenied => {}
                Err(err) => return Err(StorageError::Io(err)),
            }
        }
        Ok(())
    }
}

impl WritablePageStore for DatabaseFile {
    fn replace_image(&mut self, pages: &[Vec<u8>]) -> Result<(), StorageError> {
        if !self.is_writable() {
            return Err(StorageError::ReadOnly);
        }
        let (header, usable, size) = crate::file::image_header(pages)?;
        let len = u64::from(header.page_count) * u64::from(size.get());
        let mut file = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        file.seek(SeekFrom::Start(0))?;
        for page in pages {
            file.write_all(page)?;
        }
        file.set_len(len)?;
        self.cached_version_window = None;
        self.cached_modified = None;
        self.header = header;
        self.page_size = size;
        self.usable_size = usable;
        Ok(())
    }

    fn is_writable(&self) -> bool {
        self.writable
    }

    fn write_page(&mut self, page_id: PageId, data: &[u8]) -> Result<(), StorageError> {
        if !self.writable {
            return Err(StorageError::ReadOnly);
        }
        self.validate_buf_len(data.len())?;
        let offset = self.page_byte_offset(page_id)?;
        let pending_header = if page_id.get() == 1 {
            Some(validate_page_one_candidate(
                data,
                self.page_size,
                self.header.page_count,
            )?)
        } else {
            None
        };

        let mut file = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(data)?;

        if let Some((header, usable_size)) = pending_header {
            self.header = header;
            self.usable_size = usable_size;
            self.cached_version_window = None;
        }

        Ok(())
    }

    fn write_contiguous_pages(
        &mut self,
        start_page: PageId,
        pages: &[u8],
    ) -> Result<(), StorageError> {
        if !self.writable {
            return Err(StorageError::ReadOnly);
        }
        let (page_size, _) =
            validate_contiguous_range(self.page_size, self.header.page_count, start_page, pages)?;
        let offset = self.page_byte_offset(start_page)?;
        let pending_header = if start_page.get() == 1 {
            Some(validate_page_one_candidate(
                &pages[..page_size],
                self.page_size,
                self.header.page_count,
            )?)
        } else {
            None
        };

        let mut file = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(pages)?;

        if let Some((header, usable_size)) = pending_header {
            self.header = header;
            self.usable_size = usable_size;
            self.cached_version_window = None;
        }

        Ok(())
    }

    fn allocate_pages(&mut self, count: u32) -> Result<Vec<PageId>, StorageError> {
        if !self.writable {
            return Err(StorageError::ReadOnly);
        }
        if count == 0 {
            return Ok(Vec::new());
        }

        let old_count = self.header.page_count;
        let new_count = old_count
            .checked_add(count)
            .ok_or(StorageError::InvalidPageId(u32::MAX))?;

        let mut ids = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
        for offset in 1..=count {
            ids.push(PageId::new(old_count + offset)?);
        }

        let page_size_u64 = u64::from(self.page_size.get());
        let old_len = u64::from(old_count) * page_size_u64;
        let zeros = vec![0_u8; self.page_size.as_usize()];

        let mut file = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let mut old_header = [0_u8; 100];
        if old_count == 0 {
            let mut init_p1 = vec![0_u8; self.page_size.as_usize()];
            init_empty_database_page_one(&mut init_p1, self.page_size);
            old_header.copy_from_slice(&init_p1[..100]);
        } else {
            file.seek(SeekFrom::Start(0))?;
            file.read_exact(&mut old_header)?;
        }

        let write_result: Result<(), StorageError> = (|| {
            file.seek(SeekFrom::Start(old_len))?;
            for _ in 0..count {
                file.write_all(&zeros)?;
            }

            let mut new_header = old_header;
            patch_header_page_count(&mut new_header, new_count);
            file.seek(SeekFrom::Start(0))?;
            file.write_all(&new_header)?;
            Ok(())
        })();

        if let Err(err) = write_result {
            let _ = file.set_len(old_len);
            let _ = file.seek(SeekFrom::Start(0));
            let _ = file.write_all(&old_header);
            return Err(err);
        }

        self.header.page_count = new_count;
        self.cached_version_window = None;
        Ok(ids)
    }

    fn truncate_pages(
        &mut self,
        page_count: u32,
        restored_page_one: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        if !self.writable {
            return Err(StorageError::ReadOnly);
        }
        if page_count == 0 {
            return Err(StorageError::InvalidPageId(0));
        }
        if let Some(p1) = restored_page_one {
            self.validate_buf_len(p1.len())?;
        }
        let target_len = u64::from(page_count)
            .checked_mul(u64::from(self.page_size.get()))
            .ok_or(StorageError::InvalidPageId(page_count))?;

        let mut file = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        file.set_len(target_len)?;

        if let Some(p1) = restored_page_one {
            file.seek(SeekFrom::Start(0))?;
            file.write_all(p1)?;
        }

        let mut header_bytes = [0_u8; 100];
        file.seek(SeekFrom::Start(0))?;
        file.read_exact(&mut header_bytes)?;
        let (header, usable_size) =
            decode_database_header_with_file_len(&header_bytes, target_len)?;
        self.header = header;
        self.usable_size = usable_size;
        self.cached_version_window = None;
        Ok(())
    }

    fn sync(&mut self) -> Result<(), StorageError> {
        if !self.writable {
            return Err(StorageError::ReadOnly);
        }
        let file = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        file.sync_all()?;
        Ok(())
    }

    fn sync_parent_dir(&mut self) -> Result<(), StorageError> {
        if !self.writable {
            return Err(StorageError::ReadOnly);
        }
        match &self.lock_key {
            LockKey::File(path) => sync_parent_dir(path),
            LockKey::Memory(_) => Ok(()),
        }
    }
}

fn patch_header_page_count(header: &mut [u8], new_page_count: u32) {
    let change_counter = u32::from_be_bytes([header[24], header[25], header[26], header[27]]);
    let next_counter = change_counter.wrapping_add(1);
    header[24..28].copy_from_slice(&next_counter.to_be_bytes());
    header[28..32].copy_from_slice(&new_page_count.to_be_bytes());
    header[92..96].copy_from_slice(&next_counter.to_be_bytes());
}

/// Initializes `page1` (100-byte database header + empty `sqlite_schema` leaf B-tree root)
/// for a brand-new 1-page SQLite Format 3 database.
pub fn init_empty_database_page_one(page1: &mut [u8], page_size: PageSize) {
    page1.fill(0);
    page1[0..16].copy_from_slice(b"SQLite format 3\0");
    let encoded_size: u16 = if page_size.get() == 65_536 {
        1
    } else {
        u16::try_from(page_size.get()).unwrap_or(0)
    };
    page1[16..18].copy_from_slice(&encoded_size.to_be_bytes());
    page1[18] = 1; // write version: rollback journal
    page1[19] = 1; // read version: rollback journal
    page1[20] = 0; // reserved bytes per page
    page1[21] = 64; // max embedded payload fraction
    page1[22] = 32; // min embedded payload fraction
    page1[23] = 32; // leaf payload fraction
    page1[24..28].copy_from_slice(&1_u32.to_be_bytes()); // file change counter
    page1[28..32].copy_from_slice(&1_u32.to_be_bytes()); // page count = 1
    page1[40..44].copy_from_slice(&1_u32.to_be_bytes()); // schema cookie
    page1[44..48].copy_from_slice(&4_u32.to_be_bytes()); // schema format 4
    page1[56..60].copy_from_slice(&1_u32.to_be_bytes()); // UTF-8 text encoding
    page1[92..96].copy_from_slice(&1_u32.to_be_bytes()); // version-valid-for
    page1[96..100].copy_from_slice(&3_054_001_u32.to_be_bytes());

    // Initialize empty LeafTable (0x0D) B-tree header at offset 100 for sqlite_schema.
    page1[100] = 0x0D;
    let encoded_usable: u16 = if page_size.get() == 65_536 {
        0
    } else {
        encoded_size
    };
    page1[105..107].copy_from_slice(&encoded_usable.to_be_bytes());
}

/// Initializes `page1` for a brand-new 1-page SQLite Format 3 database with `reserved_bytes_per_page`.
pub fn init_empty_database_page_one_with_reserved(
    page1: &mut [u8],
    page_size: PageSize,
    reserved_bytes_per_page: u8,
) {
    init_empty_database_page_one(page1, page_size);
    page1[20] = reserved_bytes_per_page;
    let usable = page_size
        .as_usize()
        .saturating_sub(usize::from(reserved_bytes_per_page));
    let encoded_usable: u16 = if usable == 65_536 {
        0
    } else {
        u16::try_from(usable).unwrap_or(0)
    };
    page1[105..107].copy_from_slice(&encoded_usable.to_be_bytes());
}

/// In-memory [`WritablePageStore`] and [`LockableStore`] backed by a shared byte buffer.
#[derive(Debug)]
pub struct MemoryPageStore {
    bytes: Arc<Mutex<Vec<u8>>>,
    lock_key: LockKey,
    lock_handle_id: u64,
    lock_level: LockLevel,
    header: DatabaseHeader,
    page_size: PageSize,
    usable_size: usize,
}

impl Clone for MemoryPageStore {
    /// Clones into an independent in-memory database copy with its own lock state.
    fn clone(&self) -> Self {
        let bytes = self
            .bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        Self {
            bytes: Arc::new(Mutex::new(bytes)),
            lock_key: LockKey::Memory(next_lock_id()),
            lock_handle_id: next_lock_id(),
            lock_level: LockLevel::Unlocked,
            header: self.header.clone(),
            page_size: self.page_size,
            usable_size: self.usable_size,
        }
    }
}

impl Drop for MemoryPageStore {
    fn drop(&mut self) {
        let _ = transition_lock(
            &self.lock_key,
            self.lock_handle_id,
            LockLevel::Unlocked,
            None,
            #[cfg(windows)]
            None,
        );
    }
}

impl MemoryPageStore {
    /// Creates an empty in-memory SQLite database initialized with a valid 1-page
    /// `sqlite_schema` leaf root.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if initialization fails.
    pub fn new_empty(page_size: PageSize) -> Result<Self, StorageError> {
        Self::new_empty_with_reserved(page_size, 0)
    }

    /// Creates an empty in-memory SQLite database initialized with a valid 1-page
    /// `sqlite_schema` leaf root and `reserved_bytes_per_page` reserved bytes per page.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if initialization or reserved-size validation fails.
    pub fn new_empty_with_reserved(
        page_size: PageSize,
        reserved_bytes_per_page: u8,
    ) -> Result<Self, StorageError> {
        let mut page1 = vec![0_u8; page_size.as_usize()];
        init_empty_database_page_one_with_reserved(&mut page1, page_size, reserved_bytes_per_page);
        Self::from_bytes(page1)
    }

    /// Validates and wraps raw SQLite database bytes as a [`MemoryPageStore`].
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the header or physical byte length is invalid.
    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self, StorageError> {
        let file_len = u64::try_from(bytes.len()).map_err(|_| {
            StorageError::InvalidDatabase(sqlite_types::DatabaseError::InvalidFileSize)
        })?;
        if file_len == 0 {
            let page_size = PageSize::new(4096)?;
            return Ok(Self {
                bytes: Arc::new(Mutex::new(bytes)),
                lock_key: LockKey::Memory(next_lock_id()),
                lock_handle_id: next_lock_id(),
                lock_level: LockLevel::Unlocked,
                header: DatabaseHeader {
                    page_size: page_size.get(),
                    page_count: 0,
                    write_version: 1,
                    read_version: 1,
                    largest_root_btree_page: 0,
                    incremental_vacuum: 0,
                },
                page_size,
                usable_size: page_size.as_usize(),
            });
        }
        let (header, usable_size) = decode_database_header_with_file_len(&bytes, file_len)?;
        let page_size = PageSize::new(header.page_size)?;

        Ok(Self {
            bytes: Arc::new(Mutex::new(bytes)),
            lock_key: LockKey::Memory(next_lock_id()),
            lock_handle_id: next_lock_id(),
            lock_level: LockLevel::Unlocked,
            header,
            page_size,
            usable_size,
        })
    }

    /// Opens a second independent handle sharing the same underlying memory database
    /// and lock resource (for single-process concurrency tests).
    #[must_use]
    pub fn open_shared_handle(&self) -> Self {
        Self {
            bytes: Arc::clone(&self.bytes),
            lock_key: self.lock_key.clone(),
            lock_handle_id: next_lock_id(),
            lock_level: LockLevel::Unlocked,
            header: self.header.clone(),
            page_size: self.page_size,
            usable_size: self.usable_size,
        }
    }

    /// Returns a cloned copy of the underlying database bytes.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        self.bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn page_range(
        &self,
        bytes_len: usize,
        page_id: PageId,
    ) -> Result<(usize, usize), StorageError> {
        if page_id.get() > self.header.page_count {
            return Err(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            });
        }

        let expected = self.page_size.as_usize();
        let start = usize::try_from(page_id.zero_based_index())
            .ok()
            .and_then(|idx| idx.checked_mul(expected))
            .ok_or(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            })?;
        let end = start + expected;
        if end > bytes_len {
            return Err(StorageError::PageOutOfRange {
                page_id,
                page_count: self.header.page_count,
            });
        }
        Ok((start, end))
    }
}

impl PageStore for MemoryPageStore {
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
            .bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (start, end) = self.page_range(guard.len(), page_id)?;
        buf.copy_from_slice(&guard[start..end]);
        Ok(())
    }

    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        let guard = self
            .bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let file_len = u64::try_from(guard.len()).map_err(|_| {
            StorageError::InvalidDatabase(sqlite_types::DatabaseError::InvalidFileSize)
        })?;
        if file_len < 100 {
            return Ok(None);
        }
        let mut window = [0_u8; 20];
        window.copy_from_slice(&guard[24..44]);
        Ok(Some((window, file_len)))
    }

    fn read_wal_checkpoint_epoch(&self) -> Result<u64, StorageError> {
        read_wal_checkpoint_epoch(&self.lock_key, None)
    }
}

impl LockableStore for MemoryPageStore {
    fn lock_level(&self) -> LockLevel {
        self.lock_level
    }

    fn acquire_lock(&mut self, target: LockLevel) -> Result<(), StorageError> {
        let new_level = transition_lock(
            &self.lock_key,
            self.lock_handle_id,
            target,
            None,
            #[cfg(windows)]
            None,
        )?;
        self.lock_level = new_level;
        if target >= LockLevel::Shared {
            let guard = self
                .bytes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let file_len = u64::try_from(guard.len()).map_err(|_| {
                StorageError::InvalidDatabase(sqlite_types::DatabaseError::InvalidFileSize)
            })?;
            let (header, usable_size) = decode_database_header_with_file_len(&guard, file_len)?;
            self.header = header;
            self.usable_size = usable_size;
        }
        Ok(())
    }

    fn acquire_wal_writer_lock(&mut self) -> Result<(), StorageError> {
        acquire_wal_writer_lock(
            &self.lock_key,
            self.lock_handle_id,
            None,
            #[cfg(unix)]
            None,
        )
    }

    fn release_wal_writer_lock(&mut self) -> Result<(), StorageError> {
        release_wal_writer_lock(&self.lock_key, self.lock_handle_id, None)
    }

    fn bump_wal_checkpoint_epoch(&mut self) -> Result<u64, StorageError> {
        bump_wal_checkpoint_epoch(&self.lock_key, None)
    }
}

impl WritablePageStore for MemoryPageStore {
    fn replace_image(&mut self, pages: &[Vec<u8>]) -> Result<(), StorageError> {
        if !self.is_writable() {
            return Err(StorageError::ReadOnly);
        }
        let (header, usable, size) = crate::file::image_header(pages)?;
        let mut bytes = self
            .bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        bytes.clear();
        for page in pages {
            bytes.extend_from_slice(page);
        }
        self.header = header;
        self.page_size = size;
        self.usable_size = usable;
        Ok(())
    }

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
            .bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (start, end) = self.page_range(guard.len(), page_id)?;
        let pending_header = if page_id.get() == 1 {
            Some(validate_page_one_candidate(
                data,
                self.page_size,
                self.header.page_count,
            )?)
        } else {
            None
        };
        guard[start..end].copy_from_slice(data);

        if let Some((header, usable_size)) = pending_header {
            self.header = header;
            self.usable_size = usable_size;
        }

        Ok(())
    }

    fn write_contiguous_pages(
        &mut self,
        start_page: PageId,
        pages: &[u8],
    ) -> Result<(), StorageError> {
        let (page_size, end_page) =
            validate_contiguous_range(self.page_size, self.header.page_count, start_page, pages)?;
        let pending_header = if start_page.get() == 1 {
            Some(validate_page_one_candidate(
                &pages[..page_size],
                self.page_size,
                self.header.page_count,
            )?)
        } else {
            None
        };

        let mut guard = self
            .bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (start, _) = self.page_range(guard.len(), start_page)?;
        let (_, end) = self.page_range(guard.len(), end_page)?;
        guard[start..end].copy_from_slice(pages);

        if let Some((header, usable_size)) = pending_header {
            self.header = header;
            self.usable_size = usable_size;
        }

        Ok(())
    }

    fn allocate_pages(&mut self, count: u32) -> Result<Vec<PageId>, StorageError> {
        if count == 0 {
            return Ok(Vec::new());
        }

        let old_count = self.header.page_count;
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

        let mut guard = self
            .bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let new_len = guard
            .len()
            .checked_add(extra_bytes)
            .ok_or(StorageError::InvalidPageId(u32::MAX))?;

        guard.resize(new_len, 0);
        if old_count == 0 {
            init_empty_database_page_one(&mut guard, self.page_size);
        }
        patch_header_page_count(&mut guard[..100], new_count);
        self.header.page_count = new_count;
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
            .bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.truncate(target_len);

        if let Some(p1) = restored_page_one {
            guard[..expected].copy_from_slice(p1);
        }

        let file_len = u64::try_from(guard.len()).map_err(|_| {
            StorageError::InvalidDatabase(sqlite_types::DatabaseError::InvalidFileSize)
        })?;
        let (header, usable_size) = decode_database_header_with_file_len(&guard, file_len)?;
        self.header = header;
        self.usable_size = usable_size;
        Ok(())
    }

    fn sync(&mut self) -> Result<(), StorageError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_parent_dir_handles_relative_and_nested_paths() {
        // Relative filename where `Path::parent()` returns `Some("")`.
        sync_parent_dir(Path::new("test.db"))
            .expect("sync_parent_dir should map empty parent to '.'");

        // Nested directory path.
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_dir_sync_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let nested = dir.join("nested.db");
        let db = DatabaseFile::create(&nested, PageSize::new(4096).unwrap()).unwrap();
        drop(db);
        sync_parent_dir(&nested).expect("sync_parent_dir should succeed on nested path");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn opens_record_oracle_and_reads_exact_pages() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/record-oracle.db"
        );
        let db = DatabaseFile::open(path).expect("record-oracle.db should open");

        assert_eq!(db.page_size().get(), 512);
        assert_eq!(db.page_count(), 2);
        assert_eq!(db.usable_size(), 512);

        let mut page2 = vec![0_u8; db.page_size().as_usize()];
        db.read_page(PageId::new(2).unwrap(), &mut page2).unwrap();
        assert_eq!(page2[0], 0x0D);
    }

    #[test]
    fn rejects_writes_on_read_only_database_file() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/record-oracle.db"
        );
        let mut db = DatabaseFile::open(path).unwrap();
        let buf = [0_u8; 512];
        assert!(matches!(
            db.write_page(PageId::new(2).unwrap(), &buf),
            Err(StorageError::ReadOnly)
        ));
        assert!(matches!(db.sync(), Err(StorageError::ReadOnly)));
    }

    #[test]
    fn rejects_out_of_range_page_and_wrong_buffer_size() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/record-oracle.db"
        );
        let db = DatabaseFile::open(path).unwrap();

        let mut small = [0_u8; 64];
        assert!(matches!(
            db.read_page(PageId::new(1).unwrap(), &mut small),
            Err(StorageError::BufferLengthMismatch {
                expected: 512,
                actual: 64
            })
        ));

        let mut page = [0_u8; 512];
        assert!(matches!(
            db.read_page(PageId::new(3).unwrap(), &mut page),
            Err(StorageError::PageOutOfRange { page_count: 2, .. })
        ));
    }

    #[test]
    fn allocates_multiple_pages_atomically_and_updates_header() {
        let temp_path = std::env::temp_dir().join("sqlite_rs_alloc_pages_test.db");
        let src = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/record-oracle.db"
        );
        std::fs::copy(src, &temp_path).unwrap();

        {
            let mut db = DatabaseFile::open_read_write(&temp_path).unwrap();
            let allocated = db.allocate_pages(3).unwrap();
            assert_eq!(
                allocated,
                vec![
                    PageId::new(3).unwrap(),
                    PageId::new(4).unwrap(),
                    PageId::new(5).unwrap(),
                ]
            );
            assert_eq!(db.page_count(), 5);
            db.sync().unwrap();
        }

        let reopened = DatabaseFile::open(&temp_path).unwrap();
        assert_eq!(reopened.page_count(), 5);
        let mut p5 = [0xAA_u8; 512];
        reopened
            .read_page(PageId::new(5).unwrap(), &mut p5)
            .unwrap();
        assert!(p5.iter().all(|&b| b == 0));
        drop(reopened);
        let _ = std::fs::remove_file(&temp_path);
    }

    #[test]
    fn enforces_sqlite_five_state_locking_matrix_in_process() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/record-oracle.db"
        );
        let base = MemoryPageStore::from_bytes(std::fs::read(path).unwrap()).unwrap();
        let mut r1 = base.open_shared_handle();
        let mut r2 = base.open_shared_handle();
        let mut w1 = base.open_shared_handle();

        // Multiple concurrent readers allowed.
        r1.acquire_lock(LockLevel::Shared).unwrap();
        r2.acquire_lock(LockLevel::Shared).unwrap();

        // One writer may acquire Shared -> Reserved while readers stay Shared.
        w1.acquire_lock(LockLevel::Shared).unwrap();
        w1.acquire_lock(LockLevel::Reserved).unwrap();

        // Second writer cannot also acquire Reserved.
        assert!(matches!(
            r2.acquire_lock(LockLevel::Reserved),
            Err(StorageError::Busy)
        ));

        // Writer escalates to Pending -> blocks NEW Shared readers, cannot reach Exclusive yet.
        w1.acquire_lock(LockLevel::Pending).unwrap();
        let mut r3 = base.open_shared_handle();
        assert!(matches!(
            r3.acquire_lock(LockLevel::Shared),
            Err(StorageError::Busy)
        ));
        assert!(matches!(
            w1.acquire_lock(LockLevel::Exclusive),
            Err(StorageError::Busy)
        ));

        // Existing readers drain -> writer reaches Exclusive!
        r1.release_lock().unwrap();
        r2.release_lock().unwrap();
        w1.acquire_lock(LockLevel::Exclusive).unwrap();

        // New reader still blocked while Exclusive held.
        assert!(matches!(
            r3.acquire_lock(LockLevel::Shared),
            Err(StorageError::Busy)
        ));

        // Release writer -> new reader succeeds.
        w1.release_lock().unwrap();
        r3.acquire_lock(LockLevel::Shared).unwrap();
    }

    #[test]
    fn contiguous_and_non_contiguous_growth_and_prewrite_page_one_validation() {
        let temp_path =
            std::env::temp_dir().join(format!("sqlite_rs_contig_growth_{}.db", std::process::id()));
        let src = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/record-oracle.db"
        );
        std::fs::copy(src, &temp_path).unwrap();

        {
            let mut db = DatabaseFile::open_read_write(&temp_path).unwrap();
            let ps = db.page_size().as_usize();
            assert_eq!(ps, 512);
            assert_eq!(db.page_count(), 2);

            // 1. Contiguous growth commit: allocate 3 pages (total 5) and write [1..=5] at once.
            let ids = db.allocate_pages(3).unwrap();
            assert_eq!(ids.len(), 3);
            let mut batch = vec![0_u8; ps * 5];
            db.read_page(PageId::new(1).unwrap(), &mut batch[..ps])
                .unwrap();
            db.read_page(PageId::new(2).unwrap(), &mut batch[ps..2 * ps])
                .unwrap();
            // Mark page 3..5 with distinct bytes and bump Page 1 change_counter == version_valid_for == 7.
            batch[24..28].copy_from_slice(&7_u32.to_be_bytes());
            batch[92..96].copy_from_slice(&7_u32.to_be_bytes());
            batch[28..32].copy_from_slice(&5_u32.to_be_bytes());
            for p_idx in 2..5 {
                batch[p_idx * ps] = 0x0D;
                batch[p_idx * ps + 5..p_idx * ps + 7]
                    .copy_from_slice(&u16::try_from(ps).unwrap().to_be_bytes());
                batch[p_idx * ps + 100] = u8::try_from(p_idx).unwrap() + 0x10;
            }
            db.write_contiguous_pages(PageId::new(1).unwrap(), &batch)
                .unwrap();
            assert_eq!(db.page_count(), 5);
            db.sync().unwrap();

            // 2. Non-contiguous growth: allocate 3 more (total 8), update Page 1 alone and [7..=8] together.
            let _ = db.allocate_pages(3).unwrap();
            assert_eq!(db.page_count(), 8);
            let mut p1_solo = batch[..ps].to_vec();
            p1_solo[24..28].copy_from_slice(&8_u32.to_be_bytes());
            p1_solo[92..96].copy_from_slice(&8_u32.to_be_bytes());
            p1_solo[28..32].copy_from_slice(&8_u32.to_be_bytes());
            db.write_page(PageId::new(1).unwrap(), &p1_solo).unwrap();
            let mut tail_pair = vec![0_u8; ps * 2];
            tail_pair[10] = 0x77;
            tail_pair[ps + 10] = 0x88;
            db.write_contiguous_pages(PageId::new(7).unwrap(), &tail_pair)
                .unwrap();
            db.sync().unwrap();

            // 3. Invalid Page 1 rejection MUST modify ZERO bytes on disk.
            let snapshot_before = std::fs::read(&temp_path).unwrap();

            // 3a. Corrupt magic header.
            let mut bad_magic = vec![0_u8; ps * 2];
            bad_magic[..ps].copy_from_slice(&p1_solo);
            bad_magic[0..4].copy_from_slice(b"BAD!");
            assert!(matches!(
                db.write_contiguous_pages(PageId::new(1).unwrap(), &bad_magic),
                Err(StorageError::InvalidDatabase(_))
            ));
            assert_eq!(std::fs::read(&temp_path).unwrap(), snapshot_before);

            // 3b. Mismatched header_page_count (99 != 8 when version_valid_for == change_counter).
            let mut bad_count = bad_magic;
            bad_count[..ps].copy_from_slice(&p1_solo);
            bad_count[28..32].copy_from_slice(&99_u32.to_be_bytes());
            assert!(matches!(
                db.write_contiguous_pages(PageId::new(1).unwrap(), &bad_count),
                Err(StorageError::InvalidDatabase(_))
            ));
            assert_eq!(std::fs::read(&temp_path).unwrap(), snapshot_before);

            // 3c. Excessive reserved space leaving usable_size < 480.
            let mut bad_reserved = bad_count;
            bad_reserved[..ps].copy_from_slice(&p1_solo);
            bad_reserved[20] = 200;
            assert!(matches!(
                db.write_contiguous_pages(PageId::new(1).unwrap(), &bad_reserved),
                Err(StorageError::InvalidDatabase(_))
            ));
            assert_eq!(std::fs::read(&temp_path).unwrap(), snapshot_before);

            // 3d. Empty, misaligned, and out-of-range contiguous slices.
            assert!(matches!(
                db.write_contiguous_pages(PageId::new(1).unwrap(), &[]),
                Err(StorageError::BufferLengthMismatch { .. })
            ));
            assert!(matches!(
                db.write_contiguous_pages(PageId::new(1).unwrap(), &vec![0_u8; ps + 1]),
                Err(StorageError::BufferLengthMismatch { .. })
            ));
            assert!(matches!(
                db.write_contiguous_pages(PageId::new(7).unwrap(), &vec![0_u8; ps * 3]),
                Err(StorageError::PageOutOfRange { page_count: 8, .. })
            ));
            assert_eq!(std::fs::read(&temp_path).unwrap(), snapshot_before);
        }

        let reopened = DatabaseFile::open(&temp_path).unwrap();
        assert_eq!(reopened.page_count(), 8);
        assert_eq!(std::fs::metadata(&temp_path).unwrap().len(), 8 * 512);
        let mut verify = [0_u8; 512];
        reopened
            .read_page(PageId::new(7).unwrap(), &mut verify)
            .unwrap();
        assert_eq!(verify[10], 0x77);
        reopened
            .read_page(PageId::new(8).unwrap(), &mut verify)
            .unwrap();
        assert_eq!(verify[10], 0x88);
        drop(reopened);
        let _ = std::fs::remove_file(&temp_path);
    }

    #[test]
    fn write_version_above_two_opens_read_only_and_invalid_versions_fail() {
        let temp_path = std::env::temp_dir().join(format!(
            "sqlite_rs_storage_fmt_ver_{}.db",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&temp_path);

        let page_size = PageSize::new(512).unwrap();
        let mut p1 = vec![0_u8; 512];
        init_empty_database_page_one(&mut p1, page_size);
        p1[18] = 3; // write_version > 2
        p1[19] = 2; // read_version <= 2 (WAL)
        std::fs::write(&temp_path, &p1).unwrap();

        {
            let mut db = DatabaseFile::open_read_write(&temp_path).unwrap();
            assert!(!db.is_writable());
            assert_eq!(db.header().write_version, 3);
            assert_eq!(db.header().read_version, 2);
            assert!(matches!(
                db.write_page(PageId::new(1).unwrap(), &p1),
                Err(StorageError::ReadOnly)
            ));
            assert!(matches!(db.allocate_pages(1), Err(StorageError::ReadOnly)));
            assert!(matches!(db.sync(), Err(StorageError::ReadOnly)));
        }

        // Invalid read_version = 3 must fail on open.
        p1[19] = 3;
        std::fs::write(&temp_path, &p1).unwrap();
        assert!(matches!(
            DatabaseFile::open(&temp_path),
            Err(StorageError::InvalidDatabase(
                sqlite_types::DatabaseError::UnsupportedFormatVersion {
                    write_version: 3,
                    read_version: 3,
                }
            ))
        ));

        let _ = std::fs::remove_file(&temp_path);
    }
}
