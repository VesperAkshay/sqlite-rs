//! Write-ahead log (`-wal`) storage abstractions and backends.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use sqlite_storage::PageSize;

use crate::WalError;
use crate::wal::{WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, wal_frame_byte_offset};

/// Computes SQLite's standard `<db_path>-wal` path.
#[must_use]
pub fn wal_path_for<P: AsRef<Path>>(db_path: P) -> PathBuf {
    let mut os = db_path.as_ref().as_os_str().to_os_string();
    os.push("-wal");
    PathBuf::from(os)
}

/// Combined WAL existence, length, and 32-byte header probe result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalHeaderProbe {
    /// Whether the WAL file currently exists.
    pub exists: bool,
    /// Physical byte length of the WAL (`0` if absent).
    pub file_len: u64,
    /// 32-byte WAL header at offset `0` if `file_len >= 32`.
    pub header: Option<[u8; WAL_HEADER_SIZE]>,
}

/// Persistence abstraction for a SQLite Format 3 write-ahead log (`<db>-wal`).
pub trait WalStore {
    /// Returns `true` if the WAL file currently exists.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] if existence cannot be determined.
    fn exists(&self) -> Result<bool, WalError>;

    /// Returns the physical byte length of the WAL (`0` if absent).
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on metadata/I/O failure.
    fn file_len(&self) -> Result<u64, WalError>;

    /// Reads the 32-byte WAL header at offset `0`, returning `None` if absent or
    /// shorter than 32 bytes.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on I/O failure.
    fn read_header(&self) -> Result<Option<[u8; WAL_HEADER_SIZE]>, WalError>;

    /// Probes WAL existence, physical byte length, and 32-byte header in a single call.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on metadata or I/O failure.
    fn inspect_header(&self) -> Result<WalHeaderProbe, WalError> {
        let exists = self.exists()?;
        if !exists {
            return Ok(WalHeaderProbe {
                exists: false,
                file_len: 0,
                header: None,
            });
        }
        let file_len = self.file_len()?;
        let header = if file_len >= u64::try_from(WAL_HEADER_SIZE).unwrap_or(32) {
            self.read_header()?
        } else {
            None
        };
        Ok(WalHeaderProbe {
            exists,
            file_len,
            header,
        })
    }

    /// Probe an active WAL while the caller holds the database shared lock
    /// and has revalidated the base version. Other backends use the normal probe.
    #[doc(hidden)]
    fn inspect_live_header(&self) -> Result<WalHeaderProbe, WalError> {
        self.inspect_header()
    }

    /// Reads the raw `page_size` payload bytes of 1-based `frame_index` directly into
    /// `out` (reading at byte offset `32 + (frame_index - 1) * (24 + page_size) + 24`).
    ///
    /// # Errors
    ///
    /// Returns [`WalError::InvalidFrame`] if `frame_index == 0`,
    /// [`WalError::BufferLengthMismatch`] if `out.len() != page_size`,
    /// [`WalError::FrameOutOfRange`] if the WAL file does not cover `frame_index`, or
    /// [`WalError::Io`] on I/O failure.
    fn read_frame_payload_into(
        &self,
        frame_index: u32,
        page_size: PageSize,
        out: &mut [u8],
    ) -> Result<(), WalError>;

    /// Reads up to `buf.len()` bytes starting at byte `offset`, returning the actual
    /// byte count read (`0` when absent or at/past EOF).
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on I/O failure.
    fn read_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize, WalError>;

    /// Writes the 32-byte WAL `header` at offset `0` without truncating existing
    /// trailing bytes (matching SQLite WAL restart semantics).
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on open/seek/write failure.
    fn write_header(&mut self, header: &[u8; WAL_HEADER_SIZE]) -> Result<(), WalError>;

    /// Writes one or more coalesced WAL frames (`24 + page_size` bytes per frame)
    /// starting at exact 1-based `start_frame` offset `32 + (start_frame - 1) * (24 + page_size)`.
    ///
    /// # Errors
    ///
    /// Returns [`WalError::InvalidFrame`] if `start_frame == 0` or `coalesced_frames` is not
    /// aligned to `24 + page_size`, [`WalError::FrameOutOfRange`] if the target offset
    /// exceeds the current WAL length (preventing sparse gaps), or [`WalError::Io`] on
    /// write failure.
    fn write_frames_at(
        &mut self,
        start_frame: u32,
        page_size: PageSize,
        coalesced_frames: &[u8],
    ) -> Result<(), WalError>;

    /// Synchronizes written WAL data to durable storage.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on sync failure.
    fn sync(&mut self) -> Result<(), WalError>;

    /// Returns `true` if this WAL file was newly created and its parent directory
    /// has not yet been synced.
    fn needs_dir_sync(&self) -> bool {
        false
    }

    /// Synchronizes the parent directory containing the WAL file so a newly
    /// created `-wal` entry is durable on Unix, clearing [`Self::needs_dir_sync`].
    ///
    /// Defaults to a no-op for in-memory or custom stores. On non-Unix
    /// platforms (Windows), this is an intentional no-op matching SQLite's
    /// Windows VFS.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] if opening or syncing the parent directory fails on Unix.
    fn sync_dir(&mut self) -> Result<(), WalError> {
        Ok(())
    }

    /// Truncates the WAL file to `new_len` bytes when longer.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on truncation failure.
    fn truncate(&mut self, new_len: u64) -> Result<(), WalError>;

    /// Removes the WAL file if present.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on removal failure.
    fn remove(&mut self) -> Result<(), WalError>;

    /// Writes an arbitrary byte slice at `offset` (used for torn/partial-write fault simulation).
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on I/O failure.
    fn write_raw_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), WalError>;
}

fn validate_write_frames_args(
    start_frame: u32,
    page_size: PageSize,
    coalesced_frames: &[u8],
) -> Result<u64, WalError> {
    let frame_stride = WAL_FRAME_HEADER_SIZE + page_size.as_usize();
    if !coalesced_frames.len().is_multiple_of(frame_stride) {
        return Err(WalError::InvalidFrame);
    }
    wal_frame_byte_offset(start_frame, page_size)
}

fn frame_payload_offset_and_len(
    frame_index: u32,
    page_size: PageSize,
    out: &[u8],
    available_len: u64,
) -> Result<u64, WalError> {
    if frame_index == 0 {
        return Err(WalError::InvalidFrame);
    }
    if out.len() != page_size.as_usize() {
        return Err(WalError::BufferLengthMismatch {
            expected: page_size.as_usize(),
            actual: out.len(),
        });
    }
    let frame_offset = wal_frame_byte_offset(frame_index, page_size)?;
    let frame_hdr_len = u64::try_from(WAL_FRAME_HEADER_SIZE).map_err(|_| WalError::InvalidFrame)?;
    let payload_offset = frame_offset
        .checked_add(frame_hdr_len)
        .ok_or(WalError::InvalidFrame)?;
    let end_offset = payload_offset
        .checked_add(u64::from(page_size.get()))
        .ok_or(WalError::InvalidFrame)?;
    if end_offset > available_len {
        return Err(WalError::FrameOutOfRange {
            frame_index,
            available_len,
        });
    }
    Ok(payload_offset)
}

#[cfg(feature = "write-profile")]
#[inline]
fn wp_wal_open() {
    sqlite_types::write_profile::with_write_profile_mut(|p| p.wal_open_calls += 1);
}
#[cfg(not(feature = "write-profile"))]
#[inline]
fn wp_wal_open() {}

#[cfg(feature = "write-profile")]
#[inline]
fn wp_wal_stat() {
    sqlite_types::write_profile::with_write_profile_mut(|p| p.wal_stat_calls += 1);
}
#[cfg(not(feature = "write-profile"))]
#[inline]
fn wp_wal_stat() {}

#[cfg(feature = "write-profile")]
#[inline]
fn wp_wal_read() {
    sqlite_types::write_profile::with_write_profile_mut(|p| p.wal_read_calls += 1);
}
#[cfg(not(feature = "write-profile"))]
#[inline]
fn wp_wal_read() {}

#[cfg(feature = "write-profile")]
#[inline]
fn wp_wal_write(bytes: usize) {
    sqlite_types::write_profile::with_write_profile_mut(|p| {
        p.wal_write_calls += 1;
        p.wal_bytes_written += u64::try_from(bytes).unwrap_or(0);
    });
}
#[cfg(not(feature = "write-profile"))]
#[inline]
fn wp_wal_write(_bytes: usize) {}

#[cfg(feature = "write-profile")]
#[inline]
fn wp_wal_sync() {
    sqlite_types::write_profile::with_write_profile_mut(|p| p.wal_sync_calls += 1);
}
#[cfg(not(feature = "write-profile"))]
#[inline]
fn wp_wal_sync() {}

#[derive(Debug)]
struct CachedWalFile {
    file: File,
    writable: bool,
    cached_len: Option<u64>,
    needs_dir_sync: bool,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

fn map_wal_io_err(path: &Path, err: std::io::Error) -> WalError {
    #[cfg(windows)]
    if matches!(err.raw_os_error(), Some(32 | 303)) {
        return WalError::Storage(sqlite_storage::StorageError::Busy);
    }
    #[cfg(windows)]
    if err.kind() == std::io::ErrorKind::PermissionDenied
        && std::fs::metadata(path)
            .err()
            .is_some_and(|meta_err| meta_err.kind() == std::io::ErrorKind::PermissionDenied)
    {
        return WalError::Storage(sqlite_storage::StorageError::Busy);
    }
    let _ = path;
    WalError::Io(err)
}

impl CachedWalFile {
    fn probe_header(&mut self, file_len: u64) -> Result<WalHeaderProbe, WalError> {
        let mut buf = [0_u8; WAL_HEADER_SIZE];
        self.file.seek(SeekFrom::Start(0))?;
        wp_wal_read();
        let mut total = 0;
        while total < buf.len() {
            match self.file.read(&mut buf[total..]) {
                Ok(0) => break,
                Ok(n) => total += n,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(err) => return Err(WalError::Io(err)),
            }
        }
        let header = if total == WAL_HEADER_SIZE {
            Some(buf)
        } else {
            None
        };
        Ok(WalHeaderProbe {
            exists: true,
            file_len,
            header,
        })
    }

    fn open_for_read(path: &Path) -> Result<Option<Self>, WalError> {
        wp_wal_open();
        match OpenOptions::new().read(true).write(true).open(path) {
            Ok(file) => Self::wrap(file, true, false).map(Some),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                wp_wal_open();
                match File::open(path) {
                    Ok(file) => Self::wrap(file, false, false).map(Some),
                    Err(e2) if e2.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(e2) => Err(map_wal_io_err(path, e2)),
                }
            }
            Err(err) => Err(WalError::Io(err)),
        }
    }

    fn open_for_write(path: &Path, create: bool) -> Result<Self, WalError> {
        wp_wal_open();
        let (file, created) = if create {
            match OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(path)
            {
                Ok(file) => (file, true),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                    let file = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(path)
                        .map_err(|e| map_wal_io_err(path, e))?;
                    (file, false)
                }
                Err(err) => return Err(map_wal_io_err(path, err)),
            }
        } else {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .map_err(|err| map_wal_io_err(path, err))?;
            (file, false)
        };
        Self::wrap(file, true, created)
    }

    #[cfg(unix)]
    fn wrap(file: File, writable: bool, needs_dir_sync: bool) -> Result<Self, WalError> {
        use std::os::unix::fs::MetadataExt;
        wp_wal_stat();
        let meta = file.metadata()?;
        Ok(Self {
            file,
            writable,
            cached_len: Some(meta.len()),
            needs_dir_sync,
            dev: meta.dev(),
            ino: meta.ino(),
        })
    }

    #[cfg(not(unix))]
    #[allow(clippy::unnecessary_wraps)]
    fn wrap(file: File, writable: bool, needs_dir_sync: bool) -> Result<Self, WalError> {
        Ok(Self {
            file,
            writable,
            cached_len: None,
            needs_dir_sync,
        })
    }
}

/// File-backed SQLite Format 3 WAL (`<db>-wal`).
#[derive(Debug)]
pub struct FileWalStore {
    path: PathBuf,
    file: Mutex<Option<CachedWalFile>>,
}

impl FileWalStore {
    /// Creates a handle targeting `<db_path>-wal`.
    #[must_use]
    pub fn for_database<P: AsRef<Path>>(db_path: P) -> Self {
        Self {
            path: wal_path_for(db_path),
            file: Mutex::new(None),
        }
    }

    /// Creates a handle targeting an explicit WAL file path.
    #[must_use]
    pub fn new<P: AsRef<Path>>(wal_path: P) -> Self {
        Self {
            path: wal_path.as_ref().to_path_buf(),
            file: Mutex::new(None),
        }
    }

    /// Returns the filesystem path of the WAL file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[allow(clippy::unnecessary_wraps)]
    fn revalidate_cached_locked(
        path: &Path,
        guard: &mut Option<CachedWalFile>,
    ) -> Result<(), WalError> {
        #[cfg(unix)]
        if let Some(cached) = guard.as_mut() {
            wp_wal_stat();
            match std::fs::metadata(path) {
                Ok(meta) => {
                    if Self::path_matches_cached(&meta, cached) {
                        cached.cached_len = Some(meta.len());
                    } else {
                        *guard = None;
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    *guard = None;
                }
                Err(err) => {
                    if err.kind() == std::io::ErrorKind::PermissionDenied {
                        *guard = None;
                    }
                    return Err(map_wal_io_err(path, err));
                }
            }
        }
        #[cfg(not(unix))]
        let _ = (path, guard);
        Ok(())
    }

    fn ensure_writable_locked<'a>(
        path: &Path,
        guard: &'a mut Option<CachedWalFile>,
        create: bool,
    ) -> Result<&'a mut CachedWalFile, WalError> {
        Self::revalidate_cached_locked(path, guard)?;
        if let Some(cached) = guard.as_ref()
            && !cached.writable
        {
            *guard = None;
        }
        if guard.is_none() {
            *guard = Some(CachedWalFile::open_for_write(path, create)?);
        }
        guard.as_mut().ok_or(WalError::InvalidHeader)
    }

    fn ensure_readable_locked<'a>(
        path: &Path,
        guard: &'a mut Option<CachedWalFile>,
    ) -> Result<Option<&'a mut CachedWalFile>, WalError> {
        Self::revalidate_cached_locked(path, guard)?;
        if guard.is_none() {
            let Some(opened) = CachedWalFile::open_for_read(path)? else {
                return Ok(None);
            };
            *guard = Some(opened);
        }
        Ok(guard.as_mut())
    }

    #[cfg(unix)]
    fn path_matches_cached(meta: &std::fs::Metadata, cached: &CachedWalFile) -> bool {
        use std::os::unix::fs::MetadataExt;
        meta.dev() == cached.dev && meta.ino() == cached.ino
    }
}

impl WalStore for FileWalStore {
    fn exists(&self) -> Result<bool, WalError> {
        wp_wal_stat();
        match std::fs::metadata(&self.path) {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                *self
                    .file
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                Ok(false)
            }
            Err(err) => Err(map_wal_io_err(&self.path, err)),
        }
    }

    fn file_len(&self) -> Result<u64, WalError> {
        let mut guard = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::revalidate_cached_locked(&self.path, &mut guard)?;
        if let Some(cached) = guard.as_mut() {
            wp_wal_stat();
            let len = cached.file.metadata()?.len();
            cached.cached_len = Some(len);
            return Ok(len);
        }
        wp_wal_stat();
        match std::fs::metadata(&self.path) {
            Ok(meta) => Ok(meta.len()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(err) => Err(map_wal_io_err(&self.path, err)),
        }
    }

    fn read_header(&self) -> Result<Option<[u8; WAL_HEADER_SIZE]>, WalError> {
        let mut buf = [0_u8; WAL_HEADER_SIZE];
        let read = self.read_range(0, &mut buf)?;
        if read < WAL_HEADER_SIZE {
            Ok(None)
        } else {
            Ok(Some(buf))
        }
    }

    #[cfg(windows)]
    fn inspect_live_header(&self) -> Result<WalHeaderProbe, WalError> {
        {
            let mut guard = self
                .file
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(cached) = guard.as_mut() {
                // The engine appends and restarts in place. A mode switch
                // truncates the old file before unlink, so resolve the path
                // again for short files. Never trust the previous length.
                wp_wal_stat();
                let file_len = cached
                    .file
                    .metadata()
                    .map_err(|err| map_wal_io_err(&self.path, err))?
                    .len();
                if file_len >= WAL_HEADER_SIZE as u64 {
                    cached.cached_len = Some(file_len);
                    return cached.probe_header(file_len);
                }
            }
        }
        self.inspect_header()
    }

    fn inspect_header(&self) -> Result<WalHeaderProbe, WalError> {
        wp_wal_stat();
        let meta = match std::fs::metadata(&self.path) {
            Ok(m) => m,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                *self
                    .file
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                return Ok(WalHeaderProbe {
                    exists: false,
                    file_len: 0,
                    header: None,
                });
            }
            Err(err) => {
                if err.kind() == std::io::ErrorKind::PermissionDenied {
                    *self
                        .file
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                }
                return Err(map_wal_io_err(&self.path, err));
            }
        };

        let file_len = meta.len();
        let header_size_u64 = u64::try_from(WAL_HEADER_SIZE).unwrap_or(32);

        let mut guard = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        #[cfg(unix)]
        if let Some(cached) = guard.as_ref()
            && !Self::path_matches_cached(&meta, cached)
        {
            *guard = None;
        }

        // A cold probe or a changed base may refer to a replacement file.
        // Reopen by name, carrying any directory-sync debt from an earlier
        // synchronous=OFF creation. Leave the old state intact on I/O error.
        #[cfg(windows)]
        if let Some(previous) = guard.as_ref() {
            let mut replacement = CachedWalFile::open_for_read(&self.path)?;
            if let Some(next) = replacement.as_mut() {
                next.needs_dir_sync = previous.needs_dir_sync;
            }
            *guard = replacement;
        }

        if file_len < header_size_u64 {
            return Ok(WalHeaderProbe {
                exists: true,
                file_len,
                header: None,
            });
        }

        let Some(cached) = Self::ensure_readable_locked(&self.path, &mut guard)? else {
            return Ok(WalHeaderProbe {
                exists: false,
                file_len: 0,
                header: None,
            });
        };

        cached.probe_header(file_len)
    }

    fn read_frame_payload_into(
        &self,
        frame_index: u32,
        page_size: PageSize,
        out: &mut [u8],
    ) -> Result<(), WalError> {
        if frame_index == 0 {
            return Err(WalError::FrameOutOfRange {
                frame_index,
                available_len: 0,
            });
        }
        let expected_len = page_size.as_usize();
        if out.len() != expected_len {
            return Err(WalError::BufferLengthMismatch {
                expected: expected_len,
                actual: out.len(),
            });
        }
        let mut guard = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(cached) = Self::ensure_readable_locked(&self.path, &mut guard)? else {
            return Err(WalError::FrameOutOfRange {
                frame_index,
                available_len: 0,
            });
        };
        let frame_stride =
            u64::try_from(WAL_FRAME_HEADER_SIZE).unwrap_or(24) + u64::from(page_size.get());
        let payload_offset = u64::try_from(WAL_HEADER_SIZE).unwrap_or(32)
            + u64::from(frame_index - 1) * frame_stride
            + u64::try_from(WAL_FRAME_HEADER_SIZE).unwrap_or(24);
        cached.file.seek(SeekFrom::Start(payload_offset))?;
        wp_wal_read();
        if let Err(err) = cached.file.read_exact(out) {
            if err.kind() == std::io::ErrorKind::UnexpectedEof {
                let available_len = cached.file.metadata().map_or(0, |m| m.len());
                cached.cached_len = Some(available_len);
                return Err(WalError::FrameOutOfRange {
                    frame_index,
                    available_len,
                });
            }
            return Err(WalError::Io(err));
        }
        Ok(())
    }

    fn read_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize, WalError> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut guard = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(cached) = Self::ensure_readable_locked(&self.path, &mut guard)? else {
            return Ok(0);
        };
        let mut len = if let Some(len) = cached.cached_len {
            len
        } else {
            wp_wal_stat();
            let len = cached.file.metadata()?.len();
            cached.cached_len = Some(len);
            len
        };
        if offset >= len {
            wp_wal_stat();
            len = cached.file.metadata()?.len();
            cached.cached_len = Some(len);
            if offset >= len {
                return Ok(0);
            }
        }
        cached.file.seek(SeekFrom::Start(offset))?;
        wp_wal_read();
        let mut total = 0;
        while total < buf.len() {
            match cached.file.read(&mut buf[total..]) {
                Ok(0) => break,
                Ok(n) => total += n,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(err) => return Err(WalError::Io(err)),
            }
        }
        Ok(total)
    }

    fn write_header(&mut self, header: &[u8; WAL_HEADER_SIZE]) -> Result<(), WalError> {
        let mut guard = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cached = Self::ensure_writable_locked(&self.path, &mut guard, true)?;
        cached.file.seek(SeekFrom::Start(0))?;
        wp_wal_write(header.len());
        cached.file.write_all(header)?;
        let header_len = u64::try_from(header.len()).unwrap_or(32);
        cached.cached_len = Some(cached.cached_len.unwrap_or(0).max(header_len));
        Ok(())
    }

    fn write_frames_at(
        &mut self,
        start_frame: u32,
        page_size: PageSize,
        coalesced_frames: &[u8],
    ) -> Result<(), WalError> {
        let offset = validate_write_frames_args(start_frame, page_size, coalesced_frames)?;
        let mut guard = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(cached) = Self::ensure_readable_locked(&self.path, &mut guard)? else {
            return Err(WalError::FrameOutOfRange {
                frame_index: start_frame,
                available_len: 0,
            });
        };
        wp_wal_stat();
        let available_len = cached.file.metadata()?.len();
        cached.cached_len = Some(available_len);
        if offset > available_len {
            return Err(WalError::FrameOutOfRange {
                frame_index: start_frame,
                available_len,
            });
        }
        if coalesced_frames.is_empty() {
            return Ok(());
        }
        let cached = Self::ensure_writable_locked(&self.path, &mut guard, false)?;
        cached.file.seek(SeekFrom::Start(offset))?;
        wp_wal_write(coalesced_frames.len());
        cached.file.write_all(coalesced_frames)?;
        let end = offset.saturating_add(u64::try_from(coalesced_frames.len()).unwrap_or(u64::MAX));
        cached.cached_len = Some(cached.cached_len.unwrap_or(available_len).max(end));
        Ok(())
    }

    fn sync(&mut self) -> Result<(), WalError> {
        let mut guard = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.is_none() {
            wp_wal_stat();
            match std::fs::metadata(&self.path) {
                Ok(_) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(err) => return Err(WalError::Io(err)),
            }
        }
        let cached = Self::ensure_writable_locked(&self.path, &mut guard, false)?;
        wp_wal_sync();
        cached.file.sync_all()?;
        Ok(())
    }

    fn needs_dir_sync(&self) -> bool {
        self.file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .is_some_and(|cached| cached.needs_dir_sync)
    }

    fn sync_dir(&mut self) -> Result<(), WalError> {
        let mut guard = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(cached) = guard.as_mut() else {
            return Ok(());
        };
        if !cached.needs_dir_sync {
            return Ok(());
        }
        sqlite_storage::sync_parent_dir(&self.path)?;
        cached.needs_dir_sync = false;
        Ok(())
    }

    fn truncate(&mut self, new_len: u64) -> Result<(), WalError> {
        let mut guard = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.is_none() {
            wp_wal_stat();
            match std::fs::metadata(&self.path) {
                Ok(_) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(err) => return Err(WalError::Io(err)),
            }
        }
        let cached = Self::ensure_writable_locked(&self.path, &mut guard, false)?;
        wp_wal_stat();
        let current = cached.file.metadata()?.len();
        if new_len < current {
            cached.file.set_len(new_len)?;
            cached.cached_len = Some(new_len);
        } else {
            cached.cached_len = Some(current);
        }
        Ok(())
    }

    fn remove(&mut self) -> Result<(), WalError> {
        *self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        match std::fs::remove_file(&self.path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(WalError::Io(err)),
        }
    }

    fn write_raw_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), WalError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let mut guard = self
            .file
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cached = Self::ensure_writable_locked(&self.path, &mut guard, true)?;
        cached.file.seek(SeekFrom::Start(offset))?;
        wp_wal_write(bytes.len());
        cached.file.write_all(bytes)?;
        let end = offset.saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        if let Some(prev) = cached.cached_len {
            cached.cached_len = Some(prev.max(end));
        }
        Ok(())
    }
}

/// In-memory [`WalStore`] for deterministic recovery and fault-injection tests.
#[derive(Debug, Default, Clone)]
pub struct MemoryWalStore {
    bytes: Option<Vec<u8>>,
}

impl MemoryWalStore {
    /// Creates an empty in-memory WAL store (file absent).
    #[must_use]
    pub const fn new() -> Self {
        Self { bytes: None }
    }

    /// Wraps raw bytes as an existing in-memory WAL image.
    #[must_use]
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self { bytes: Some(bytes) }
    }

    /// Borrows the raw WAL bytes if the WAL file exists.
    #[must_use]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        self.bytes.as_deref()
    }

    /// Mutably borrows the raw WAL bytes (for fault/corruption injection in tests).
    #[must_use]
    pub fn as_bytes_mut(&mut self) -> Option<&mut Vec<u8>> {
        self.bytes.as_mut()
    }
}

impl WalStore for MemoryWalStore {
    fn exists(&self) -> Result<bool, WalError> {
        Ok(self.bytes.is_some())
    }

    fn file_len(&self) -> Result<u64, WalError> {
        let Some(buf) = &self.bytes else {
            return Ok(0);
        };
        u64::try_from(buf.len()).map_err(|_| WalError::InvalidFrame)
    }

    fn read_header(&self) -> Result<Option<[u8; WAL_HEADER_SIZE]>, WalError> {
        let Some(buf) = &self.bytes else {
            return Ok(None);
        };
        if buf.len() < WAL_HEADER_SIZE {
            return Ok(None);
        }
        let mut hdr = [0_u8; WAL_HEADER_SIZE];
        hdr.copy_from_slice(&buf[..WAL_HEADER_SIZE]);
        Ok(Some(hdr))
    }

    fn read_frame_payload_into(
        &self,
        frame_index: u32,
        page_size: PageSize,
        out: &mut [u8],
    ) -> Result<(), WalError> {
        let available_len = self.file_len()?;
        let payload_offset =
            frame_payload_offset_and_len(frame_index, page_size, out, available_len)?;
        let start = usize::try_from(payload_offset).map_err(|_| WalError::InvalidFrame)?;
        let end = start
            .checked_add(page_size.as_usize())
            .ok_or(WalError::InvalidFrame)?;
        let buf = self.bytes.as_ref().ok_or(WalError::FrameOutOfRange {
            frame_index,
            available_len: 0,
        })?;
        out.copy_from_slice(&buf[start..end]);
        Ok(())
    }

    fn read_range(&self, offset: u64, out: &mut [u8]) -> Result<usize, WalError> {
        if out.is_empty() {
            return Ok(0);
        }
        let Some(buf) = &self.bytes else {
            return Ok(0);
        };
        let Ok(start) = usize::try_from(offset) else {
            return Ok(0);
        };
        if start >= buf.len() {
            return Ok(0);
        }
        let available = buf.len() - start;
        let to_copy = available.min(out.len());
        out[..to_copy].copy_from_slice(&buf[start..start + to_copy]);
        Ok(to_copy)
    }

    fn write_header(&mut self, header: &[u8; WAL_HEADER_SIZE]) -> Result<(), WalError> {
        let buf = self.bytes.get_or_insert_with(Vec::new);
        if buf.len() < WAL_HEADER_SIZE {
            buf.resize(WAL_HEADER_SIZE, 0);
        }
        buf[..WAL_HEADER_SIZE].copy_from_slice(header);
        Ok(())
    }

    fn write_frames_at(
        &mut self,
        start_frame: u32,
        page_size: PageSize,
        coalesced_frames: &[u8],
    ) -> Result<(), WalError> {
        let offset = validate_write_frames_args(start_frame, page_size, coalesced_frames)?;
        let available_len = self.file_len()?;
        if offset > available_len {
            return Err(WalError::FrameOutOfRange {
                frame_index: start_frame,
                available_len,
            });
        }
        if coalesced_frames.is_empty() {
            return Ok(());
        }
        let start = usize::try_from(offset).map_err(|_| WalError::InvalidFrame)?;
        let end = start
            .checked_add(coalesced_frames.len())
            .ok_or(WalError::InvalidFrame)?;
        let buf = self.bytes.get_or_insert_with(Vec::new);
        if end > buf.len() {
            buf.resize(end, 0);
        }
        buf[start..end].copy_from_slice(coalesced_frames);
        Ok(())
    }

    fn sync(&mut self) -> Result<(), WalError> {
        Ok(())
    }

    fn truncate(&mut self, new_len: u64) -> Result<(), WalError> {
        let Some(buf) = &mut self.bytes else {
            return Ok(());
        };
        if let Ok(len) = usize::try_from(new_len)
            && len < buf.len()
        {
            buf.truncate(len);
        }
        Ok(())
    }

    fn remove(&mut self) -> Result<(), WalError> {
        self.bytes = None;
        Ok(())
    }

    fn write_raw_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), WalError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let start = usize::try_from(offset).map_err(|_| WalError::InvalidFrame)?;
        let end = start
            .checked_add(bytes.len())
            .ok_or(WalError::InvalidFrame)?;
        let buf = self.bytes.get_or_insert_with(Vec::new);
        if end > buf.len() {
            buf.resize(end, 0);
        }
        buf[start..end].copy_from_slice(bytes);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{ChecksumEndian, WalHeader};

    #[test]
    fn file_wal_store_reopens_after_unlink_and_replace_across_all_methods() {
        let dir = std::env::temp_dir().join(format!(
            "sqlite_rs_wal_store_reopen_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let wal_path = dir.join("test.db-wal");

        let page_size = PageSize::new(4096).unwrap();
        let hdr1 = WalHeader {
            checksum_endian: ChecksumEndian::Little,
            format_version: 3_007_000,
            page_size,
            checkpoint_seq: 1,
            salt1: 0x1111_2222,
            salt2: 0x3333_4444,
            checksum: (0, 0),
        }
        .encode();
        let hdr2 = WalHeader {
            checksum_endian: ChecksumEndian::Little,
            format_version: 3_007_000,
            page_size,
            checkpoint_seq: 2,
            salt1: 0x5555_6666,
            salt2: 0x7777_8888,
            checksum: (0, 0),
        }
        .encode();

        let store = FileWalStore::new(&wal_path);
        std::fs::write(&wal_path, hdr1).unwrap();

        // Populate cached file handle via read_range & file_len.
        let mut buf = [0_u8; WAL_HEADER_SIZE];
        assert_eq!(store.read_range(0, &mut buf).unwrap(), WAL_HEADER_SIZE);
        assert_eq!(buf, hdr1);
        assert_eq!(store.file_len().unwrap(), WAL_HEADER_SIZE as u64);

        // Replace the file on disk (unlink + recreate on Unix; remove via drop/replace on Windows).
        #[cfg(unix)]
        {
            std::fs::remove_file(&wal_path).unwrap();
            let mut f = File::create(&wal_path).unwrap();
            f.write_all(&hdr2).unwrap();
            f.write_all(&[0xAB_u8; 64]).unwrap();
        }
        #[cfg(not(unix))]
        {
            // On Windows, close via a second store's remove or simulate missing/recreated file
            // after `exists()` clears cache when absent.
            let mut tmp = FileWalStore::new(&wal_path);
            let _ = tmp.remove();
            // Even if `store` still has a cached handle when `remove_file` is not possible,
            // calling `exists()` after `remove_file` clears it; here we write a new file after
            // dropping the handle via `remove()` on `store`? No, test `exists()` + `read_range()`!
            drop(tmp);
            // If `wal_path` was removed before `store` cached it or after `inspect_header` saw NotFound:
            let mut writer = FileWalStore::new(&wal_path);
            writer.write_header(&hdr2).unwrap();
            writer
                .write_raw_at(WAL_HEADER_SIZE as u64, &[0xAB_u8; 64])
                .unwrap();
        }

        #[cfg(unix)]
        {
            assert_eq!(store.file_len().unwrap(), (WAL_HEADER_SIZE + 64) as u64);
            let mut got = [0_u8; WAL_HEADER_SIZE];
            assert_eq!(store.read_range(0, &mut got).unwrap(), WAL_HEADER_SIZE);
            assert_eq!(got, hdr2);
        }
        #[cfg(not(unix))]
        {
            // On Windows, `FileWalStore` re-opens if not cached or after `NotFound`.
            assert_eq!(store.read_range(0, &mut buf).unwrap(), WAL_HEADER_SIZE);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
