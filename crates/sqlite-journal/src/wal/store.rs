//! Write-ahead log (`-wal`) storage abstractions and backends.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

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

/// File-backed SQLite Format 3 WAL (`<db>-wal`).
#[derive(Debug)]
pub struct FileWalStore {
    path: PathBuf,
    file: Option<File>,
}

impl FileWalStore {
    /// Creates a handle targeting `<db_path>-wal`.
    #[must_use]
    pub fn for_database<P: AsRef<Path>>(db_path: P) -> Self {
        Self {
            path: wal_path_for(db_path),
            file: None,
        }
    }

    /// Creates a handle targeting an explicit WAL file path.
    #[must_use]
    pub fn new<P: AsRef<Path>>(wal_path: P) -> Self {
        Self {
            path: wal_path.as_ref().to_path_buf(),
            file: None,
        }
    }

    /// Returns the filesystem path of the WAL file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn ensure_writable_file(&mut self, create: bool) -> Result<&mut File, WalError> {
        if self.file.is_none() {
            let f = OpenOptions::new()
                .create(create)
                .read(true)
                .write(true)
                .open(&self.path)?;
            self.file = Some(f);
        }
        self.file.as_mut().ok_or(WalError::InvalidHeader)
    }
}

impl WalStore for FileWalStore {
    fn exists(&self) -> Result<bool, WalError> {
        match std::fs::metadata(&self.path) {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(WalError::Io(err)),
        }
    }

    fn file_len(&self) -> Result<u64, WalError> {
        match std::fs::metadata(&self.path) {
            Ok(meta) => Ok(meta.len()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(err) => Err(WalError::Io(err)),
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

    fn read_frame_payload_into(
        &self,
        frame_index: u32,
        page_size: PageSize,
        out: &mut [u8],
    ) -> Result<(), WalError> {
        let available_len = self.file_len()?;
        let payload_offset =
            frame_payload_offset_and_len(frame_index, page_size, out, available_len)?;
        let mut f = File::open(&self.path)?;
        f.seek(SeekFrom::Start(payload_offset))?;
        f.read_exact(out)?;
        Ok(())
    }

    fn read_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize, WalError> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut f = match File::open(&self.path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(err) => return Err(WalError::Io(err)),
        };
        let len = f.metadata()?.len();
        if offset >= len {
            return Ok(0);
        }
        f.seek(SeekFrom::Start(offset))?;
        let mut total = 0;
        while total < buf.len() {
            match f.read(&mut buf[total..]) {
                Ok(0) => break,
                Ok(n) => total += n,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(err) => return Err(WalError::Io(err)),
            }
        }
        Ok(total)
    }

    fn write_header(&mut self, header: &[u8; WAL_HEADER_SIZE]) -> Result<(), WalError> {
        let f = self.ensure_writable_file(true)?;
        f.seek(SeekFrom::Start(0))?;
        f.write_all(header)?;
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
        let f = self.ensure_writable_file(false)?;
        f.seek(SeekFrom::Start(offset))?;
        f.write_all(coalesced_frames)?;
        Ok(())
    }

    fn sync(&mut self) -> Result<(), WalError> {
        if self.file.is_none() {
            if !self.exists()? {
                return Ok(());
            }
            self.ensure_writable_file(false)?;
        }
        let f = self.file.as_mut().ok_or(WalError::InvalidHeader)?;
        f.sync_all()?;
        Ok(())
    }

    fn truncate(&mut self, new_len: u64) -> Result<(), WalError> {
        if self.file.is_none() && !self.exists()? {
            return Ok(());
        }
        let f = self.ensure_writable_file(false)?;
        let current = f.metadata()?.len();
        if new_len < current {
            f.set_len(new_len)?;
        }
        Ok(())
    }

    fn remove(&mut self) -> Result<(), WalError> {
        self.file = None;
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
        let f = self.ensure_writable_file(true)?;
        f.seek(SeekFrom::Start(offset))?;
        f.write_all(bytes)?;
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
