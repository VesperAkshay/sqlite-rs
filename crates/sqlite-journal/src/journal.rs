//! Rollback journal storage backends (file-backed and in-memory).

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::JournalError;

/// Computes SQLite's standard `<db_path>-journal` path.
#[must_use]
pub fn journal_path_for<P: AsRef<Path>>(db_path: P) -> PathBuf {
    let mut os = db_path.as_ref().as_os_str().to_os_string();
    os.push("-journal");
    PathBuf::from(os)
}

/// Combined `Read + Seek` stream returned by [`JournalStore::open_reader`].
pub trait JournalReader: Read + Seek {}

impl<T: Read + Seek> JournalReader for T {}

/// Owned seekable journal stream paired with its byte length.
pub type JournalReaderStream = (Box<dyn JournalReader>, u64);

/// Persistence abstraction for a rollback journal.
pub trait JournalStore {
    /// Atomically unlink a prepared native group. Implementations must never
    /// report failure after a successful unlink.
    ///
    /// # Errors
    /// Fails if the group could not be committed.
    fn commit_group(
        &mut self,
        marker: crate::SuperJournal,
        extra: bool,
    ) -> Result<(), JournalError> {
        marker.commit(extra)?;
        Ok(())
    }
    /// Native journal path when this store participates in file group commits.
    fn native_path(&self) -> Option<&Path> {
        None
    }

    /// Returns `true` if a journal currently exists.
    ///
    /// # Errors
    ///
    /// Returns [`JournalError`] if existence cannot be determined.
    fn exists(&self) -> Result<bool, JournalError>;

    /// Reads the entire current journal bytes (or `None` if absent).
    ///
    /// # Errors
    ///
    /// Returns [`JournalError`] on I/O failure.
    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError>;

    /// Opens a seekable reader and returns `(reader, total_len)` for streaming recovery.
    ///
    /// # Errors
    ///
    /// Returns [`JournalError`] on I/O failure.
    fn open_reader(&self) -> Result<Option<JournalReaderStream>, JournalError> {
        let Some(bytes) = self.read_all()? else {
            return Ok(None);
        };
        let len = u64::try_from(bytes.len()).map_err(|_| JournalError::InvalidHeader)?;
        Ok(Some((Box::new(std::io::Cursor::new(bytes)), len)))
    }

    /// Creates or truncates the journal and writes `header` at offset `0`.
    ///
    /// # Errors
    ///
    /// Returns [`JournalError`] on I/O failure.
    fn create_with_header(&mut self, header: &[u8]) -> Result<(), JournalError>;

    /// Appends `bytes` to the end of the active journal.
    ///
    /// # Errors
    ///
    /// Returns [`JournalError`] on I/O failure.
    fn append(&mut self, bytes: &[u8]) -> Result<(), JournalError>;

    /// Overwrites bytes at offset `0` (used to update `nRec` in the header).
    ///
    /// # Errors
    ///
    /// Returns [`JournalError`] on I/O failure.
    fn write_at_start(&mut self, bytes: &[u8]) -> Result<(), JournalError>;

    /// Synchronizes journal data to durable storage.
    ///
    /// # Errors
    ///
    /// Returns [`JournalError`] on sync failure.
    fn sync(&mut self) -> Result<(), JournalError>;

    /// Synchronizes the parent directory containing the rollback journal file so
    /// a newly created `-journal` entry is durable on Unix.
    ///
    /// Defaults to a no-op for in-memory or custom stores. On non-Unix
    /// platforms (Windows), this is an intentional no-op matching SQLite's
    /// Windows VFS.
    ///
    /// # Errors
    ///
    /// Returns [`JournalError`] if opening or syncing the parent directory fails on Unix.
    fn sync_dir(&mut self) -> Result<(), JournalError> {
        Ok(())
    }

    /// Deletes or invalidates the journal upon commit/rollback completion.
    ///
    /// # Errors
    ///
    /// Returns [`JournalError`] on removal failure.
    fn remove(&mut self) -> Result<(), JournalError>;
}

/// File-backed SQLite rollback journal (`<db>-journal`).
#[derive(Debug)]
pub struct FileJournalStore {
    path: PathBuf,
    file: Option<File>,
    needs_dir_sync: bool,
}

impl FileJournalStore {
    /// Creates a handle targeting `<db_path>-journal`.
    #[must_use]
    pub fn for_database<P: AsRef<Path>>(db_path: P) -> Self {
        Self {
            path: journal_path_for(db_path),
            file: None,
            needs_dir_sync: false,
        }
    }

    /// Creates a handle targeting an explicit journal file path.
    #[must_use]
    pub fn new<P: AsRef<Path>>(journal_path: P) -> Self {
        Self {
            path: journal_path.as_ref().to_path_buf(),
            file: None,
            needs_dir_sync: false,
        }
    }

    /// Returns the path of the rollback journal file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl JournalStore for FileJournalStore {
    fn native_path(&self) -> Option<&Path> {
        Some(self.path())
    }
    fn exists(&self) -> Result<bool, JournalError> {
        Ok(self.path.exists())
    }

    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
        if !self.path.exists() {
            return Ok(None);
        }
        let mut f = File::open(&self.path)?;
        let mut buf = Vec::new();
        f.read_to_end(&mut buf)?;
        Ok(Some(buf))
    }

    fn open_reader(&self) -> Result<Option<JournalReaderStream>, JournalError> {
        match File::open(&self.path) {
            Ok(f) => {
                let len = f.metadata()?.len();
                Ok(Some((Box::new(f), len)))
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(JournalError::Io(err)),
        }
    }

    fn create_with_header(&mut self, header: &[u8]) -> Result<(), JournalError> {
        let (mut f, created) = match OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&self.path)
        {
            Ok(file) => (file, true),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .truncate(true)
                    .open(&self.path)?;
                (file, false)
            }
            Err(err) => return Err(JournalError::Io(err)),
        };
        f.write_all(header)?;
        self.file = Some(f);
        self.needs_dir_sync = created;
        Ok(())
    }

    fn append(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let f = self.file.as_mut().ok_or(JournalError::InvalidHeader)?;
        f.seek(SeekFrom::End(0))?;
        f.write_all(bytes)?;
        Ok(())
    }

    fn write_at_start(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let f = self.file.as_mut().ok_or(JournalError::InvalidHeader)?;
        f.seek(SeekFrom::Start(0))?;
        f.write_all(bytes)?;
        Ok(())
    }

    fn sync(&mut self) -> Result<(), JournalError> {
        let f = self.file.as_mut().ok_or(JournalError::InvalidHeader)?;
        f.sync_all()?;
        Ok(())
    }

    fn sync_dir(&mut self) -> Result<(), JournalError> {
        if !self.needs_dir_sync {
            return Ok(());
        }
        sqlite_storage::sync_parent_dir(&self.path)?;
        self.needs_dir_sync = false;
        Ok(())
    }

    fn remove(&mut self) -> Result<(), JournalError> {
        self.file = None;
        self.needs_dir_sync = false;
        if self.path.exists() {
            std::fs::remove_file(&self.path)?;
        }
        Ok(())
    }
}

/// In-memory [`JournalStore`] for deterministic crash-simulation testing.
#[derive(Debug, Default, Clone)]
pub struct MemoryJournalStore {
    bytes: Option<Vec<u8>>,
}

impl MemoryJournalStore {
    /// Creates an empty in-memory journal store (no active journal).
    #[must_use]
    pub const fn new() -> Self {
        Self { bytes: None }
    }

    /// Borrows the raw journal bytes if present.
    #[must_use]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        self.bytes.as_deref()
    }
}

impl JournalStore for MemoryJournalStore {
    fn exists(&self) -> Result<bool, JournalError> {
        Ok(self.bytes.is_some())
    }

    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
        Ok(self.bytes.clone())
    }

    fn create_with_header(&mut self, header: &[u8]) -> Result<(), JournalError> {
        self.bytes = Some(header.to_vec());
        Ok(())
    }

    fn append(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let buf = self.bytes.as_mut().ok_or(JournalError::InvalidHeader)?;
        buf.extend_from_slice(bytes);
        Ok(())
    }

    fn write_at_start(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let buf = self.bytes.as_mut().ok_or(JournalError::InvalidHeader)?;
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
        self.bytes = None;
        Ok(())
    }
}
