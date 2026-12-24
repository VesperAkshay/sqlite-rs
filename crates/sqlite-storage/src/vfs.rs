//! Synchronous random-access virtual files. Paths are scoped to a filesystem.
use crate::{LockLevel, StorageError};
use std::{
    collections::HashMap,
    fmt::Debug,
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

/// A file handle with independent lock ownership. Dropping it releases locks.
#[allow(clippy::missing_errors_doc)]
pub trait VfsFile: Send + Sync {
    /// Read up to the end of file.
    fn read_at(&self, offset: u64, out: &mut [u8]) -> io::Result<usize>;
    /// Write the complete slice, zero filling any gap.
    fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<()>;
    /// Current byte length.
    fn len(&self) -> io::Result<u64>;
    /// Whether the length is zero.
    fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    /// Truncate or zero extend.
    fn set_len(&self, len: u64) -> io::Result<()>;
    /// Flush contents and metadata.
    fn sync(&self) -> io::Result<()>;
    /// Change the lock held by this handle, returning Busy on contention.
    fn lock(&self, level: LockLevel) -> Result<(), StorageError>;
    /// Release the handle's lock.
    fn unlock(&self) -> Result<(), StorageError> {
        self.lock(LockLevel::Unlocked)
    }
    /// Copy a complete file with checked allocation.
    fn read_all(&self) -> io::Result<Vec<u8>> {
        let n = index(self.len()?)?;
        let mut result = Vec::new();
        result.try_reserve_exact(n).map_err(io::Error::other)?;
        result.resize(n, 0);
        let mut pos = 0;
        while pos < n {
            let count = self.read_at(pos as u64, &mut result[pos..])?;
            if count == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            pos += count;
        }
        Ok(result)
    }
}
/// Namespace for database, rollback journal and WAL files.
#[allow(clippy::missing_errors_doc)]
pub trait Vfs: Debug + Send + Sync {
    /// Open without truncating. Creation is allowed only when requested.
    fn open(&self, path: &Path, create: bool) -> io::Result<Box<dyn VfsFile>>;
    /// Sync the directory containing this file.
    fn sync_dir(&self, path: &Path) -> io::Result<()>;
    /// Remove the named file if present.
    fn remove(&self, path: &Path) -> io::Result<()>;
    /// Check presence without masking access errors.
    fn exists(&self, path: &Path) -> io::Result<bool>;
}
fn index(n: u64) -> io::Result<usize> {
    usize::try_from(n).map_err(|_| io::ErrorKind::InvalidInput.into())
}
#[derive(Debug, Default)]
struct Node {
    data: Vec<u8>,
    locks: HashMap<u64, LockLevel>,
}
/// A clone shares its namespace. Independently constructed filesystems are isolated.
#[derive(Clone, Default, Debug)]
pub struct MemoryVfs(Arc<Mutex<HashMap<PathBuf, Arc<Mutex<Node>>>>>);
impl MemoryVfs {
    /// Create an empty namespace.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}
struct MemoryFile {
    node: Arc<Mutex<Node>>,
    id: u64,
}
impl Drop for MemoryFile {
    fn drop(&mut self) {
        let _ = self.unlock();
    }
}
impl Vfs for MemoryVfs {
    fn open(&self, path: &Path, create: bool) -> io::Result<Box<dyn VfsFile>> {
        let mut map = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !create && !map.contains_key(path) {
            return Err(io::ErrorKind::NotFound.into());
        }
        Ok(Box::new(MemoryFile {
            node: map.entry(path.into()).or_default().clone(),
            id: crate::lock::next_lock_id(),
        }))
    }
    fn sync_dir(&self, _: &Path) -> io::Result<()> {
        Ok(())
    }
    fn remove(&self, path: &Path) -> io::Result<()> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(path);
        Ok(())
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        Ok(self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(path))
    }
}
impl MemoryFile {
    fn node(&self) -> std::sync::MutexGuard<'_, Node> {
        self.node
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}
fn resize(buf: &mut Vec<u8>, n: usize) -> io::Result<()> {
    buf.try_reserve(n.saturating_sub(buf.len()))
        .map_err(io::Error::other)?;
    buf.resize(n, 0);
    Ok(())
}
impl VfsFile for MemoryFile {
    fn read_at(&self, off: u64, out: &mut [u8]) -> io::Result<usize> {
        let node = self.node();
        let bytes = node.data.get(index(off)?..).unwrap_or_default();
        let n = out.len().min(bytes.len());
        out[..n].copy_from_slice(&bytes[..n]);
        Ok(n)
    }
    fn write_at(&self, off: u64, data: &[u8]) -> io::Result<()> {
        let start = index(off)?;
        let end = start
            .checked_add(data.len())
            .ok_or(io::ErrorKind::InvalidInput)?;
        let mut node = self.node();
        if end > node.data.len() {
            resize(&mut node.data, end)?;
        }
        node.data[start..end].copy_from_slice(data);
        Ok(())
    }
    fn len(&self) -> io::Result<u64> {
        Ok(self.node().data.len() as u64)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        resize(&mut self.node().data, index(len)?)
    }
    fn sync(&self) -> io::Result<()> {
        Ok(())
    }
    fn lock(&self, level: LockLevel) -> Result<(), StorageError> {
        let mut node = self.node();
        if level == LockLevel::Unlocked {
            node.locks.remove(&self.id);
            return Ok(());
        }
        for (&id, &held) in &node.locks {
            if id != self.id
                && (held == LockLevel::Exclusive
                    || level == LockLevel::Exclusive
                    || (held >= LockLevel::Reserved && level >= LockLevel::Reserved)
                    || (held == LockLevel::Pending && !node.locks.contains_key(&self.id)))
            {
                return Err(StorageError::Busy);
            }
        }
        node.locks.insert(self.id, level);
        Ok(())
    }
}
/// Standard filesystem services on native targets.
#[derive(Default, Debug, Clone, Copy)]
pub struct StdFsVfs;
#[cfg(not(target_arch = "wasm32"))]
mod native {
    use super::{LockLevel, Mutex, Path, StdFsVfs, StorageError, Vfs, VfsFile, io};
    use crate::lock::{LockKey, next_lock_id, transition_lock};
    use std::{
        fs::{File, OpenOptions},
        io::{Read, Seek, SeekFrom, Write},
    };
    struct Native(Mutex<File>, LockKey, u64);
    impl Drop for Native {
        fn drop(&mut self) {
            let _ = self.unlock();
        }
    }
    impl Native {
        fn file(&self) -> std::sync::MutexGuard<'_, File> {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }
    }
    impl Vfs for StdFsVfs {
        fn open(&self, path: &Path, create: bool) -> io::Result<Box<dyn VfsFile>> {
            Ok(Box::new(Native(
                Mutex::new(
                    OpenOptions::new()
                        .create(create)
                        .truncate(false)
                        .read(true)
                        .write(true)
                        .open(path)?,
                ),
                LockKey::File(path.canonicalize()?),
                next_lock_id(),
            )))
        }
        fn exists(&self, path: &Path) -> io::Result<bool> {
            path.try_exists()
        }
        fn remove(&self, path: &Path) -> io::Result<()> {
            match std::fs::remove_file(path) {
                Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
                res => res,
            }
        }
        fn sync_dir(&self, path: &Path) -> io::Result<()> {
            crate::sync_parent_dir(path).map_err(io::Error::other)
        }
    }
    impl VfsFile for Native {
        fn read_at(&self, off: u64, out: &mut [u8]) -> io::Result<usize> {
            let mut f = self.file();
            f.seek(SeekFrom::Start(off))?;
            f.read(out)
        }
        fn write_at(&self, off: u64, data: &[u8]) -> io::Result<()> {
            let mut f = self.file();
            f.seek(SeekFrom::Start(off))?;
            f.write_all(data)
        }
        fn len(&self) -> io::Result<u64> {
            Ok(self.file().metadata()?.len())
        }
        fn set_len(&self, n: u64) -> io::Result<()> {
            self.file().set_len(n)
        }
        fn sync(&self) -> io::Result<()> {
            self.file().sync_all()
        }
        fn lock(&self, level: LockLevel) -> Result<(), StorageError> {
            transition_lock(
                &self.1,
                self.2,
                level,
                Some(&self.file()),
                #[cfg(windows)]
                None,
            )?;
            Ok(())
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl StdFsVfs {
    /// Open the native pager backend with its cached handles and sidecar locks.
    /// # Errors
    /// Propagates filesystem and header validation failures.
    pub fn open_database(
        &self,
        path: &Path,
        read_only: bool,
        create: bool,
        size: Option<crate::PageSize>,
    ) -> Result<crate::DatabaseFile, StorageError> {
        if read_only {
            return crate::DatabaseFile::open(path);
        }
        if !create || self.exists(path)? {
            return crate::DatabaseFile::open_read_write(path);
        }
        crate::DatabaseFile::create(path, size.unwrap_or(crate::PageSize::new(4096)?))
    }
}
