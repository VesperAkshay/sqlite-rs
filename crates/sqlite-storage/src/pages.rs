use crate::{
    LockLevel, LockableStore, PageId, PageSize, PageStore, StorageError, Vfs, VfsFile,
    WritablePageStore,
};
use sqlite_types::{DatabaseHeader, decode_database_header_with_file_len};
use std::{
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

/// Pager adapter over a named virtual database.
pub struct VfsPages {
    fs: Arc<dyn Vfs>,
    path: PathBuf,
    file: Box<dyn VfsFile>,
    header: DatabaseHeader,
    size: PageSize,
    usable: usize,
    writable: bool,
    level: LockLevel,
    retain: bool,
}
fn read(file: &dyn VfsFile, mut pos: u64, mut out: &mut [u8]) -> io::Result<()> {
    while !out.is_empty() {
        let n = file.read_at(pos, out)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        pos += n as u64;
        out = &mut out[n..];
    }
    Ok(())
}
fn metadata(file: &dyn VfsFile) -> Result<(DatabaseHeader, usize), StorageError> {
    let mut buf = [0; 100];
    read(file, 0, &mut buf)?;
    Ok(decode_database_header_with_file_len(&buf, file.len()?)?)
}
impl VfsPages {
    /// Open a named database, initializing new files under an exclusive lock.
    /// # Errors
    /// Propagates file, lock and header validation errors.
    pub fn open(
        fs: Arc<dyn Vfs>,
        path: &Path,
        create: bool,
        writable: bool,
        size: PageSize,
    ) -> Result<Self, StorageError> {
        let file = fs.open(path, create && writable)?;
        if file.is_empty()? && create && writable {
            for level in [
                LockLevel::Shared,
                LockLevel::Reserved,
                LockLevel::Pending,
                LockLevel::Exclusive,
            ] {
                file.lock(level)?;
            }
            if file.is_empty()? {
                let mut page = vec![0; size.as_usize()];
                crate::init_empty_database_page_one(&mut page, size);
                file.write_at(0, &page)?;
                file.sync()?;
                fs.sync_dir(path)?;
            }
            file.unlock()?;
        }
        let (header, usable) = metadata(&*file)?;
        let size = PageSize::new(header.page_size)?;
        Ok(Self {
            fs,
            path: path.into(),
            file,
            header,
            size,
            usable,
            writable,
            level: LockLevel::Unlocked,
            retain: false,
        })
    }
    fn check(&self, id: PageId, len: usize) -> Result<u64, StorageError> {
        if len != self.size.as_usize() {
            return Err(StorageError::BufferLengthMismatch {
                expected: self.size.as_usize(),
                actual: len,
            });
        }
        if id.get() > self.header.page_count {
            return Err(StorageError::InvalidPageId(id.get()));
        }
        Ok(id.zero_based_index() * u64::from(self.size.get()))
    }
    fn ensure_write(&self) -> Result<(), StorageError> {
        if self.is_writable() {
            Ok(())
        } else {
            Err(StorageError::ReadOnly)
        }
    }
}
impl PageStore for VfsPages {
    fn header(&self) -> &DatabaseHeader {
        &self.header
    }
    fn page_size(&self) -> PageSize {
        self.size
    }
    fn usable_size(&self) -> usize {
        self.usable
    }
    fn read_page(&self, id: PageId, buf: &mut [u8]) -> Result<(), StorageError> {
        Ok(read(&*self.file, self.check(id, buf.len())?, buf)?)
    }
    fn read_version_window(&self) -> Result<Option<([u8; 20], u64)>, StorageError> {
        let mut window = [0; 20];
        read(&*self.file, 24, &mut window)?;
        Ok(Some((window, self.file.len()?)))
    }
}
impl LockableStore for VfsPages {
    fn retain_exclusive(&mut self, enabled: bool) {
        self.retain = enabled;
    }
    fn lock_level(&self) -> LockLevel {
        self.level
    }
    fn acquire_lock(&mut self, target: LockLevel) -> Result<(), StorageError> {
        if self.retain && self.level == LockLevel::Exclusive {
            return Ok(());
        }
        if self.level == target {
            return Ok(());
        }
        self.file.lock(target)?;
        if self.level == LockLevel::Unlocked {
            match metadata(&*self.file) {
                Ok((header, usable)) => {
                    self.size = PageSize::new(header.page_size)?;
                    self.header = header;
                    self.usable = usable;
                }
                Err(err) => {
                    self.file.unlock()?;
                    return Err(err);
                }
            }
        }
        self.level = target;
        Ok(())
    }
}
impl WritablePageStore for VfsPages {
    fn replace_image(&mut self, pages: &[Vec<u8>]) -> Result<(), StorageError> {
        if !self.is_writable() {
            return Err(StorageError::ReadOnly);
        }
        let (header, usable, size) = crate::file::image_header(pages)?;
        let len = u64::from(header.page_count) * u64::from(size.get());
        let mut pos = 0;
        for page in pages {
            self.file.write_at(pos, page)?;
            pos += u64::from(size.get());
        }
        self.file.set_len(len)?;
        self.header = header;
        self.size = size;
        self.usable = usable;
        Ok(())
    }

    fn is_writable(&self) -> bool {
        self.writable && !self.header.forces_read_only()
    }
    fn write_page(&mut self, id: PageId, buf: &[u8]) -> Result<(), StorageError> {
        self.ensure_write()?;
        let offset = self.check(id, buf.len())?;
        let pending = if id.get() == 1 {
            Some(decode_database_header_with_file_len(buf, self.file.len()?)?)
        } else {
            None
        };
        self.file.write_at(offset, buf)?;
        if let Some((header, usable)) = pending {
            self.header = header;
            self.usable = usable;
        }
        Ok(())
    }
    fn allocate_pages(&mut self, count: u32) -> Result<Vec<PageId>, StorageError> {
        self.ensure_write()?;
        let old = self.page_count();
        let total = old
            .checked_add(count)
            .ok_or(StorageError::InvalidPageId(u32::MAX))?;
        self.file
            .set_len(u64::from(total) * u64::from(self.size.get()))?;
        self.header.page_count = total;
        (1..=count).map(|i| PageId::new(old + i)).collect()
    }
    fn truncate_pages(&mut self, count: u32, first: Option<&[u8]>) -> Result<(), StorageError> {
        self.ensure_write()?;
        if count == 0 {
            return Err(StorageError::InvalidPageId(0));
        }
        if let Some(buf) = first {
            self.check(PageId::new(1)?, buf.len())?;
        }
        self.file
            .set_len(u64::from(count) * u64::from(self.size.get()))?;
        self.header.page_count = count;
        if let Some(buf) = first {
            self.write_page(PageId::new(1)?, buf)?;
        }
        Ok(())
    }
    fn sync(&mut self) -> Result<(), StorageError> {
        Ok(self.file.sync()?)
    }
    fn sync_parent_dir(&mut self) -> Result<(), StorageError> {
        Ok(self.fs.sync_dir(&self.path)?)
    }
}
