use crate::{JournalError, JournalStore, WalError, WalStore};
use sqlite_storage::{PageSize, Vfs, VfsFile};
use std::{io, path::PathBuf, sync::Arc};
/// A named journal or WAL on an application-provided filesystem.
pub struct VfsLog {
    fs: Arc<dyn Vfs>,
    path: PathBuf,
}
impl VfsLog {
    /// Select a log path.
    #[must_use]
    pub fn new(fs: Arc<dyn Vfs>, path: PathBuf) -> Self {
        Self { fs, path }
    }
    fn open(&self, create: bool) -> io::Result<Box<dyn VfsFile>> {
        self.fs.open(&self.path, create)
    }
    fn present(&self) -> io::Result<bool> {
        self.fs.exists(&self.path)
    }
}
impl JournalStore for VfsLog {
    fn exists(&self) -> Result<bool, JournalError> {
        Ok(self.present()?)
    }
    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
        if !self.present()? {
            return Ok(None);
        }
        Ok(Some(self.open(false)?.read_all()?))
    }
    fn create_with_header(&mut self, header: &[u8]) -> Result<(), JournalError> {
        let f = self.open(true)?;
        f.set_len(0)?;
        Ok(f.write_at(0, header)?)
    }
    fn append(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        let f = self.open(false)?;
        Ok(f.write_at(f.len()?, bytes)?)
    }
    fn write_at_start(&mut self, bytes: &[u8]) -> Result<(), JournalError> {
        Ok(self.open(false)?.write_at(0, bytes)?)
    }
    fn sync(&mut self) -> Result<(), JournalError> {
        Ok(self.open(false)?.sync()?)
    }
    fn sync_dir(&mut self) -> Result<(), JournalError> {
        Ok(self.fs.sync_dir(&self.path)?)
    }
    fn remove(&mut self) -> Result<(), JournalError> {
        Ok(self.fs.remove(&self.path)?)
    }
}
impl WalStore for VfsLog {
    fn exists(&self) -> Result<bool, WalError> {
        Ok(self.present()?)
    }
    fn file_len(&self) -> Result<u64, WalError> {
        if !self.present()? {
            return Ok(0);
        }
        Ok(self.open(false)?.len()?)
    }
    fn read_header(&self) -> Result<Option<[u8; 32]>, WalError> {
        let mut h = [0; 32];
        Ok((self.read_range(0, &mut h)? == 32).then_some(h))
    }
    fn read_range(&self, offset: u64, buf: &mut [u8]) -> Result<usize, WalError> {
        if !self.present()? {
            return Ok(0);
        }
        let f = self.open(false)?;
        let mut n = 0;
        while n < buf.len() {
            let read = f.read_at(offset + n as u64, &mut buf[n..])?;
            if read == 0 {
                break;
            }
            n += read;
        }
        Ok(n)
    }
    fn read_frame_payload_into(
        &self,
        index: u32,
        size: PageSize,
        out: &mut [u8],
    ) -> Result<(), WalError> {
        if index == 0 || out.len() != size.as_usize() {
            return Err(WalError::InvalidFrame);
        }
        if self.read_range(
            56 + u64::from(index - 1) * (24 + u64::from(size.get())),
            out,
        )? != out.len()
        {
            return Err(WalError::FrameOutOfRange {
                frame_index: index,
                available_len: self.file_len()?,
            });
        }
        Ok(())
    }
    fn write_header(&mut self, header: &[u8; 32]) -> Result<(), WalError> {
        self.write_raw_at(0, header)
    }
    fn write_frames_at(
        &mut self,
        start: u32,
        size: PageSize,
        bytes: &[u8],
    ) -> Result<(), WalError> {
        if start == 0 || !bytes.len().is_multiple_of(24 + size.as_usize()) {
            return Err(WalError::InvalidFrame);
        }
        let off = 32 + u64::from(start - 1) * (24 + u64::from(size.get()));
        if off > self.file_len()? {
            return Err(WalError::FrameOutOfRange {
                frame_index: start,
                available_len: self.file_len()?,
            });
        }
        self.write_raw_at(off, bytes)
    }
    fn write_raw_at(&mut self, off: u64, bytes: &[u8]) -> Result<(), WalError> {
        Ok(self.open(true)?.write_at(off, bytes)?)
    }
    fn sync(&mut self) -> Result<(), WalError> {
        Ok(self.open(false)?.sync()?)
    }
    fn needs_dir_sync(&self) -> bool {
        true
    }
    fn sync_dir(&mut self) -> Result<(), WalError> {
        Ok(self.fs.sync_dir(&self.path)?)
    }
    fn truncate(&mut self, len: u64) -> Result<(), WalError> {
        Ok(self.open(true)?.set_len(len)?)
    }
    fn remove(&mut self) -> Result<(), WalError> {
        Ok(self.fs.remove(&self.path)?)
    }
}
