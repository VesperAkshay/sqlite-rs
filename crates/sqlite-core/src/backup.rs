//! Incremental snapshot copying between heterogeneous database connections.
use super::{Database, EngineError, JournalStore, LockableStore, WritablePageStore};
use sqlite_storage::PageId;

type Result<T> = std::result::Result<T, EngineError>;

/// Progress of an online backup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupStep {
    /// More pages remain.
    More,
    /// The destination was committed.
    Done,
}

#[derive(PartialEq, Eq)]
struct Version {
    header: Vec<u8>,
    frames: Option<(u64, u32, u32)>,
    count: u32,
}
#[derive(Default)]
struct Snapshot {
    version: Option<Version>,
    pages: Vec<Vec<u8>>,
}
trait Endpoint {
    fn copy(&mut self, out: &mut Snapshot, limit: usize) -> Result<()>;
    fn install(&mut self, image: &mut Snapshot) -> Result<()>;
}

/// A stepped backup. Each step releases the source read lock. The destination
/// is replaced atomically on the final step. Dropping an unfinished backup
/// discards its staged pages, which can occupy up to one database in memory.
pub struct Backup<'a> {
    src: &'a mut dyn Endpoint,
    dst: &'a mut dyn Endpoint,
    image: Snapshot,
    done: bool,
}
impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    /// Start copying the main database into another connection.
    pub fn backup_to<'a, T: LockableStore + WritablePageStore, K: JournalStore>(
        &'a mut self,
        dst: &'a mut Database<T, K>,
    ) -> Backup<'a> {
        Backup {
            src: self,
            dst,
            image: Snapshot::default(),
            done: false,
        }
    }
}
impl Backup<'_> {
    /// Copy up to the requested number of pages. Negative copies all remaining
    /// pages. A changed source restarts the copy at page one.
    /// # Errors
    /// Returns read, lock or destination commit failures.
    pub fn step(&mut self, pages: i32) -> Result<BackupStep> {
        if self.done {
            return Ok(BackupStep::Done);
        }
        self.src.copy(
            &mut self.image,
            usize::try_from(pages).unwrap_or(usize::MAX),
        )?;
        if self.remaining() != 0 {
            return Ok(BackupStep::More);
        }
        self.dst.install(&mut self.image)?;
        self.done = true;
        Ok(BackupStep::Done)
    }
    /// Page count at the last step, initially zero.
    #[must_use]
    pub fn page_count(&self) -> usize {
        self.image.version.as_ref().map_or(0, |v| v.count as usize)
    }
    /// Number of pages still to copy at the last step.
    #[must_use]
    pub fn remaining(&self) -> usize {
        if self.done {
            0
        } else {
            self.page_count() - self.image.pages.len()
        }
    }
}
impl<S: LockableStore + WritablePageStore, J: JournalStore> Endpoint for Database<S, J> {
    fn copy(&mut self, out: &mut Snapshot, limit: usize) -> Result<()> {
        let tx = self.tx_manager.begin_read()?;
        let version = Version {
            header: tx.with_page(PageId::new(1)?, |p| p[..100].to_vec())?,
            frames: tx.pager().wal_read_mark(),
            count: tx.page_count(),
        };
        if out.version.as_ref() != Some(&version) {
            out.pages.clear();
            out.version = Some(version);
        }
        for i in (u32::try_from(out.pages.len())
            .map_err(|_| EngineError::Execution("invalid page count".into()))?
            ..tx.page_count())
            .take(limit)
        {
            out.pages
                .push(tx.with_page(PageId::new(i + 1)?, <[u8]>::to_vec)?);
        }
        tx.commit()?;
        Ok(())
    }
    fn install(&mut self, image: &mut Snapshot) -> Result<()> {
        if self.query_only {
            return Err(sqlite_storage::StorageError::ReadOnly.into());
        }
        let wal = self.tx_manager.is_wal_mode();
        self.tx_manager.run_vacuum::<EngineError, _>(|pager, _| {
            let dst = pager
                .read_page_one_bytes()
                .map_err(crate::TransactionError::from)?;
            let header = &mut image.pages[0];
            if wal && header.len() != dst.len() {
                return Err(EngineError::Execution(
                    "cannot resize WAL destination".into(),
                ));
            }
            header[18..20].copy_from_slice(&dst[18..20]);
            for offset in [24, 40] {
                let next =
                    u32::from_be_bytes(dst[offset..offset + 4].try_into().unwrap()).wrapping_add(1);
                header[offset..offset + 4].copy_from_slice(&next.to_be_bytes());
            }
            header.copy_within(24..28, 92);
            header[96..100].copy_from_slice(&3_054_001u32.to_be_bytes());
            Ok(Some(std::mem::take(&mut image.pages)))
        })?;
        self.schema.reload(&mut self.tx_manager)?;
        Ok(())
    }
}
