//! Disk-backed subjournal spill for savepoint and statement-level undo logs.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::cache::{BatchUndoOp, PageCache};
use crate::pager::types::StatementUndoLog;

static SUBJOURNAL_SEQ: AtomicU64 = AtomicU64::new(1);

/// Disk-backed temporary subjournal file holding spilled `FullPage` undo pre-images.
///
/// Closes the open file handle before removing the temporary file in [`Drop`] so
/// cleanup succeeds reliably on Windows as well as POSIX platforms.
#[derive(Debug)]
pub(super) struct SubjournalSpill {
    file: Option<File>,
    path: PathBuf,
    write_offset: u64,
}

impl SubjournalSpill {
    fn create_temp() -> std::io::Result<Self> {
        let dir = std::env::temp_dir();
        let pid = std::process::id();
        for _ in 0..16 {
            let seq = SUBJOURNAL_SEQ.fetch_add(1, Ordering::Relaxed);
            let path = dir.join(format!("sqlite-rs-subjournal-{pid}-{seq}.tmp"));
            match OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&path)
            {
                Ok(file) => {
                    return Ok(Self {
                        file: Some(file),
                        path,
                        write_offset: 0,
                    });
                }
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(err) => return Err(err),
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "failed to create unique subjournal temp file",
        ))
    }

    fn append_page(&mut self, bytes: &[u8]) -> std::io::Result<u64> {
        let Some(file) = self.file.as_mut() else {
            return Err(std::io::Error::other("subjournal file closed"));
        };
        let offset = self.write_offset;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(bytes)?;
        self.write_offset = offset
            .checked_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
            .ok_or_else(|| std::io::Error::other("subjournal offset overflow"))?;
        Ok(offset)
    }

    pub(super) fn read_page(&mut self, offset: u64, dst: &mut [u8]) -> bool {
        let Some(file) = self.file.as_mut() else {
            return false;
        };
        if file.seek(SeekFrom::Start(offset)).is_err() {
            return false;
        }
        file.read_exact(dst).is_ok()
    }
}

impl Drop for SubjournalSpill {
    fn drop(&mut self) {
        // Explicitly drop the handle before removing the file for Windows compatibility.
        drop(self.file.take());
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Computes total in-memory undo buffer bytes held by `log`.
pub(super) fn undo_log_memory_bytes(log: &StatementUndoLog) -> usize {
    let full_page_bytes: usize = log
        .undo
        .iter()
        .map(|op| match op {
            BatchUndoOp::FullPage { prev_bytes, .. } => prev_bytes.len(),
            BatchUndoOp::SpilledFullPage { .. } | BatchUndoOp::PatchRanges { .. } => 0,
        })
        .sum();
    full_page_bytes.saturating_add(log.arena.len())
}

/// Spills in-memory `FullPage` undo pre-images from `log` to disk when its memory
/// footprint exceeds `max_bytes`. Returns the number of pages spilled.
pub(super) fn maybe_spill_undo_log(
    log: &mut StatementUndoLog,
    max_bytes: usize,
    cache: &mut PageCache,
) -> u64 {
    if max_bytes == usize::MAX || undo_log_memory_bytes(log) <= max_bytes {
        return 0;
    }

    let mut spilled_count = 0_u64;
    if log.subjournals.is_empty() {
        let Ok(spill) = SubjournalSpill::create_temp() else {
            return 0;
        };
        log.subjournals.push(spill);
    }
    let subjournal_idx = log.subjournals.len() - 1;

    for op in &mut log.undo {
        if let BatchUndoOp::FullPage {
            page_id,
            was_dirty,
            prev_bytes,
        } = op
        {
            let Ok(offset) = log.subjournals[subjournal_idx].append_page(prev_bytes) else {
                break;
            };
            let len = prev_bytes.len();
            let pid = *page_id;
            let wd = *was_dirty;
            let recycled = std::mem::take(prev_bytes);
            cache.recycle_buffer(recycled);
            *op = BatchUndoOp::SpilledFullPage {
                page_id: pid,
                was_dirty: wd,
                subjournal_idx,
                offset,
                len,
            };
            spilled_count += 1;
        }
    }

    spilled_count
}
