//! SQLite multi-file rollback journal coordination.
use crate::journal_path_for;
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

/// Durable list of child journals. Dropping this handle leaves the rollback
/// decision intact. Only explicit unlink flips the decision to commit.
pub struct SuperJournal(String);
impl SuperJournal {
    /// Create the decision file before any child can contain its name.
    ///
    /// # Errors
    /// Returns an error on collision, non-UTF-8 paths or failed I/O.
    pub fn create(files: &[PathBuf], nonce: u32, sync: bool) -> io::Result<Self> {
        let first = files.first().ok_or(io::ErrorKind::InvalidInput)?;
        let name = format!("{}-mj{:06X}9{:02X}", utf8(first)?, nonce >> 8, nonce & 255);
        let mut out = fs::File::create_new(&name)?;
        for file in files {
            out.write_all(utf8(&journal_path_for(file))?.as_bytes())?;
            out.write_all(&[0])?;
        }
        if sync {
            out.sync_all()?;
            sqlite_storage::sync_parent_dir(Path::new(&name)).map_err(io::Error::other)?;
        }
        Ok(Self(name))
    }
    /// Filename stored in each participating journal.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.0
    }
    /// Commit the group. Directory sync failures after unlink cannot undo it.
    ///
    /// # Errors
    /// Returns an error if unlink fails before the commit point.
    pub fn commit(self, extra: bool) -> io::Result<()> {
        fs::remove_file(&self.0)?;
        if extra {
            let _ = sqlite_storage::sync_parent_dir(Path::new(&self.0));
        }
        Ok(())
    }
}
fn utf8(p: &Path) -> io::Result<&str> {
    p.to_str().ok_or_else(|| io::ErrorKind::InvalidInput.into())
}

// Never unlink an arbitrary path supplied by a journal. Require a regular
// SQLite decision file listing this child and no surviving journal.
pub(super) fn cleanup(path: &Path, child: &Path) {
    if !path.is_absolute()
        || !fs::symlink_metadata(path).is_ok_and(|m| m.is_file() && m.len() < 1024 * 1024)
    {
        return;
    }
    let Ok(list) = fs::read_to_string(path) else {
        return;
    };
    let Some(list) = list.strip_suffix('\0') else {
        return;
    };
    let mut found = false;
    for entry in list.split('\0') {
        let p = Path::new(entry);
        if !p.is_absolute() || !entry.ends_with("-journal") || !matches!(p.try_exists(), Ok(false))
        {
            return;
        }
        found |= p == child
            || (p.file_name() == child.file_name()
                && p.parent()
                    .and_then(|s| s.canonicalize().ok())
                    .is_some_and(|parent| {
                        Some(parent) == child.parent().and_then(|s| s.canonicalize().ok())
                    }));
    }
    if found {
        let _ = fs::remove_file(path);
    }
}
