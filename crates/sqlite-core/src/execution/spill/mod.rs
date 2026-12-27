//! Pure-`std` temporary spill file substrate, binary row codec, and SQLite-compatible hashing.
//!
//! Used by external execution operators (`Sort`, `HashJoin`, `Aggregate`/`Distinct`, `Window`)
//! when operator working sets exceed `OpenOptions::max_operator_memory` and `PRAGMA temp_store`
//! permits disk spilling.

pub(crate) mod group;
pub(crate) mod hash_join;
pub(crate) mod sort;
pub(crate) mod window;

use std::cell::RefCell;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

use sqlite_types::{Collation, Value};

use crate::execution::{EngineError, ExecutionStats};

/// Minimum `max_operator_memory` budget (8 KiB) required before external spilling is enabled.
///
/// Budgets below this threshold cannot accommodate basic spill I/O buffers and merge state,
/// so operators enforce `EngineError::MemoryLimitExceeded` directly (preserving strict OOM-guard
/// behavior for tiny test budgets such as 64 B or 4 KiB).
pub(crate) const MIN_SPILL_WORK_MEM_BYTES: usize = 8 * 1024;

/// Buffered reader/writer capacity per spill file (16 KiB).
pub(crate) const SPILL_IO_BUF_BYTES: usize = 16 * 1024;

static NEXT_SPILL_FILE_ID: AtomicU64 = AtomicU64::new(1);

/// Temp-file storage mode matching SQLite's `PRAGMA temp_store`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
#[non_exhaustive]
pub enum TempStore {
    /// `0` / `DEFAULT`: spill to temp files for disk-backed databases; stay in memory for `:memory:`.
    #[default]
    Default = 0,
    /// `1` / `FILE`: allow spilling to temporary files even for `:memory:` databases.
    File = 1,
    /// `2` / `MEMORY`: never spill to disk; exceeding `max_operator_memory` returns
    /// [`EngineError::MemoryLimitExceeded`].
    Memory = 2,
}

impl TempStore {
    /// Converts SQLite's integer representation (`0`, `1`, `2`) into [`TempStore`].
    #[must_use]
    pub const fn from_i64(v: i64) -> Option<Self> {
        match v {
            0 => Some(Self::Default),
            1 => Some(Self::File),
            2 => Some(Self::Memory),
            _ => None,
        }
    }

    /// Returns the integer value (`0`, `1`, `2`) returned by `PRAGMA temp_store;`.
    #[must_use]
    pub const fn as_i64(self) -> i64 {
        self as i64
    }
}

/// Per-query configuration controlling whether and how operators spill to disk.
#[derive(Debug, Clone)]
pub(crate) struct SpillConfig {
    pub(crate) work_mem_bytes: usize,
    pub(crate) max_spill_bytes: Option<usize>,
    pub(crate) temp_store: TempStore,
    pub(crate) is_memory_db: bool,
    pub(crate) temp_dir: Option<PathBuf>,
}

impl Default for SpillConfig {
    fn default() -> Self {
        Self {
            work_mem_bytes: crate::execution::DEFAULT_MAX_OPERATOR_MEMORY,
            max_spill_bytes: None,
            temp_store: TempStore::Default,
            is_memory_db: false,
            temp_dir: None,
        }
    }
}

impl SpillConfig {
    /// Returns a memory-only configuration with the given byte budget.
    #[must_use]
    #[allow(dead_code)]
    pub(crate) const fn memory_only(work_mem_bytes: usize) -> Self {
        Self {
            work_mem_bytes,
            max_spill_bytes: None,
            temp_store: TempStore::Memory,
            is_memory_db: false,
            temp_dir: None,
        }
    }

    /// Returns `true` when spilling to temporary files is permitted for this configuration.
    #[must_use]
    pub(crate) const fn can_spill(&self) -> bool {
        if self.work_mem_bytes == 0 || self.work_mem_bytes < MIN_SPILL_WORK_MEM_BYTES {
            return false;
        }
        match self.temp_store {
            TempStore::Memory => false,
            TempStore::File => true,
            TempStore::Default => !self.is_memory_db,
        }
    }

    /// Checks whether an operator using `used_bytes` fits in RAM or must spill / fail.
    ///
    /// Returns `Ok(false)` when within budget, `Ok(true)` when the budget is exceeded and
    /// spilling is allowed, or `Err(EngineError::MemoryLimitExceeded)` when spilling is disallowed.
    pub(crate) fn check_or_should_spill(
        &self,
        operator: &'static str,
        used_bytes: usize,
    ) -> Result<bool, EngineError> {
        if self.work_mem_bytes == 0 || used_bytes <= self.work_mem_bytes {
            return Ok(false);
        }
        if self.can_spill() {
            Ok(true)
        } else {
            Err(EngineError::MemoryLimitExceeded {
                operator,
                limit_bytes: self.work_mem_bytes,
            })
        }
    }
}

/// Telemetry counters collected during external spill execution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SpillStats {
    pub(crate) files_created: u64,
    pub(crate) runs_or_partitions_spilled: u64,
    pub(crate) bytes_written: u64,
    pub(crate) bytes_read: u64,
}

#[derive(Debug)]
struct SpillTrackerInner {
    stats: SpillStats,
    max_spill_bytes: Option<usize>,
    temp_dir: Option<PathBuf>,
}

/// Shared handle for tracking spill file creation, I/O volume, and spill byte limits.
#[derive(Debug, Clone)]
pub(crate) struct SpillTracker {
    inner: Rc<RefCell<SpillTrackerInner>>,
}

impl SpillTracker {
    /// Creates a new [`SpillTracker`] configured from `config`.
    #[must_use]
    pub(crate) fn new(config: &SpillConfig) -> Self {
        Self {
            inner: Rc::new(RefCell::new(SpillTrackerInner {
                stats: SpillStats::default(),
                max_spill_bytes: config.max_spill_bytes,
                temp_dir: config.temp_dir.clone(),
            })),
        }
    }

    /// Returns a snapshot of the accumulated spill counters.
    #[must_use]
    pub(crate) fn stats(&self) -> SpillStats {
        self.inner.borrow().stats
    }

    /// Records a logical run or partition spill event.
    pub(crate) fn record_spill_unit(&self) {
        let mut inner = self.inner.borrow_mut();
        inner.stats.runs_or_partitions_spilled =
            inner.stats.runs_or_partitions_spilled.saturating_add(1);
    }

    /// Flushes accumulated spill counters into [`ExecutionStats`].
    pub(crate) fn flush_into_execution_stats(&self, exec_stats: &mut ExecutionStats) {
        let stats = self.stats();
        exec_stats.spill_files_created = exec_stats
            .spill_files_created
            .saturating_add(stats.files_created);
        exec_stats.spill_bytes_written = exec_stats
            .spill_bytes_written
            .saturating_add(stats.bytes_written);
        exec_stats.spill_bytes_read = exec_stats.spill_bytes_read.saturating_add(stats.bytes_read);
    }

    fn record_file_created(&self) {
        let mut inner = self.inner.borrow_mut();
        inner.stats.files_created = inner.stats.files_created.saturating_add(1);
    }

    fn record_write(&self, bytes: usize) -> Result<(), EngineError> {
        let mut inner = self.inner.borrow_mut();
        let next_written = inner.stats.bytes_written.saturating_add(bytes as u64);
        if let Some(limit) = inner.max_spill_bytes
            && next_written > limit as u64
        {
            return Err(EngineError::Execution(format!(
                "temporary spill limit exceeded (limit {limit} bytes)"
            )));
        }
        inner.stats.bytes_written = next_written;
        Ok(())
    }

    fn record_read(&self, bytes: usize) {
        let mut inner = self.inner.borrow_mut();
        inner.stats.bytes_read = inner.stats.bytes_read.saturating_add(bytes as u64);
    }

    fn resolved_temp_dir(&self) -> PathBuf {
        self.inner
            .borrow()
            .temp_dir
            .clone()
            .unwrap_or_else(std::env::temp_dir)
    }
}

/// Auto-cleaned temporary spill file on disk.
///
/// Guarantees that on Windows, Linux, and macOS the OS file handle is closed before
/// `std::fs::remove_file` is invoked.
#[derive(Debug)]
pub(crate) struct TempSpillFile {
    file: Option<File>,
    path: PathBuf,
    tracker: SpillTracker,
}

impl TempSpillFile {
    /// Creates a new uniquely named temporary spill file.
    pub(crate) fn create(tag: &str, tracker: SpillTracker) -> Result<Self, EngineError> {
        let dir = tracker.resolved_temp_dir();
        let pid = std::process::id();
        for _ in 0..64 {
            let seq = NEXT_SPILL_FILE_ID.fetch_add(1, Ordering::Relaxed);
            let name = format!("sqlite-rs-spill-{pid}-{seq}-{tag}.tmp");
            let path = dir.join(name);
            match OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&path)
            {
                Ok(file) => {
                    tracker.record_file_created();
                    return Ok(Self {
                        file: Some(file),
                        path,
                        tracker,
                    });
                }
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(err) => {
                    return Err(EngineError::Execution(format!(
                        "failed to create spill file {}: {err}",
                        path.display()
                    )));
                }
            }
        }
        Err(EngineError::Execution(
            "failed to allocate unique temporary spill file".to_owned(),
        ))
    }

    /// Returns the filesystem path of this spill file.
    #[must_use]
    #[allow(dead_code)]
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Converts this spill file into a buffered writer that cleans up the file on drop.
    pub(crate) fn into_writer(mut self) -> Result<SpillWriter, EngineError> {
        let file = self
            .file
            .take()
            .ok_or_else(|| EngineError::Execution("spill file handle already taken".to_owned()))?;
        Ok(SpillWriter {
            writer: Some(BufWriter::with_capacity(SPILL_IO_BUF_BYTES, file)),
            path: std::mem::take(&mut self.path),
            tracker: self.tracker.clone(),
        })
    }
}

impl Drop for TempSpillFile {
    fn drop(&mut self) {
        // Close handle before unlinking (required on Windows).
        drop(self.file.take());
        if !self.path.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Buffered writer over a [`TempSpillFile`] that deletes the underlying file if dropped early.
pub(crate) struct SpillWriter {
    writer: Option<BufWriter<File>>,
    path: PathBuf,
    tracker: SpillTracker,
}

impl SpillWriter {
    /// Appends a single row (`Vec<Value>`) to the spill file.
    pub(crate) fn write_row(&mut self, row: &[Value]) -> Result<(), EngineError> {
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| EngineError::Execution("spill writer already finalized".to_owned()))?;
        let written = encode_row(writer, row)?;
        self.tracker.record_write(written)
    }

    /// Appends a `(u64, Vec<Value>)` keyed row to the spill file.
    pub(crate) fn write_keyed_row(&mut self, key: u64, row: &[Value]) -> Result<(), EngineError> {
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| EngineError::Execution("spill writer already finalized".to_owned()))?;
        let written = encode_keyed_row(writer, key, row)?;
        self.tracker.record_write(written)
    }

    /// Appends a pair of value slices `(a, b)` (e.g. `(projected_row, sort_keys)`) to the spill file.
    pub(crate) fn write_row_pair(&mut self, a: &[Value], b: &[Value]) -> Result<(), EngineError> {
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| EngineError::Execution("spill writer already finalized".to_owned()))?;
        let mut written = encode_row(writer, a)?;
        written = written.saturating_add(encode_row(writer, b)?);
        self.tracker.record_write(written)
    }

    /// Flushes buffered writes, rewinds to offset 0, and returns a [`SpillReader`].
    pub(crate) fn finish_and_rewind(mut self) -> Result<SpillReader, EngineError> {
        let writer = self
            .writer
            .take()
            .ok_or_else(|| EngineError::Execution("spill writer already finalized".to_owned()))?;
        let mut file = writer.into_inner().map_err(|err| {
            EngineError::Execution(format!("failed to flush spill writer: {}", err.error()))
        })?;
        file.seek(SeekFrom::Start(0))
            .map_err(|err| EngineError::Execution(format!("failed to rewind spill file: {err}")))?;
        Ok(SpillReader {
            reader: Some(BufReader::with_capacity(SPILL_IO_BUF_BYTES, file)),
            path: std::mem::take(&mut self.path),
            tracker: self.tracker.clone(),
        })
    }
}

impl Drop for SpillWriter {
    fn drop(&mut self) {
        drop(self.writer.take());
        if !self.path.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Buffered sequential reader over a [`TempSpillFile`] that closes and deletes the file on drop.
pub(crate) struct SpillReader {
    reader: Option<BufReader<File>>,
    path: PathBuf,
    tracker: SpillTracker,
}

impl SpillReader {
    /// Reads the next `Vec<Value>` row, returning `Ok(None)` at clean EOF.
    pub(crate) fn read_row(&mut self) -> Result<Option<Vec<Value>>, EngineError> {
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| EngineError::Execution("spill reader already closed".to_owned()))?;
        let (row, bytes) = decode_row(reader)?;
        if bytes > 0 {
            self.tracker.record_read(bytes);
        }
        Ok(row)
    }

    /// Reads the next `(u64, Vec<Value>)` keyed row, returning `Ok(None)` at clean EOF.
    pub(crate) fn read_keyed_row(&mut self) -> Result<Option<(u64, Vec<Value>)>, EngineError> {
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| EngineError::Execution("spill reader already closed".to_owned()))?;
        let (item, bytes) = decode_keyed_row(reader)?;
        if bytes > 0 {
            self.tracker.record_read(bytes);
        }
        Ok(item)
    }

    /// Reads the next `(Vec<Value>, Vec<Value>)` pair, returning `Ok(None)` at clean EOF.
    #[allow(clippy::type_complexity)]
    pub(crate) fn read_row_pair(
        &mut self,
    ) -> Result<Option<(Vec<Value>, Vec<Value>)>, EngineError> {
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| EngineError::Execution("spill reader already closed".to_owned()))?;
        let (first, bytes_a) = decode_row(reader)?;
        let Some(a) = first else {
            return Ok(None);
        };
        let (second, bytes_b) = decode_row(reader)?;
        let Some(b) = second else {
            return Err(EngineError::Execution(
                "truncated spill record pair".to_owned(),
            ));
        };
        self.tracker.record_read(bytes_a.saturating_add(bytes_b));
        Ok(Some((a, b)))
    }
}

impl Drop for SpillReader {
    fn drop(&mut self) {
        drop(self.reader.take());
        if !self.path.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

const TAG_NULL: u8 = 0;
const TAG_INT: u8 = 1;
const TAG_REAL: u8 = 2;
const TAG_TEXT: u8 = 3;
const TAG_BLOB: u8 = 4;

fn io_err(ctx: &str, err: &std::io::Error) -> EngineError {
    EngineError::Execution(format!("spill I/O error ({ctx}): {err}"))
}

fn read_u32_len(r: &mut impl Read, ctx: &str) -> Result<usize, EngineError> {
    let mut buf = [0u8; 4];
    r.read_exact(&mut buf).map_err(|e| io_err(ctx, &e))?;
    Ok(u32::from_le_bytes(buf) as usize)
}

fn read_opt_u32_len(r: &mut impl Read) -> Result<Option<usize>, EngineError> {
    let mut first = [0u8; 1];
    match r.read(&mut first) {
        Ok(0) => return Ok(None),
        Ok(_) => {}
        Err(e) => return Err(io_err("read len prefix", &e)),
    }
    let mut rest = [0u8; 3];
    r.read_exact(&mut rest)
        .map_err(|e| io_err("read len tail", &e))?;
    let bytes = [first[0], rest[0], rest[1], rest[2]];
    Ok(Some(u32::from_le_bytes(bytes) as usize))
}

/// Encodes a single [`Value`] losslessly to `w`, returning the byte count written.
pub(crate) fn encode_value(w: &mut impl Write, val: &Value) -> Result<usize, EngineError> {
    match val {
        Value::Null => {
            w.write_all(&[TAG_NULL]).map_err(|e| io_err("null", &e))?;
            Ok(1)
        }
        Value::Integer(i) => {
            w.write_all(&[TAG_INT]).map_err(|e| io_err("int tag", &e))?;
            w.write_all(&i.to_le_bytes())
                .map_err(|e| io_err("int body", &e))?;
            Ok(9)
        }
        Value::Real(f) => {
            w.write_all(&[TAG_REAL])
                .map_err(|e| io_err("real tag", &e))?;
            w.write_all(&f.to_bits().to_le_bytes())
                .map_err(|e| io_err("real body", &e))?;
            Ok(9)
        }
        Value::Text(s) => {
            let len = u32::try_from(s.len())
                .map_err(|_| EngineError::Execution("spill text exceeds 4 GiB".to_owned()))?;
            w.write_all(&[TAG_TEXT])
                .map_err(|e| io_err("text tag", &e))?;
            w.write_all(&len.to_le_bytes())
                .map_err(|e| io_err("text len", &e))?;
            w.write_all(s.as_bytes())
                .map_err(|e| io_err("text body", &e))?;
            Ok(5usize.saturating_add(s.len()))
        }
        Value::Blob(b) => {
            let len = u32::try_from(b.len())
                .map_err(|_| EngineError::Execution("spill blob exceeds 4 GiB".to_owned()))?;
            w.write_all(&[TAG_BLOB])
                .map_err(|e| io_err("blob tag", &e))?;
            w.write_all(&len.to_le_bytes())
                .map_err(|e| io_err("blob len", &e))?;
            w.write_all(b).map_err(|e| io_err("blob body", &e))?;
            Ok(5usize.saturating_add(b.len()))
        }
    }
}

/// Decodes a single [`Value`] from `r`, returning `(None, 0)` on clean EOF.
pub(crate) fn decode_value(r: &mut impl Read) -> Result<(Option<Value>, usize), EngineError> {
    let mut tag = [0u8; 1];
    match r.read(&mut tag) {
        Ok(0) => return Ok((None, 0)),
        Ok(_) => {}
        Err(e) => return Err(io_err("value tag", &e)),
    }
    match tag[0] {
        TAG_NULL => Ok((Some(Value::Null), 1)),
        TAG_INT => {
            let mut buf = [0u8; 8];
            r.read_exact(&mut buf).map_err(|e| io_err("int body", &e))?;
            Ok((Some(Value::Integer(i64::from_le_bytes(buf))), 9))
        }
        TAG_REAL => {
            let mut buf = [0u8; 8];
            r.read_exact(&mut buf)
                .map_err(|e| io_err("real body", &e))?;
            Ok((
                Some(Value::Real(f64::from_bits(u64::from_le_bytes(buf)))),
                9,
            ))
        }
        TAG_TEXT => {
            let len = read_u32_len(r, "text len")?;
            let mut buf = vec![0u8; len];
            r.read_exact(&mut buf)
                .map_err(|e| io_err("text body", &e))?;
            let text = String::from_utf8(buf)
                .map_err(|e| EngineError::Execution(format!("invalid UTF-8 in spill: {e}")))?;
            Ok((Some(Value::Text(text)), 5usize.saturating_add(len)))
        }
        TAG_BLOB => {
            let len = read_u32_len(r, "blob len")?;
            let mut buf = vec![0u8; len];
            r.read_exact(&mut buf)
                .map_err(|e| io_err("blob body", &e))?;
            Ok((Some(Value::Blob(buf)), 5usize.saturating_add(len)))
        }
        other => Err(EngineError::Execution(format!(
            "corrupt spill value tag: {other}"
        ))),
    }
}

/// Encodes a slice of [`Value`]s as a length-prefixed row record.
pub(crate) fn encode_row(w: &mut impl Write, row: &[Value]) -> Result<usize, EngineError> {
    let count = u32::try_from(row.len())
        .map_err(|_| EngineError::Execution("spill row arity exceeds u32::MAX".to_owned()))?;
    w.write_all(&count.to_le_bytes())
        .map_err(|e| io_err("row count", &e))?;
    let mut written = 4usize;
    for val in row {
        written = written.saturating_add(encode_value(w, val)?);
    }
    Ok(written)
}

/// Decodes a length-prefixed row record, returning `(None, 0)` at clean EOF.
pub(crate) fn decode_row(r: &mut impl Read) -> Result<(Option<Vec<Value>>, usize), EngineError> {
    let Some(count) = read_opt_u32_len(r)? else {
        return Ok((None, 0));
    };
    let mut read_bytes = 4usize;
    let mut row = Vec::with_capacity(count);
    for _ in 0..count {
        let (maybe_val, n) = decode_value(r)?;
        let val = maybe_val
            .ok_or_else(|| EngineError::Execution("unexpected EOF inside spill row".to_owned()))?;
        read_bytes = read_bytes.saturating_add(n);
        row.push(val);
    }
    Ok((Some(row), read_bytes))
}

/// Encodes a `(u64, &[Value])` keyed row record.
pub(crate) fn encode_keyed_row(
    w: &mut impl Write,
    key: u64,
    row: &[Value],
) -> Result<usize, EngineError> {
    w.write_all(&key.to_le_bytes())
        .map_err(|e| io_err("keyed row key", &e))?;
    let body = encode_row(w, row)?;
    Ok(8usize.saturating_add(body))
}

/// Decodes a `(u64, Vec<Value>)` keyed row record, returning `(None, 0)` at clean EOF.
#[allow(clippy::type_complexity)]
pub(crate) fn decode_keyed_row(
    r: &mut impl Read,
) -> Result<(Option<(u64, Vec<Value>)>, usize), EngineError> {
    let mut first = [0u8; 1];
    match r.read(&mut first) {
        Ok(0) => return Ok((None, 0)),
        Ok(_) => {}
        Err(e) => return Err(io_err("keyed row prefix", &e)),
    }
    let mut rest = [0u8; 7];
    r.read_exact(&mut rest)
        .map_err(|e| io_err("keyed row key tail", &e))?;
    let key_bytes = [
        first[0], rest[0], rest[1], rest[2], rest[3], rest[4], rest[5], rest[6],
    ];
    let key = u64::from_le_bytes(key_bytes);
    let (maybe_row, row_bytes) = decode_row(r)?;
    let row = maybe_row.ok_or_else(|| {
        EngineError::Execution("unexpected EOF inside keyed spill row".to_owned())
    })?;
    Ok((Some((key, row)), 8usize.saturating_add(row_bytes)))
}

#[inline]
fn fnv_mix_byte(h: &mut u64, b: u8) {
    *h ^= u64::from(b);
    *h = h.wrapping_mul(0x0100_0000_01b3);
}

#[inline]
fn fnv_mix_u64(h: &mut u64, v: u64) {
    for b in v.to_le_bytes() {
        fnv_mix_byte(h, b);
    }
}

/// Computes a deterministic 64-bit SQLite-compatible hash for `val`.
///
/// Guarantees that SQLite-equal values produce identical hashes:
/// - `Value::Integer(42)` and `Value::Real(42.0)` produce the same hash.
/// - `Value::Real(-0.0)` and `Value::Real(0.0)` and `Value::Integer(0)` produce the same hash.
/// - `Collation::Nocase` folds ASCII uppercase to lowercase.
/// - `Collation::Rtrim` trims trailing ASCII spaces (`0x20`).
#[must_use]
pub(crate) fn hash_sqlite_value(val: &Value, collation: Collation, seed: u64) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64 ^ seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    match val {
        Value::Null => fnv_mix_byte(&mut h, 0),
        Value::Integer(i) => {
            fnv_mix_byte(&mut h, 1);
            fnv_mix_u64(&mut h, i.cast_unsigned());
        }
        Value::Real(f) => {
            if f.is_finite()
                && f.fract() == 0.0
                && *f >= -9_223_372_036_854_775_808.0_f64
                && *f < 9_223_372_036_854_775_808.0_f64
            {
                #[allow(clippy::cast_possible_truncation)]
                let i = *f as i64;
                fnv_mix_byte(&mut h, 1);
                fnv_mix_u64(&mut h, i.cast_unsigned());
            } else if f.is_nan() {
                fnv_mix_byte(&mut h, 0);
            } else {
                fnv_mix_byte(&mut h, 2);
                let bits = if *f == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    f.to_bits()
                };
                fnv_mix_u64(&mut h, bits);
            }
        }
        Value::Text(s) => {
            fnv_mix_byte(&mut h, 3);
            let bytes = match collation {
                Collation::Custom(_) => &[][..],
                Collation::Binary | Collation::NoCase => s.as_bytes(),
                Collation::Rtrim => s.trim_end_matches(' ').as_bytes(),
            };
            fnv_mix_u64(&mut h, bytes.len() as u64);
            for &b in bytes {
                let normalized = if matches!(collation, Collation::NoCase) {
                    b.to_ascii_lowercase()
                } else {
                    b
                };
                fnv_mix_byte(&mut h, normalized);
            }
        }
        Value::Blob(b) => {
            fnv_mix_byte(&mut h, 4);
            fnv_mix_u64(&mut h, b.len() as u64);
            for &byte in b {
                fnv_mix_byte(&mut h, byte);
            }
        }
    }
    // Final Murmur3/SplitMix64 avalanche so high/low bits are well-distributed for partition modulo.
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// Computes a deterministic 64-bit SQLite-compatible hash for a composite key slice.
#[must_use]
pub(crate) fn hash_sqlite_key(keys: &[Value], collations: &[Collation], seed: u64) -> u64 {
    let mut acc = 0x517c_c1b7_2722_0a95_u64 ^ seed;
    for (idx, val) in keys.iter().enumerate() {
        let col = collations.get(idx).copied().unwrap_or(Collation::Binary);
        let vh = hash_sqlite_value(val, col, seed.wrapping_add(idx as u64));
        acc = acc.rotate_left(13) ^ vh;
        acc = acc.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    acc ^ (acc >> 33)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_codec_round_trips_all_value_variants() {
        let rows = [
            vec![
                Value::Null,
                Value::Integer(0),
                Value::Integer(i64::MIN),
                Value::Integer(i64::MAX),
                Value::Real(-0.0),
                Value::Real(std::f64::consts::PI),
                Value::Real(f64::from_bits(0x0000_0000_0000_0001)),
                Value::Text(String::new()),
                Value::Text("hello € sqlite-rs".to_owned()),
                Value::Blob(Vec::new()),
                Value::Blob(vec![0, 1, 255, 42]),
            ],
            vec![Value::Blob(vec![0xAB; 8192])],
        ];

        let mut buf = Vec::new();
        for (idx, row) in rows.iter().enumerate() {
            encode_keyed_row(&mut buf, idx as u64, row).unwrap();
        }

        let mut cursor = std::io::Cursor::new(&buf);
        for (idx, expected) in rows.iter().enumerate() {
            let (decoded, _) = decode_keyed_row(&mut cursor).unwrap();
            let decoded = decoded.unwrap();
            assert_eq!(decoded.0, idx as u64);
            assert_eq!(&decoded.1, expected);
        }
        assert!(decode_keyed_row(&mut cursor).unwrap().0.is_none());
    }

    #[test]
    fn sqlite_hash_matches_numeric_equivalence_and_collations() {
        for seed in [0, 1, 42] {
            assert_eq!(
                hash_sqlite_value(&Value::Integer(42), Collation::Binary, seed),
                hash_sqlite_value(&Value::Real(42.0), Collation::Binary, seed)
            );
            assert_eq!(
                hash_sqlite_value(&Value::Integer(0), Collation::Binary, seed),
                hash_sqlite_value(&Value::Real(-0.0), Collation::Binary, seed)
            );
            assert_eq!(
                hash_sqlite_value(&Value::Text("AbC".to_owned()), Collation::NoCase, seed),
                hash_sqlite_value(&Value::Text("aBc".to_owned()), Collation::NoCase, seed)
            );
            assert_eq!(
                hash_sqlite_value(&Value::Text("abc   ".to_owned()), Collation::Rtrim, seed),
                hash_sqlite_value(&Value::Text("abc".to_owned()), Collation::Rtrim, seed)
            );
        }
    }

    #[test]
    fn temp_spill_file_cleans_up_on_normal_drop_and_unwind() {
        let dir = std::env::temp_dir().join(format!("sqlite_rs_spill_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = SpillConfig {
            work_mem_bytes: 16 * 1024,
            max_spill_bytes: None,
            temp_store: TempStore::File,
            is_memory_db: false,
            temp_dir: Some(dir.clone()),
        };
        let tracker = SpillTracker::new(&cfg);

        // Normal write -> rewind -> read -> drop
        let file = TempSpillFile::create("unit", tracker.clone()).unwrap();
        let path = file.path().to_path_buf();
        assert!(path.exists());
        let mut writer = file.into_writer().unwrap();
        writer
            .write_row(&[Value::Integer(7), Value::Text("spilled".to_owned())])
            .unwrap();
        let mut reader = writer.finish_and_rewind().unwrap();
        assert_eq!(
            reader.read_row().unwrap(),
            Some(vec![Value::Integer(7), Value::Text("spilled".to_owned())])
        );
        assert_eq!(reader.read_row().unwrap(), None);
        drop(reader);
        assert!(!path.exists(), "spill file should be deleted on drop");

        // Panic unwind cleanup
        let tracker_panic = tracker.clone();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let file = TempSpillFile::create("panic", tracker_panic).unwrap();
            let mut writer = file.into_writer().unwrap();
            writer.write_row(&[Value::Integer(1)]).unwrap();
            panic!("simulated panic during spill");
        }));
        assert!(res.is_err());
        let remaining: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        assert!(remaining.is_empty(), "leaked spill files: {remaining:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn spill_limit_enforced() {
        let cfg = SpillConfig {
            work_mem_bytes: 16 * 1024,
            max_spill_bytes: Some(16),
            temp_store: TempStore::File,
            is_memory_db: false,
            temp_dir: None,
        };
        let tracker = SpillTracker::new(&cfg);
        let file = TempSpillFile::create("limit", tracker).unwrap();
        let mut writer = file.into_writer().unwrap();
        let err = writer
            .write_row(&[Value::Text("0123456789abcdef0123456789".to_owned())])
            .unwrap_err();
        assert!(matches!(err, EngineError::Execution(_)));
    }
}
