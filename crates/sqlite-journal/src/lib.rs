//! SQLite-compatible rollback journal and WAL binary format, storage, and crash recovery.
#![forbid(unsafe_code)]

mod error;
mod group;
pub use group::SuperJournal;
mod header;
mod journal;
mod record;
mod recovery;
pub mod wal;

pub use error::JournalError;
pub use header::{
    DEFAULT_SECTOR_SIZE, JOURNAL_MAGIC, JournalHeader, decode_journal_header,
    encode_journal_header, encode_super_journal_trailer, is_valid_super_journal_name,
    read_super_journal_trailer,
};
pub use journal::{FileJournalStore, JournalStore, MemoryJournalStore, journal_path_for};
pub use record::{
    JournalRecord, decode_journal_record, encode_journal_record, encode_journal_record_into,
    pager_checksum,
};
pub use recovery::{RecoveryReport, recover_hot_journal};
pub use wal::{
    ChecksumEndian, FileWalStore, MemoryWalStore, WAL_FORMAT_VERSION, WAL_FRAME_HEADER_SIZE,
    WAL_HEADER_SIZE, WAL_MAGIC_BE, WAL_MAGIC_LE, WalChecksum, WalError, WalFrameHeader,
    WalGeneration, WalHeader, WalHeaderProbe, WalIndex, WalRecoveryOutcome, WalRecoveryReport,
    WalRecoveryStopReason, WalStore, decode_wal_header, encode_wal_frame_into, recover_wal,
    recover_wal_incremental, wal_checksum_bytes, wal_frame_byte_offset, wal_path_for,
};

mod vfs;
pub use vfs::VfsLog;
