//! SQLite-compatible rollback journal encoding, persistence, and crash recovery.
#![forbid(unsafe_code)]

mod error;
mod header;
mod journal;
mod record;
mod recovery;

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
