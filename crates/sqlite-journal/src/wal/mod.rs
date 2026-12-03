//! SQLite Format 3 Write-Ahead Log (`-wal`) binary format, cumulative checksums,
//! storage traits, safe in-process snapshot index, and crash recovery scanner.

mod checksum;
mod error;
mod format;
mod index;
mod recovery;
mod store;

pub use checksum::{ChecksumEndian, WAL_MAGIC_BE, WAL_MAGIC_LE, WalChecksum, wal_checksum_bytes};
pub use error::WalError;
pub(crate) use format::{HeaderInspection, inspect_wal_header, parse_raw_frame_header};
pub use format::{
    WAL_FORMAT_VERSION, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WalFrameHeader, WalHeader,
    decode_wal_header, encode_wal_frame_into, wal_frame_byte_offset,
};
pub use index::{WalGeneration, WalIndex};
pub use recovery::{
    WalRecoveryOutcome, WalRecoveryReport, WalRecoveryStopReason, recover_wal,
    recover_wal_incremental,
};
pub use store::{FileWalStore, MemoryWalStore, WalHeaderProbe, WalStore, wal_path_for};
