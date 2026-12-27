//! Fundamental SQLite-compatible value and storage types.
//!
//! [`Value`] and [`ValueRef`] are exhaustive. Error enums and [`AutoVacuumMode`]
//! can gain variants, so callers should include a wildcard arm.
#![forbid(unsafe_code)]

mod btree;
mod database;
mod float_fmt;
mod record;
mod value;
#[cfg(feature = "write-profile")]
pub mod write_profile;

pub use btree::{
    AutoVacuumMode, BtreeError, BtreePage, BtreePageType, BtreePageView, BtreeScanMetrics,
    BtreeWorkspace, BtreeWritePlan, CursorWriteStats, IndexRangeBound, IndexWriteCursor,
    LeafPatchRecorder, LeafPointerShift, NoopPatchRecorder, PtrMapEntry, PtrMapType, RawIndexCell,
    RawTableLeafCell, RightmostLeafHint, ScanControl, StreamScanError, TableInteriorCell,
    TableLeafCell, TableScanEntry, TableWriteCursor, apply_index_delete, apply_index_delete_refs,
    apply_index_insert, apply_index_insert_refs, apply_table_delete, apply_table_insert,
    apply_table_update, collect_btree_pages, count_table_btree_with_metrics, decode_btree_page,
    decode_raw_index_cell, decode_raw_table_leaf_cell, decode_table_interior_cell,
    decode_table_leaf_cell, encode_index_record, index_local_payload_size, insert_table_leaf_cell,
    is_ptrmap_page, local_payload_size, lookup_table_row, lookup_table_row_with_metrics,
    max_table_rowid, plan_index_delete, plan_index_insert, plan_table_delete, plan_table_insert,
    plan_table_update, ptrmap_entry_offset, ptrmap_get, ptrmap_page_for, ptrmap_put,
    ptrmap_sync_page_children, ptrmap_usable_entries, relocate_page, run_auto_vacuum_pass,
    run_incremental_vacuum_step, scan_index_btree, scan_index_btree_with_metrics, scan_table_btree,
    scan_table_btree_with_metrics, seek_index_eq, seek_index_range, seek_index_range_with_metrics,
    validate_btree_page_layout, verify_ptrmap_integrity,
    visit_index_range_stream_resumable_with_metrics, visit_index_range_stream_with_metrics,
    visit_table_btree_range_stream, visit_table_btree_range_stream_dir, visit_table_btree_stream,
};
pub use database::{
    DatabaseError, DatabaseHeader, decode_database_header, decode_database_header_with_file_len,
    read_table, read_table_leaf_page,
};
pub use float_fmt::{format_sqlite_real, format_sqlite_real_generic};
pub use record::{
    BorrowedRecord, IndexSeekComparator, IndexSeekPos, RecordError, RecordScratch,
    append_record_into, append_record_refs_into, compare_index_records,
    compare_index_valuerefs_to_record, compare_index_valuerefs_to_record_prefix,
    compare_index_values_to_record, compare_index_values_to_record_prefix, decode_record,
    decode_value_ref, decode_varint, encode_record, encode_record_into, encode_record_refs_into,
    encode_varint, encode_varint_into, encoded_record_refs_size, encoded_record_size,
    read_single_column_ref, record_has_null_prefix, serial_type, serial_value_len, varint_len,
};

pub use value::{
    Affinity, Collation, CustomCollation, IndexColumnSpec, Value, ValueRef, compare_index_keys,
};

/// SQLite result/error code subset. Numeric values follow the public SQLite API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[repr(i32)]
pub enum ErrorCode {
    /// Successful result.
    Ok = 0,
    /// Generic SQL error.
    Error = 1,
    /// Internal logic error.
    Internal = 2,
    /// Access permission denied.
    Permission = 3,
    /// Callback requested abort.
    Abort = 4,
    /// Database file is busy.
    Busy = 5,
    /// Database file is locked.
    Locked = 6,
    /// Out of memory.
    NoMem = 7,
    /// Attempt to write a read-only database.
    ReadOnly = 8,
    /// Operation interrupted.
    Interrupt = 9,
    /// Disk I/O error.
    IoErr = 10,
    /// Database is corrupt.
    Corrupt = 11,
    /// Database is full.
    Full = 13,
    /// Cannot open database file.
    CantOpen = 14,
    /// SQL schema error.
    Schema = 17,
    /// Value or row is too large.
    TooBig = 18,
    /// Constraint violation.
    Constraint = 19,
    /// Datatype mismatch.
    Mismatch = 20,
    /// Library misuse.
    Misuse = 21,
    /// Authorization denied.
    Auth = 23,
    /// File opened that is not a database file.
    NotADb = 26,
    /// Unsupported feature.
    NotImplemented = 1001,
}

impl std::fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Ok => "SQLITE_OK",
            Self::Error => "SQLITE_ERROR",
            Self::Internal => "SQLITE_INTERNAL",
            Self::Permission => "SQLITE_PERM",
            Self::Abort => "SQLITE_ABORT",
            Self::Busy => "SQLITE_BUSY",
            Self::Locked => "SQLITE_LOCKED",
            Self::NoMem => "SQLITE_NOMEM",
            Self::ReadOnly => "SQLITE_READONLY",
            Self::Interrupt => "SQLITE_INTERRUPT",
            Self::IoErr => "SQLITE_IOERR",
            Self::Corrupt => "SQLITE_CORRUPT",
            Self::Full => "SQLITE_FULL",
            Self::CantOpen => "SQLITE_CANTOPEN",
            Self::Schema => "SQLITE_SCHEMA",
            Self::TooBig => "SQLITE_TOOBIG",
            Self::Constraint => "SQLITE_CONSTRAINT",
            Self::Mismatch => "SQLITE_MISMATCH",
            Self::Misuse => "SQLITE_MISUSE",
            Self::Auth => "SQLITE_AUTH",
            Self::NotADb => "SQLITE_NOTADB",
            Self::NotImplemented => "SQLITE_NOTIMPLEMENTED",
        };
        write!(f, "{name} ({})", *self as i32)
    }
}

impl std::error::Error for ErrorCode {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_error_codes_match_sqlite() {
        assert_eq!(ErrorCode::Ok as i32, 0);
        assert_eq!(ErrorCode::Busy as i32, 5);
        assert_eq!(ErrorCode::Corrupt as i32, 11);
        assert_eq!(ErrorCode::Constraint as i32, 19);
        assert_eq!(ErrorCode::Auth as i32, 23);
        assert_eq!(ErrorCode::NotADb as i32, 26);
        assert_eq!(ErrorCode::Auth.to_string(), "SQLITE_AUTH (23)");
        assert_eq!(ErrorCode::NotADb.to_string(), "SQLITE_NOTADB (26)");
        assert_eq!(
            ErrorCode::NotImplemented.to_string(),
            "SQLITE_NOTIMPLEMENTED (1001)"
        );
    }
}
