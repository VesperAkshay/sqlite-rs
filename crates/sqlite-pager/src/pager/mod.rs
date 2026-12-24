//! Pager lifecycle, page acquisition/release, dirty tracking, and B-tree operations.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use sqlite_journal::{
    ChecksumEndian, WAL_FRAME_HEADER_SIZE, WalChecksum, WalError, WalGeneration, WalHeader,
    WalIndex, WalStore, encode_wal_frame_into,
};
use sqlite_storage::{PageId, PageSize, PageStore, StorageError, WritablePageStore};
use sqlite_types::{
    BtreeError, BtreeScanMetrics, BtreeWorkspace, CursorWriteStats, DatabaseHeader,
    IndexColumnSpec, IndexRangeBound, IndexWriteCursor, LeafPatchRecorder, LeafPointerShift,
    NoopPatchRecorder, RightmostLeafHint, ScanControl, StreamScanError, TableLeafCell,
    TableWriteCursor, Value, collect_btree_pages, count_table_btree_with_metrics,
    insert_table_leaf_cell, lookup_table_row_with_metrics, max_table_rowid, scan_index_btree,
    scan_table_btree_with_metrics, seek_index_eq, seek_index_range_with_metrics,
    visit_index_range_stream_resumable_with_metrics, visit_table_btree_range_stream_dir,
    visit_table_btree_stream,
};

use crate::cache::{BatchUndoOp, CacheKey, FrameSlot, PageCache, UndoByteRange};
use crate::{CacheStats, Page, PageMut, PagerError};

mod btree;
mod flush;
mod read;
mod spill;
#[cfg(test)]
mod tests;
mod types;
mod undo;
mod wal_commit;
mod write;

use read::{read_clean_source_with_overlay, resolve_clean_key_with_overlay};
pub use types::{
    BtreeMutation, CacheValidationOutcome, DatabaseVersionSnapshot, DirtyPageSpillStats,
    PagerStreamError, WalCommitOutcome, WalSyncMode,
};
use types::{CacheValidationState, StatementUndoLog, WalOverlay};
use undo::{
    PagerBatchWorkspace, append_freelist_pages_ws, apply_free_tree, restore_pager_batch_scratch,
};
use wal_commit::{mutation_root_page, patch_header_bytes};

pub(super) type DirtyPageBatch = Vec<(PageId, Vec<u8>)>;

/// Bounded page cache and page manager over a [`PageStore`].
#[derive(Debug)]
#[allow(clippy::struct_excessive_bools)]
pub struct Pager<S> {
    hooks: Option<std::sync::Arc<dyn sqlite_storage::PlatformHooks>>,
    pub(in crate::pager) store: S,
    pub(in crate::pager) cache: Arc<Mutex<PageCache>>,
    pub(in crate::pager) validation: types::CacheValidationState,
    pub(in crate::pager) wal_base_window: Option<([u8; 20], u64)>,
    pub(in crate::pager) wal_base_modified: Option<std::time::SystemTime>,
    pub(in crate::pager) wal_base_epoch: u64,
    pub(in crate::pager) wal_schema_cookie: Option<[u8; 4]>,
    pub(in crate::pager) change_counter_updated: bool,
    pub(in crate::pager) wal_overlay: Option<types::WalOverlay>,
    pub(in crate::pager) batch_undo_ops: Vec<BatchUndoOp>,
    pub(in crate::pager) batch_undo_ranges: Vec<UndoByteRange>,
    pub(in crate::pager) batch_undo_arena: Vec<u8>,
    pub(in crate::pager) batch_scratch: Vec<u8>,
    pub(in crate::pager) flush_run_buf: Vec<u8>,
    pub(in crate::pager) wal_frame_buf: Vec<u8>,
    pub(in crate::pager) rightmost_table_hints: Vec<(u32, RightmostLeafHint)>,
    pub(in crate::pager) table_write_cursors: Vec<(u32, TableWriteCursor)>,
    pub(in crate::pager) index_write_cursors: Vec<(u32, IndexWriteCursor)>,
    pub(in crate::pager) statement_undo: Option<types::StatementUndoLog>,
    pub(in crate::pager) savepoint_stack: Vec<types::StatementUndoLog>,
    pub(in crate::pager) spill_stats: DirtyPageSpillStats,
    pub(in crate::pager) has_unsynced_delete_spill: bool,
    pub(in crate::pager) spilled_pages_ever: HashSet<PageId>,
    pub(in crate::pager) spilled_wal_frames: HashMap<PageId, u32>,
    pub(in crate::pager) uncommitted_wal_header: Option<WalHeader>,
    pub(in crate::pager) uncommitted_wal_start_frame: Option<u32>,
    pub(in crate::pager) uncommitted_wal_next_frame: Option<u32>,
    pub(in crate::pager) uncommitted_wal_cksum: Option<WalChecksum>,
    pub(in crate::pager) uncommitted_wal_pages: Vec<PageId>,
    pub(in crate::pager) uncommitted_wal_wrote_header: bool,
    pub(in crate::pager) uncommitted_wal_need_reset_index: bool,
}
