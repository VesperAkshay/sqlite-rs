//! Opt-in compile-time thread-local write-path profiling telemetry.
//!
//! Available only when compiled with `--features write-profile`; compiles out
//! completely to zero runtime overhead under default features.

use std::cell::RefCell;

/// Active B-tree mutation sub-context used to split undo/encode timings accurately
/// between table B-tree and secondary-index B-tree paths without double-counting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MutStageContext {
    /// Outside B-tree mutation or unspecified caller.
    #[default]
    Other,
    /// Currently executing a table B-tree mutation (`TableInsert`/`Update`/`Delete`).
    TableBtree,
    /// Currently executing a secondary-index B-tree mutation (`IndexInsert`/`Delete`).
    IndexBtree,
}

/// Thread-local phase timings (`_ns`) and counts collected during `--features write-profile`.
#[derive(Debug, Clone, Default)]
pub struct WriteProfileData {
    /// Total time spent inside `Database::prepare` / `TransactionSession::prepare`.
    pub prepare_ns: u128,
    /// Number of `prepare()` calls.
    pub prepare_calls: u64,
    /// Total time spent inside `PreparedStatement::bind*`.
    pub bind_ns: u128,
    /// Number of `bind*()` calls.
    pub bind_calls: u64,
    /// Total time spent inside `PreparedStatement::reset`.
    pub reset_ns: u128,
    /// Number of `reset()` calls.
    pub reset_calls: u64,
    /// Total time spent in SQL lex/parse (`parse_statements`).
    pub parse_ns: u128,
    /// Number of parsed batches.
    pub parse_calls: u64,
    /// Total time spent resolving/building/planning statements.
    pub plan_ns: u128,
    /// Number of planned statements.
    pub plan_calls: u64,
    /// Total time spent in row evaluation / affinity / rowid checks / index-entry prep.
    pub row_prep_ns: u128,
    /// Total time spent executing statements (`execute_prepared` / write stmt path).
    pub exec_stmt_ns: u128,
    /// Number of write statement executions.
    pub exec_stmt_calls: u64,

    /// Measured time inside `sqlite_types::record::append_record_into`.
    pub record_encode_ns: u128,
    /// Portion of `record_encode_ns` executed within table B-tree mutations.
    pub record_encode_table_ns: u128,
    /// Portion of `record_encode_ns` executed within index B-tree mutations.
    pub record_encode_index_ns: u128,
    /// Total calls to `append_record_into`.
    pub record_encode_calls: u64,
    /// Total bytes emitted by `append_record_into`.
    pub record_encode_bytes: u64,

    /// Current B-tree mutation context.
    pub mut_context: MutStageContext,
    /// Inclusive wall time of `apply_table_*` calls inside `Pager::execute_mutations_with_preimages`.
    pub table_btree_total_ns: u128,
    /// Number of table B-tree mutation ops.
    pub table_btree_calls: u64,
    /// Number of table leaf splits (`write_or_split_leaf` overflow path).
    pub table_splits: u64,
    /// Number of sequential table appends handled by the rightmost-leaf fast path.
    pub table_append_fast_hits: u64,
    /// Number of table inserts that fell back to root-to-leaf descent.
    pub table_append_fast_misses: u64,
    /// Number of right-biased sequential leaf splits (`balance_quick`).
    pub table_quick_splits: u64,
    /// Number of table `UPDATE` mutations applied via equal-length in-place overwrite.
    pub table_inplace_updates: u64,
    /// Number of table `DELETE` mutations applied via in-place sorted-freeblock deletion.
    pub table_inplace_deletes: u64,
    /// Number of secondary-index update pairs skipped on `UPDATE` (unchanged index columns).
    pub update_skipped_indexes: u64,
    /// Inclusive wall time of `apply_index_*` calls inside `Pager::execute_mutations_with_preimages`.
    pub index_btree_total_ns: u128,
    /// Number of index B-tree mutation ops.
    pub index_btree_calls: u64,
    /// Number of index leaf splits (`write_or_split_index_leaf` overflow path).
    pub index_splits: u64,
    /// Number of index cell comparisons performed during descent/search.
    pub index_compare_calls: u64,
    /// Number of full-record `decode_record` allocations during index mutations.
    pub index_decode_alloc_calls: u64,
    /// Number of temporary repack buffer / span-scratch allocations during index mutations.
    pub index_repack_allocs: u64,
    /// Total bytes copied during index leaf/interior defragmentation, repack, and splits.
    pub index_repack_bytes: u64,

    /// Measured time copying page buffers in `PagerBatchWorkspace::record_undo_if_needed`.
    pub undo_copy_ns: u128,
    /// Portion of `undo_copy_ns` inside table B-tree mutations.
    pub undo_in_table_ns: u128,
    /// Portion of `undo_copy_ns` inside index B-tree mutations.
    pub undo_in_index_ns: u128,
    /// Total page buffers copied by `record_undo_if_needed`.
    pub undo_copy_count: u64,
    /// Total bytes copied into undo snapshots (`undo_copy_count * page_size`).
    pub undo_bytes_copied: u64,
    /// Total compact byte-patch / shift undo records created for already-dirty pages.
    pub undo_patch_ops: u64,
    /// Total pre-image bytes saved into `undo_arena` for compact patch undo records.
    pub undo_patch_bytes: u64,
    /// Time spent finalizing/recycling undo buffers at end of `execute_mutations_with_preimages`.
    pub undo_recycle_ns: u128,

    /// Total time inside `WriteTransaction::commit_inner`.
    pub commit_total_ns: u128,
    /// Time acquiring `Pending` + `Exclusive` locks at commit start.
    pub commit_lock_ns: u128,
    /// Time writing rollback journal header + pre-images + `nRec` update.
    pub journal_write_ns: u128,
    /// Time in Phase 1 `journal.sync()`.
    pub journal_sync1_ns: u128,
    /// Time in Phase 2 `journal.sync()`.
    pub journal_sync2_ns: u128,
    /// Total bytes written to rollback journal across commits.
    pub journal_bytes_written: u64,
    /// Total rollback journal `sync()` calls.
    pub journal_sync_calls: u64,
    /// Number of `JournalStore::append` calls issued during commit pre-image logging.
    /// Counts store API calls (each calling `Write::write_all`), not guaranteed OS syscalls.
    pub journal_append_calls: u64,
    /// Time in `store.allocate_pages()` during flush.
    pub db_alloc_ns: u128,
    /// Time in dirty page flush (`write_page` / `write_contiguous_pages`).
    pub db_write_ns: u128,
    /// Number of `write_page` / `write_contiguous_pages` calls during commit flush.
    /// Counts store API calls (each calling `Write::write_all`), not guaranteed OS syscalls.
    pub commit_write_calls: u64,
    /// Number of dirty pages snapshotted in `flush_inner`.
    pub dirty_pages_total: u64,
    /// Number of contiguous ascending page runs written during `flush_inner`.
    pub commit_contiguous_runs: u64,
    /// Time in `store.sync()`.
    pub db_sync_ns: u128,
    /// Number of database `store.sync()` calls.
    pub db_sync_calls: u64,
    /// Time in Phase 4 `journal.remove()` + snapshot + `release_lock()`.
    pub journal_remove_unlock_ns: u128,

    /// Number of `seek_index_range` calls recorded.
    pub index_seek_calls: u64,
    /// Total index B-tree pages visited during `seek_index_range`.
    pub index_seek_pages_visited: u64,
    /// Number of binary-search / sequential record key comparisons during index seeks.
    pub index_seek_probes: u64,
    /// Number of full `Vec<Value>` records decoded for matching (`InRange`) index cells.
    pub index_seek_decoded_matching: u64,
    /// Number of full `Vec<Value>` records decoded for non-matching (`Before`/`After`) index cells.
    pub index_seek_decoded_non_matching: u64,
    /// Total payload bytes copied into heap `Vec<u8>` during index seeks.
    pub index_seek_payload_bytes_copied: u64,
    /// Total heap allocations performed for cell payload copies / overflow assembly during index seeks.
    pub index_seek_payload_allocs: u64,
    /// Number of overflow payload chains assembled during index seeks.
    pub index_seek_overflow_assemblies: u64,
}

thread_local! {
    static WRITE_PROFILE: RefCell<WriteProfileData> = RefCell::new(WriteProfileData::default());
}

/// Resets the thread-local write-profile counters and timers to zero.
pub fn reset_write_profile() {
    WRITE_PROFILE.with(|cell| {
        *cell.borrow_mut() = WriteProfileData::default();
    });
}

/// Returns a cloned snapshot of the current thread-local [`WriteProfileData`].
#[must_use]
pub fn snapshot_write_profile() -> WriteProfileData {
    WRITE_PROFILE.with(|cell| cell.borrow().clone())
}

/// Mutates the thread-local [`WriteProfileData`] inside `f`.
#[inline]
pub fn with_write_profile_mut(f: impl FnOnce(&mut WriteProfileData)) {
    WRITE_PROFILE.with(|cell| {
        f(&mut cell.borrow_mut());
    });
}

/// Records a `record_encode` call and attributes it to active [`MutStageContext`].
#[inline]
pub fn record_encode(ns: u128, bytes: u64) {
    with_write_profile_mut(|p| {
        p.record_encode_ns += ns;
        p.record_encode_calls += 1;
        p.record_encode_bytes += bytes;
        match p.mut_context {
            MutStageContext::TableBtree => p.record_encode_table_ns += ns,
            MutStageContext::IndexBtree => p.record_encode_index_ns += ns,
            MutStageContext::Other => {}
        }
    });
}

/// Records an actual `record_undo_if_needed` copy and attributes it to active [`MutStageContext`].
#[inline]
pub fn record_undo_copy(ns: u128, bytes: u64) {
    with_write_profile_mut(|p| {
        p.undo_copy_ns += ns;
        p.undo_copy_count += 1;
        p.undo_bytes_copied += bytes;
        match p.mut_context {
            MutStageContext::TableBtree => p.undo_in_table_ns += ns,
            MutStageContext::IndexBtree => p.undo_in_index_ns += ns,
            MutStageContext::Other => {}
        }
    });
}

/// Records a compact `PatchRanges` intra-statement undo entry on an already-dirty page.
#[inline]
pub fn record_undo_patch(bytes: u64) {
    with_write_profile_mut(|p| {
        p.undo_patch_ops += 1;
        p.undo_patch_bytes += bytes;
    });
}
