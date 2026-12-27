//! Top-level SQL execution engine integrating parser, catalog, planners, and transactions.

use std::cell::Cell;
use std::collections::{BTreeSet, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use sqlite_journal::{JournalStore, MemoryJournalStore};
use sqlite_pager::{
    BtreeMutation, BtreeScanMetrics, CacheStats, CursorWriteStats, DirtyPageSpillStats, Pager,
    PagerStreamError,
};
use sqlite_storage::{
    LockableStore, MemoryPageStore, PageId, PageSize, PageStore, WritablePageStore,
};
use sqlite_types::{
    Affinity, Collation, IndexColumnSpec, IndexRangeBound, RecordScratch, ScanControl,
    TableLeafCell, Value, decode_record,
};

use crate::execution::aggregate::{
    SqliteGroupKey, StreamingAggregator, compare_sort_keys, compute_aggregate_needed_cols,
    deduplicate_rows, deduplicate_rows_ordered, eval_aggregate_with_sq,
    resolve_order_by_collations,
};
use crate::execution::expression::{
    AggregateBinding, CompiledFilter, LazyIndexRow, LazyTableRow, OuterFrame, SubqueryDriver,
    SubqueryEnv, check_constraint_passes, collect_expr_required_cols, eval_bound_expr_ref,
    eval_bound_expr_ref_with_sq, eval_bound_expr_with_params, eval_bound_expr_with_sq,
    eval_expr_with_params, is_truthy, is_truthy_ref, max_record_cols_needed,
    resolve_bound_column_index, with_session_counters,
};
use crate::execution::pragma::{
    busy_timeout_query_result, execute_read_pragma, execute_write_pragma, is_mutating_pragma,
    journal_mode_query_result, parse_busy_timeout_arg, parse_journal_mode_name,
    parse_synchronous_mode_arg, parse_wal_autocheckpoint_arg, parse_wal_checkpoint_mode_arg,
    validate_pragma_schema, wal_autocheckpoint_query_result, wal_checkpoint_query_result,
};
use crate::execution::prepared::{
    CompiledPreparedPlan, Params, PlanSchemaStamp, PreparedStatement, Row,
    validate_preparable_statement,
};
use crate::execution::scan::{
    materialize_row, materialize_row_owned, populate_generated_columns, strip_virtual_columns,
};
use crate::execution::{
    ConstraintKind, EngineError, ExecutionResult, ExecutionStats, QueryResult, stream,
};
use crate::planner::{
    DeletePlan, DmlAccessPlan, HashJoinKey, InsertPlanCache, PhysicalCte, PhysicalInsertPlan,
    PhysicalInsertSource, PhysicalOperator, PhysicalPlan, PhysicalPlanner, PhysicalSubquery,
    PlanBuilder, PlannedInsertSource, PlannedUpsertAction, ProjectedColumn, RangeBoundExpr,
    ResolvedInsertTarget, TxControlOp, UpdatePlan, UpsertConflictTarget, explain_physical_plan,
    validate_insert_values,
};
use crate::schema::table::apply_value_affinity;
use crate::schema::{BoundColumn, Catalog, DatabaseStats, IndexSchema, SchemaError, TableSchema};
use crate::sql::{
    CompoundOp, ConflictAction, Expr, InsertSource, JoinType, Literal, OrderByItem, QueryExpr,
    Statement, parse_statement_for_prepare, parse_statements,
};
use crate::transaction::{ReadTransaction, TransactionManager, WriteTransaction};

mod bound_insert;
mod bound_point;
mod bound_write;
pub(crate) use bound_point::BoundPoint;
pub use bound_point::RowRef;
pub(crate) use bound_write::BoundWrite;
#[path = "../../backup.rs"]
pub mod backup;
#[path = "../../blob.rs"]
pub mod blob;
mod database;
#[path = "../../udf.rs"]
pub mod udf;
pub(crate) use bound_insert::BoundInsert;
mod attached;
mod ddl;
mod dml;
mod execute;
mod fast_paths_agg;
mod fast_paths_scan;
mod fk;
mod query;
mod query_eval;
mod reader;
mod rows;
mod session;
mod trigger;
mod upsert;
pub(crate) mod view_trigger;

pub(crate) use trigger::{
    in_trigger_body as trigger_in_body, record_raise as trigger_record_raise,
};

pub use database::{Database, OpenOptions};
pub use rows::{MappedRows, ReadSession, Rows};
pub use session::{DeferredSession, Savepoint, TransactionSession};

use database::ActiveDeferredTx;
use ddl::execute_in_tx_ref;
pub(in crate::execution) use dml::eval_index_seek_bounds;
#[allow(unused_imports)]
use dml::{
    EvalIndexSeekBounds, PendingUpdate, RowidBoundEval, allocate_auto_rowid,
    build_index_entry_for_row, build_update_ops, coerce_column_value, collect_dml_index_seek_rows,
    collect_dml_range_rows, collect_dml_target_rows, eval_returning_row, eval_rowid_bound,
    execute_delete, execute_insert_direct, execute_insert_rows, execute_insert_with_ops,
    execute_update, finalize_and_validate_insert_row, finalize_generated_for_row,
    next_positive_candidate_rowid, next_splitmix64, push_insert_row_ops, resolve_insert_rowid,
    row_matches_partial_index, try_execute_cached_insert, validate_check_constraints,
    validate_not_null, values_structurally_equal,
};
pub(in crate::execution) use fast_paths_agg::{JoinScratch, probe_index_nested_loop_row};
#[allow(unused_imports)]
use fast_paths_agg::{
    collect_cols_with_aliases, eval_streaming_aggregate, eval_streaming_index_join_aggregate,
    eval_streaming_projection, eval_streaming_sort,
};
pub(in crate::execution) use fast_paths_scan::{
    RowidScanBounds, eval_in_probe_keys, eval_rowid_scan_bounds, rowid_matches_extra_bounds,
};
#[allow(unused_imports)]
use fast_paths_scan::{
    eval_rowid_scan, eval_streaming_index_aggregate, eval_streaming_index_projection,
    eval_streaming_rowid_projection, expr_has_column_ref, is_plain_count_all,
    max_index_cols_needed, parse_filtered_record, stream_index_scan_with_in_list,
    unwrap_index_scan_with_filter, unwrap_rowid_scan_with_filter, unwrap_table_scan_with_filter,
};
pub(in crate::execution) use query::eval_physical_query_with_ctx;
#[allow(unused_imports)]
use query::{
    apply_compound_set_op, eval_cte_rows, eval_limit_operator, eval_physical_query,
    is_row_streamable_for_limit, operator_output_columns, slice_rows, sort_compound_rows,
};
pub(in crate::execution) use query_eval::{
    HashBuildEntry, eval_limit_window, hash_join_keys, keys_equal_collated, materialize_index_entry,
};
#[allow(unused_imports)]
use query_eval::{
    apply_limit, eval_index_nested_loop_join, eval_index_range_scan, eval_projection_with_ctx,
    eval_row_stream, eval_row_stream_with_ctx, eval_sort_with_ctx,
    for_each_index_nested_loop_match,
};
pub(in crate::execution) use reader::{ExecutorSubqueryContext, IndexSeekRequest, QueryReader};
#[allow(unused_imports)]
use reader::{
    MAX_RECURSIVE_CTE_ITERATIONS, MAX_RECURSIVE_CTE_ROWS, StreamIndexVisitor, StreamRowVisitor,
    accumulate_btree_metrics, map_stream_err, run_query_with_metrics,
};
#[allow(unused_imports)]
use rows::{
    RowsReader, collect_exactly_one_row, collect_optional_row, ensure_compiled_parts,
    ensure_compiled_plan, execute_read_pragma_in_rtx, is_returning_dml_stmt, open_rows_from_plan,
    validate_query_statement,
};
use session::{
    ActiveSavepoint, execute_in_deferred_tx, push_savepoint_on_tx, release_savepoint_on_tx,
    rollback_to_savepoint_on_tx, upgrade_deferred_to_write,
};
use upsert::execute_upsert_rows;

pub(super) const DEFAULT_CACHE_CAPACITY: usize = 64;
pub(super) static NEXT_DATABASE_ID: AtomicU64 = AtomicU64::new(1);

pub(super) struct SchemaState {
    pub(super) catalog: Catalog,
    pub(super) stats: DatabaseStats,
    pub(super) loaded_schema_cookie: Option<[u8; 4]>,
    pub(super) catalog_generation: u64,
}

impl SchemaState {
    pub(super) fn new(
        catalog: Catalog,
        stats: DatabaseStats,
        loaded_schema_cookie: Option<[u8; 4]>,
    ) -> Self {
        Self {
            catalog,
            stats,
            loaded_schema_cookie,
            catalog_generation: 1,
        }
    }

    pub(super) const fn stamp(&self) -> PlanSchemaStamp {
        PlanSchemaStamp {
            schema_cookie: self.loaded_schema_cookie,
            catalog_version: self.catalog.version(),
            catalog_generation: self.catalog_generation,
        }
    }

    pub(super) fn bump_generation(&mut self) {
        self.catalog_generation = self.catalog_generation.wrapping_add(1);
    }

    pub(super) fn refresh_from_pager<S: PageStore>(
        &mut self,
        pager: &Pager<S>,
        validation_cookie: Option<[u8; 4]>,
    ) -> Result<(), EngineError> {
        if validation_cookie != self.loaded_schema_cookie || self.loaded_schema_cookie.is_none() {
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| p.read_path.reloads += 1);
            self.catalog = Catalog::load_from_pager(pager)?;
            self.stats = self.catalog.load_stats_from_pager(pager)?;
            self.loaded_schema_cookie = validation_cookie;
            self.bump_generation();
        }
        Ok(())
    }

    pub(super) fn refresh_in_tx<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &WriteTransaction<'_, S, J>,
    ) -> Result<(), EngineError> {
        let tx_cookie = tx.current_schema_cookie();
        if tx_cookie != self.loaded_schema_cookie || self.loaded_schema_cookie.is_none() {
            self.catalog = Catalog::load_in_tx(tx)?;
            self.stats = self.catalog.load_stats_in_tx(tx)?;
            self.loaded_schema_cookie = tx_cookie;
            self.bump_generation();
        }
        Ok(())
    }

    pub(super) fn reload<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx_manager: &mut TransactionManager<S, J>,
    ) -> Result<(), EngineError> {
        self.catalog = Catalog::load(tx_manager)?;
        self.stats = self.catalog.load_stats(tx_manager)?;
        self.loaded_schema_cookie = tx_manager.pager().current_schema_cookie();
        self.bump_generation();
        Ok(())
    }
}
