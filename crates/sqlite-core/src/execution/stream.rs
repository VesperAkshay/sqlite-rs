//! Pull-based streaming query execution operators (`RowStream`).

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};

use sqlite_types::{IndexColumnSpec, IndexRangeBound, ScanControl, Value, decode_record};

use crate::planner::ProjectedColumn;
use crate::planner::physical::{HashJoinKey, PhysicalOperator};
use crate::schema::{BoundColumn, IndexSchema, TableSchema};
use crate::sql::{Expr, JoinType};

use super::EngineError;
use super::executor::{
    ExecutorSubqueryContext, HashBuildEntry, IndexSeekRequest, QueryReader, RowidScanBounds,
    eval_in_probe_keys, eval_index_seek_bounds, eval_limit_window, eval_physical_query_with_ctx,
    eval_rowid_scan_bounds, hash_join_keys, keys_equal_collated, materialize_index_entry,
    probe_index_nested_loop_row, rowid_matches_extra_bounds,
};
use super::expression::{
    OuterFrame, SubqueryEnv, apply_optional_value_affinity, comparison_side_affinities,
    eval_bound_expr_ref_with_sq, eval_bound_expr_with_sq, is_truthy, is_truthy_ref,
};
use super::scan::{materialize_row, materialize_row_owned};

const DEFAULT_BATCH_CAP: usize = 64;

/// Pull-based row stream over a physical query operator tree.
pub(crate) trait RowStream<R: QueryReader> {
    fn next_row(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError>;
    fn next_filtered(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
        filter: RowFilter<'_>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        filter.next_from(self, ctx)
    }
}

macro_rules! wrap_cow {
    (true, $val:expr) => {
        Cow::Owned($val.clone())
    };
    (false, $val:expr) => {
        Cow::Borrowed($val)
    };
}

macro_rules! wrap_cow_slice {
    (true, $val:expr) => {
        Cow::Owned($val.to_vec())
    };
    (false, $val:expr) => {
        Cow::Borrowed($val.as_slice())
    };
}

macro_rules! outer_slice {
    (true, $outer:expr) => {
        &[]
    };
    (false, $outer:expr) => {
        $outer
    };
}

macro_rules! build_stream_body {
    ($owned:tt, $op:expr, $ctx:expr, $outer:expr, $batch_hint:expr, $recurse:ident) => {{
        let batch_cap = $batch_hint.clamp(1, DEFAULT_BATCH_CAP);
        match $op {
            PhysicalOperator::ConstantRow => Ok(Box::new(SliceStream {
                rows: vec![Vec::new()].into_iter(),
            })),
            PhysicalOperator::TableScan { schema } => Ok(Box::new(TableScanStream {
                schema: wrap_cow!($owned, schema),
                next_lower: None,
                buf: VecDeque::new(),
                exhausted: false,
                batch_cap,
            })),
            PhysicalOperator::RowidScan {
                schema,
                eq_expr,
                range_lower,
                range_upper,
                reverse,
            } => {
                let bounds = eval_rowid_scan_bounds(
                    schema,
                    eq_expr.as_ref(),
                    range_lower.as_ref(),
                    range_upper.as_ref(),
                    $outer,
                    $ctx.params,
                )?;
                let state = match bounds {
                    RowidScanBounds::Empty => RowidStreamState::Exhausted,
                    RowidScanBounds::Point(rowid) => RowidStreamState::Point(Some(rowid)),
                    RowidScanBounds::Range {
                        lower,
                        upper,
                        extra_lower,
                        extra_upper,
                    } => RowidStreamState::Range {
                        next_lower: lower,
                        next_upper: upper,
                        extra_lower,
                        extra_upper,
                        reverse: *reverse,
                        exhausted: false,
                    },
                };
                Ok(Box::new(RowidScanStream {
                    schema: wrap_cow!($owned, schema),
                    state,
                    buf: VecDeque::new(),
                    batch_cap,
                }))
            }
            PhysicalOperator::IndexRangeScan {
                schema,
                index,
                eq_prefix,
                range_lower,
                range_upper,
                in_list,
                reverse,
                covering,
            } => {
                let Some(bounds) = eval_index_seek_bounds(
                    schema,
                    index,
                    eq_prefix,
                    range_lower.as_ref(),
                    range_upper.as_ref(),
                    $outer,
                    $ctx.params,
                )?
                else {
                    return Ok(Box::new(SliceStream {
                        rows: Vec::new().into_iter(),
                    }));
                };
                let in_list_state = if let Some(list) = in_list {
                    let keys = eval_in_probe_keys(
                        schema,
                        index,
                        bounds.eq_vals.len(),
                        list,
                        *reverse,
                        $outer,
                        $ctx.params,
                    )?;
                    if keys.is_empty() {
                        return Ok(Box::new(SliceStream {
                            rows: Vec::new().into_iter(),
                        }));
                    }
                    Some((keys, 0))
                } else {
                    None
                };
                Ok(Box::new(IndexRangeScanStream {
                    schema: wrap_cow!($owned, schema),
                    index: wrap_cow!($owned, index),
                    specs: index.specs(),
                    eq_prefix: bounds.eq_vals,
                    range_lower: bounds.lower_bound,
                    range_upper: bounds.upper_bound,
                    in_list: in_list_state,
                    reverse: *reverse,
                    covering: *covering,
                    resume_key: None,
                    buf: VecDeque::new(),
                    exhausted: false,
                    batch_cap,
                }))
            }
            PhysicalOperator::Filter {
                input,
                row_columns,
                predicate,
            } => {
                let child = $recurse(input, $ctx, $outer, batch_cap)?;
                Ok(Box::new(FilterStream {
                    input: child,
                    row_columns: wrap_cow_slice!($owned, row_columns),
                    predicate: wrap_cow!($owned, predicate),
                    outer: outer_slice!($owned, $outer),
                }))
            }
            PhysicalOperator::Projection {
                input,
                row_columns,
                columns,
            } => {
                let child = $recurse(input, $ctx, $outer, batch_cap)?;
                Ok(Box::new(ProjectionStream {
                    input: child,
                    row_columns: wrap_cow_slice!($owned, row_columns),
                    columns: wrap_cow_slice!($owned, columns),
                    outer: outer_slice!($owned, $outer),
                }))
            }
            PhysicalOperator::Limit {
                input,
                limit,
                offset,
            } => {
                let (skip_u, remaining) = eval_limit_window(limit, offset.as_ref(), $ctx.params)?;
                if remaining == Some(0) {
                    return Ok(Box::new(SliceStream {
                        rows: Vec::new().into_iter(),
                    }));
                }
                let child_hint = remaining.map_or(batch_cap, |rem| {
                    skip_u.saturating_add(rem).clamp(1, DEFAULT_BATCH_CAP)
                });
                let child = $recurse(input, $ctx, $outer, child_hint)?;
                Ok(Box::new(LimitStream {
                    input: child,
                    skip: skip_u,
                    remaining,
                }))
            }
            PhysicalOperator::NestedLoopJoin {
                left,
                right,
                join_type,
                left_columns,
                right_columns,
                on,
            } => {
                let left_stream = $recurse(left, $ctx, $outer, batch_cap)?;
                let (function, right_stream) = if let PhysicalOperator::Rows(src) = right.as_ref()
                    && !join_type.preserves_right()
                {
                    (Some(src.clone()), None)
                } else {
                    (
                        None,
                        Some($recurse(right, $ctx, $outer, DEFAULT_BATCH_CAP)?),
                    )
                };
                let mut joined_cols = left_columns.clone();
                joined_cols.extend(right_columns.iter().cloned());
                Ok(Box::new(NestedLoopJoinStream {
                    left: left_stream,
                    right_stream,
                    function,
                    cursor: None,
                    right_rows: Vec::new(),
                    right_matches: RightMatches::default(),
                    join_type: *join_type,
                    right_col_count: right_columns.len(),
                    joined_cols,
                    on: on.as_ref().map(|e| wrap_cow!($owned, e)),
                    outer: outer_slice!($owned, $outer),
                    current_left: None,
                    right_idx: 0,
                    matched: false,
                }))
            }
            PhysicalOperator::IndexNestedLoopJoin {
                left,
                left_columns,
                right_schema,
                right_index,
                right_columns,
                join_type,
                lookup_keys,
                covering,
                residual_on,
                ..
            } => {
                let left_stream = $recurse(left, $ctx, $outer, batch_cap)?;
                let mut joined_cols = left_columns.clone();
                joined_cols.extend(right_columns.iter().cloned());
                Ok(Box::new(IndexNestedLoopJoinStream {
                    scratch: Default::default(),
                    specs: right_index.as_ref().map(IndexSchema::specs),
                    left: left_stream,
                    left_columns: wrap_cow_slice!($owned, left_columns),
                    right_schema: wrap_cow!($owned, right_schema),
                    right_index: right_index.as_ref().map(|idx| wrap_cow!($owned, idx)),
                    right_col_count: right_columns.len(),
                    joined_cols,
                    join_type: *join_type,
                    lookup_keys: wrap_cow_slice!($owned, lookup_keys),
                    covering: *covering,
                    residual_on: residual_on.as_ref().map(|e| wrap_cow!($owned, e)),
                    outer: outer_slice!($owned, $outer),
                    buf: VecDeque::new(),
                    exhausted: false,
                }))
            }
            PhysicalOperator::HashJoin {
                left,
                right,
                join_type,
                left_columns,
                right_columns,
                hash_keys,
                residual_on,
                build_on_left,
            } => {
                let build_left = *build_on_left && *join_type == JoinType::Inner;
                let (build_op, probe_op) = if build_left {
                    (left.as_ref(), right.as_ref())
                } else {
                    (right.as_ref(), left.as_ref())
                };
                let build_stream = $recurse(build_op, $ctx, $outer, DEFAULT_BATCH_CAP)?;
                let probe_stream = $recurse(probe_op, $ctx, $outer, batch_cap)?;
                let mut joined_cols = left_columns.clone();
                joined_cols.extend(right_columns.iter().cloned());
                let side_affs = hash_keys
                    .iter()
                    .map(|hk| comparison_side_affinities(hk.left_affinity, hk.right_affinity))
                    .collect();
                Ok(Box::new(HashJoinStream {
                    build_stream: Some(build_stream),
                    probe_stream,
                    join_type: *join_type,
                    build_on_left: build_left,
                    left_columns: wrap_cow_slice!($owned, left_columns),
                    right_columns: wrap_cow_slice!($owned, right_columns),
                    joined_cols,
                    hash_keys: wrap_cow_slice!($owned, hash_keys),
                    side_affs,
                    residual_on: residual_on.as_ref().map(|e| wrap_cow!($owned, e)),
                    outer: outer_slice!($owned, $outer),
                    build_rows: Vec::new(),
                    right_matches: RightMatches::default(),
                    heads: HashMap::new(),
                    entries: Vec::new(),
                    built: false,
                    current_probe: None,
                    probe_keys: Vec::with_capacity(hash_keys.len()),
                    next_entry_idx: None,
                    matched: false,
                    spilled_results: None,
                }))
            }
            PhysicalOperator::SubqueryScan { input, .. } => {
                $recurse(input, $ctx, $outer, batch_cap)
            }
            PhysicalOperator::Rows(src) => Ok(Box::new(FunctionStream(src.open(
                $ctx,
                &[],
                &[],
                $ctx.params,
            )?))),
            PhysicalOperator::CteScan { cte_name, .. } => {
                let rows = $ctx
                    .ctes
                    .iter()
                    .rev()
                    .find(|(name, _)| name.eq_ignore_ascii_case(cte_name))
                    .map(|(_, rows)| rows.clone())
                    .ok_or_else(|| EngineError::Execution(format!("unknown CTE '{cte_name}'")))?;
                Ok(Box::new(SliceStream {
                    rows: rows.into_iter(),
                }))
            }
            PhysicalOperator::SubqueryScope { input, subqueries } => {
                let prev_len = $ctx.subqueries.len();
                $ctx.subqueries.extend(subqueries.iter().cloned());
                $ctx.cache.resize($ctx.subqueries.len(), None);
                let res = eval_physical_query_with_ctx(input, $ctx, $outer);
                $ctx.subqueries.truncate(prev_len);
                $ctx.cache.truncate(prev_len);
                Ok(Box::new(SliceStream {
                    rows: res?.rows.into_iter(),
                }))
            }
            PhysicalOperator::WithCtes { .. }
            | PhysicalOperator::Compound { .. }
            | PhysicalOperator::Sort { .. }
            | PhysicalOperator::Aggregate { .. }
            | PhysicalOperator::Window { .. }
            | PhysicalOperator::Distinct { .. } => {
                let res = eval_physical_query_with_ctx($op, $ctx, $outer)?;
                Ok(Box::new(SliceStream {
                    rows: res.rows.into_iter(),
                }))
            }
        }
    }};
}

/// Builds a pull-based [`RowStream`] for `op`, propagating `batch_hint` (`1..=64`) down to leaf
/// scans so `LIMIT K` and `EXISTS`/scalar subqueries avoid over-fetching.
#[allow(clippy::too_many_lines)]
pub(crate) fn build_row_stream<'op, 'r, R: QueryReader + 'r>(
    op: &'op PhysicalOperator,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &'op [OuterFrame<'op>],
    batch_hint: usize,
) -> Result<Box<dyn RowStream<R> + 'r>, EngineError>
where
    'op: 'r,
{
    build_stream_body!(false, op, ctx, outer, batch_hint, build_row_stream)
}

/// Builds an owned `'r`-bounded [`RowStream`] for public `Rows<'r>` iterators without
/// self-referential borrows on `PhysicalOperator`.
#[allow(clippy::too_many_lines)]
pub(crate) fn build_owned_row_stream<'r, R: QueryReader + 'r>(
    op: &PhysicalOperator,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    batch_hint: usize,
) -> Result<Box<dyn RowStream<R> + 'r>, EngineError> {
    fn recurse<'r, R: QueryReader + 'r>(
        op: &PhysicalOperator,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
        _outer: &[OuterFrame<'_>],
        batch_hint: usize,
    ) -> Result<Box<dyn RowStream<R> + 'r>, EngineError> {
        build_owned_row_stream(op, ctx, batch_hint)
    }
    let empty_outer: &[OuterFrame<'_>] = &[];
    build_stream_body!(true, op, ctx, empty_outer, batch_hint, recurse)
}

pub(crate) fn build_slice_row_stream<'r, R: QueryReader + 'r>(
    rows: Vec<Vec<Value>>,
) -> Box<dyn RowStream<R> + 'r> {
    Box::new(SliceStream {
        rows: rows.into_iter(),
    })
}

struct SliceStream {
    rows: std::vec::IntoIter<Vec<Value>>,
}

impl<R: QueryReader> RowStream<R> for SliceStream {
    fn next_row(
        &mut self,
        _ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        Ok(self.rows.next())
    }
}

struct TableScanStream<'op> {
    schema: Cow<'op, TableSchema>,
    next_lower: Option<i64>,
    buf: VecDeque<Vec<Value>>,
    exhausted: bool,
    batch_cap: usize,
}

impl<R: QueryReader> RowStream<R> for TableScanStream<'_> {
    fn next_row(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        if let Some(row) = self.buf.pop_front() {
            return Ok(Some(row));
        }
        if self.exhausted {
            return Ok(None);
        }

        let schema = self.schema.as_ref();
        if let Some(layout) = schema.without_rowid_layout() {
            let specs = layout.index_specs();
            let entries = ctx.reader.seek_index_range_with_metrics(
                super::executor::IndexSeekRequest {
                    root_page: schema.root_page,
                    specs: &specs,
                    eq_prefix: &[],
                    range_lower: None,
                    range_upper: None,
                    reverse: false,
                },
                ctx.stats,
            )?;
            self.exhausted = true;
            for entry in entries {
                self.buf
                    .push_back(crate::schema::without_rowid::decode_without_rowid_record(
                        schema, &entry,
                    )?);
            }
            return Ok(self.buf.pop_front());
        }
        let batch_cap = self.batch_cap;
        let mut last_rowid: Option<i64> = None;
        let mut stopped_early = false;
        let mut decoded_values = 0_u64;
        let mut owned_allocs = 0_u64;
        let mut buf = VecDeque::with_capacity(batch_cap);

        let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
            last_rowid = Some(rowid);
            let decoded = decode_record(payload)
                .map_err(|err| EngineError::Execution(format!("corrupt record: {err}")))?;
            decoded_values =
                decoded_values.saturating_add(u64::try_from(decoded.len()).unwrap_or(u64::MAX));
            for v in &decoded {
                if matches!(v, Value::Text(_) | Value::Blob(_)) {
                    owned_allocs = owned_allocs.saturating_add(1);
                }
            }
            let row = materialize_row_owned(
                schema,
                sqlite_types::TableLeafCell {
                    rowid,
                    values: decoded,
                },
            );
            buf.push_back(row);
            if buf.len() >= batch_cap {
                stopped_early = true;
                Ok(ScanControl::Stop)
            } else {
                Ok(ScanControl::Continue)
            }
        };

        ctx.reader.visit_table_range_stream_with_metrics(
            schema.root_page,
            self.next_lower,
            None,
            false,
            ctx.stats,
            &mut on_row,
        )?;

        ctx.stats.rows_materialized = ctx
            .stats
            .rows_materialized
            .saturating_add(u64::try_from(buf.len()).unwrap_or(u64::MAX));
        ctx.stats.values_decoded = ctx.stats.values_decoded.saturating_add(decoded_values);
        ctx.stats.owned_values_allocated = ctx
            .stats
            .owned_values_allocated
            .saturating_add(owned_allocs);

        if stopped_early {
            self.next_lower = last_rowid.and_then(|id| id.checked_add(1));
            if self.next_lower.is_none() {
                self.exhausted = true;
            }
        } else {
            self.exhausted = true;
        }
        self.buf = buf;
        Ok(self.buf.pop_front())
    }
}

enum RowidStreamState {
    Exhausted,
    Point(Option<i64>),
    Range {
        next_lower: Option<i64>,
        next_upper: Option<i64>,
        extra_lower: Option<(Value, bool)>,
        extra_upper: Option<(Value, bool)>,
        reverse: bool,
        exhausted: bool,
    },
}

struct RowidScanStream<'op> {
    schema: Cow<'op, TableSchema>,
    state: RowidStreamState,
    buf: VecDeque<Vec<Value>>,
    batch_cap: usize,
}

impl<R: QueryReader> RowStream<R> for RowidScanStream<'_> {
    fn next_row(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        if let Some(row) = self.buf.pop_front() {
            return Ok(Some(row));
        }
        match &mut self.state {
            RowidStreamState::Exhausted => Ok(None),
            RowidStreamState::Point(slot) => {
                let Some(rowid) = slot.take() else {
                    self.state = RowidStreamState::Exhausted;
                    return Ok(None);
                };
                self.state = RowidStreamState::Exhausted;
                let row = ctx
                    .reader
                    .lookup_table_row_with_metrics(self.schema.root_page, rowid, ctx.stats)?
                    .map(|cell| materialize_row(&self.schema, &cell));
                Ok(row)
            }
            RowidStreamState::Range {
                next_lower,
                next_upper,
                extra_lower,
                extra_upper,
                reverse,
                exhausted,
            } => {
                if *exhausted {
                    return Ok(None);
                }
                let schema = self.schema.as_ref();
                let batch_cap = self.batch_cap;
                let ex_low = extra_lower.clone();
                let ex_high = extra_upper.clone();
                let rev = *reverse;
                let mut last_seen_rowid: Option<i64> = None;
                let mut stopped_early = false;
                let mut buf = VecDeque::with_capacity(batch_cap);

                let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
                    last_seen_rowid = Some(rowid);
                    if !rowid_matches_extra_bounds(rowid, ex_low.as_ref(), ex_high.as_ref()) {
                        return Ok(ScanControl::Continue);
                    }
                    let decoded = decode_record(payload)
                        .map_err(|err| EngineError::Execution(format!("corrupt record: {err}")))?;
                    let cell = sqlite_types::TableLeafCell {
                        rowid,
                        values: decoded,
                    };
                    buf.push_back(materialize_row(schema, &cell));
                    if buf.len() >= batch_cap {
                        stopped_early = true;
                        Ok(ScanControl::Stop)
                    } else {
                        Ok(ScanControl::Continue)
                    }
                };

                ctx.reader.visit_table_range_stream_with_metrics(
                    schema.root_page,
                    *next_lower,
                    *next_upper,
                    rev,
                    ctx.stats,
                    &mut on_row,
                )?;

                if stopped_early {
                    if rev {
                        *next_upper = last_seen_rowid.and_then(|id| id.checked_sub(1));
                        if next_upper.is_none() {
                            *exhausted = true;
                        }
                    } else {
                        *next_lower = last_seen_rowid.and_then(|id| id.checked_add(1));
                        if next_lower.is_none() {
                            *exhausted = true;
                        }
                    }
                } else {
                    *exhausted = true;
                }
                self.buf = buf;
                Ok(self.buf.pop_front())
            }
        }
    }
}

struct IndexRangeScanStream<'op> {
    schema: Cow<'op, TableSchema>,
    index: Cow<'op, IndexSchema>,
    specs: Vec<IndexColumnSpec>,
    eq_prefix: Vec<Value>,
    range_lower: Option<IndexRangeBound>,
    range_upper: Option<IndexRangeBound>,
    in_list: Option<(Vec<Value>, usize)>,
    reverse: bool,
    covering: bool,
    resume_key: Option<Vec<Value>>,
    buf: VecDeque<Vec<Value>>,
    exhausted: bool,
    batch_cap: usize,
}

impl<R: QueryReader> RowStream<R> for IndexRangeScanStream<'_> {
    fn next_row(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        loop {
            if let Some(row) = self.buf.pop_front() {
                return Ok(Some(row));
            }
            if self.exhausted {
                return Ok(None);
            }

            let mut eq_buf = self.eq_prefix.clone();
            let (range_lower, range_upper) = if let Some((keys, idx)) = &self.in_list {
                if *idx >= keys.len() {
                    self.exhausted = true;
                    return Ok(None);
                }
                eq_buf.push(keys[*idx].clone());
                (None, None)
            } else {
                (self.range_lower.as_ref(), self.range_upper.as_ref())
            };

            let batch_cap = self.batch_cap;
            let mut raw_entries: Vec<Vec<Value>> = Vec::with_capacity(batch_cap);
            let mut stopped_early = false;
            let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
                let entry = decode_record(payload).map_err(|err| {
                    EngineError::Execution(format!("corrupt index record: {err}"))
                })?;
                raw_entries.push(entry);
                if raw_entries.len() >= batch_cap {
                    stopped_early = true;
                    Ok(ScanControl::Stop)
                } else {
                    Ok(ScanControl::Continue)
                }
            };

            ctx.reader.visit_index_range_stream_resumable_with_metrics(
                IndexSeekRequest {
                    root_page: self.index.root_page,
                    specs: &self.specs,
                    eq_prefix: &eq_buf,
                    range_lower,
                    range_upper,
                    reverse: self.reverse,
                },
                self.resume_key.as_deref(),
                ctx.stats,
                &mut on_entry,
            )?;

            if stopped_early {
                self.resume_key = raw_entries.last().cloned();
            } else if let Some((keys, idx)) = &mut self.in_list {
                *idx += 1;
                self.resume_key = None;
                if *idx >= keys.len() {
                    self.exhausted = true;
                }
            } else {
                self.exhausted = true;
            }

            for entry in raw_entries {
                if let Some(row) = materialize_index_entry(
                    &self.schema,
                    &self.index,
                    &entry,
                    self.covering,
                    ctx.reader,
                    ctx.stats,
                )? {
                    self.buf.push_back(row);
                }
            }
        }
    }
}

struct FilterStream<'op, R: QueryReader> {
    input: Box<dyn RowStream<R> + 'op>,
    row_columns: Cow<'op, [BoundColumn]>,
    predicate: Cow<'op, Expr>,
    outer: &'op [OuterFrame<'op>],
}

impl<R: QueryReader> RowStream<R> for FilterStream<'_, R> {
    fn next_row(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        self.input.next_filtered(
            ctx,
            RowFilter {
                predicate: &self.predicate,
                columns: &self.row_columns,
                outer: self.outer,
            },
        )
    }
}

/// A filter directly above a stream can inspect a join candidate before copying it.
pub(crate) struct RowFilter<'a> {
    predicate: &'a Expr,
    columns: &'a [BoundColumn],
    outer: &'a [OuterFrame<'a>],
}
impl RowFilter<'_> {
    fn accepts<R: QueryReader>(
        &self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
        row: JoinedRow<'_>,
    ) -> Result<bool, EngineError> {
        let params = ctx.params;
        let sq = if ctx.has_active_scope(self.outer) {
            Some(SubqueryEnv {
                driver: ctx,
                outer: self.outer,
            })
        } else {
            None
        };
        let cond =
            eval_bound_expr_ref_with_sq(self.predicate, self.columns, &row, &[], &[], params, sq)?;
        Ok(is_truthy_ref(cond.as_ref()))
    }

    fn next_from<R: QueryReader>(
        &self,
        input: &mut (impl RowStream<R> + ?Sized),
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        while let Some(row) = input.next_row(ctx)? {
            if self.accepts(ctx, JoinedRow(&row, &[]))? {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}

struct ProjectionStream<'op, R: QueryReader> {
    input: Box<dyn RowStream<R> + 'op>,
    row_columns: Cow<'op, [BoundColumn]>,
    columns: Cow<'op, [ProjectedColumn]>,
    outer: &'op [OuterFrame<'op>],
}

impl<R: QueryReader> RowStream<R> for ProjectionStream<'_, R> {
    fn next_row(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        let Some(row) = self.input.next_row(ctx)? else {
            return Ok(None);
        };
        let mut out_row = Vec::with_capacity(self.columns.len());
        for col in self.columns.iter() {
            let params = ctx.params;
            let sq = if ctx.has_active_scope(self.outer) {
                Some(SubqueryEnv {
                    driver: ctx,
                    outer: self.outer,
                })
            } else {
                None
            };
            out_row.push(eval_bound_expr_with_sq(
                &col.expr,
                &self.row_columns,
                &row,
                &[],
                &[],
                params,
                sq,
            )?);
        }
        Ok(Some(out_row))
    }
}

struct LimitStream<'op, R: QueryReader> {
    input: Box<dyn RowStream<R> + 'op>,
    skip: usize,
    remaining: Option<usize>,
}

impl<R: QueryReader> RowStream<R> for LimitStream<'_, R> {
    fn next_row(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        if self.remaining == Some(0) {
            return Ok(None);
        }
        while self.skip > 0 {
            if self.input.next_row(ctx)?.is_none() {
                self.skip = 0;
                return Ok(None);
            }
            self.skip -= 1;
        }
        let Some(row) = self.input.next_row(ctx)? else {
            return Ok(None);
        };
        if let Some(rem) = &mut self.remaining {
            *rem = rem.saturating_sub(1);
        }
        Ok(Some(row))
    }
}

// Track each physical row, including duplicate and NULL keys. Mark a row only
// after the entire ON predicate succeeds, then drain unmatched rows once.
#[derive(Default)]
struct RightMatches {
    flags: Vec<bool>,
    cursor: usize,
}
impl RightMatches {
    fn record(&mut self, index: usize) {
        if let Some(flag) = self.flags.get_mut(index) {
            *flag = true;
        }
    }
    fn next(&mut self, rows: &mut [Vec<Value>], left_width: usize) -> Option<Vec<Value>> {
        while self.cursor < self.flags.len() {
            let idx = self.cursor;
            self.cursor += 1;
            if !self.flags[idx] {
                let mut row = vec![Value::Null; left_width];
                row.append(&mut rows[idx]);
                return Some(row);
            }
        }
        None
    }
}

struct FunctionStream(super::tvf::Cursor);
impl<R: QueryReader> RowStream<R> for FunctionStream {
    fn next_row(
        &mut self,
        _ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        self.0.next().transpose()
    }
}
struct NestedLoopJoinStream<'op, R: QueryReader> {
    function: Option<super::tvf::Source>,
    cursor: Option<super::tvf::Cursor>,
    left: Box<dyn RowStream<R> + 'op>,
    right_stream: Option<Box<dyn RowStream<R> + 'op>>,
    right_rows: Vec<Vec<Value>>,
    right_matches: RightMatches,
    join_type: JoinType,
    right_col_count: usize,
    joined_cols: Vec<BoundColumn>,
    on: Option<Cow<'op, Expr>>,
    outer: &'op [OuterFrame<'op>],
    current_left: Option<Vec<Value>>,
    right_idx: usize,
    matched: bool,
}

impl<R: QueryReader> RowStream<R> for NestedLoopJoinStream<'_, R> {
    fn next_row(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        if let Some(mut rstream) = self.right_stream.take() {
            while let Some(rrow) = rstream.next_row(ctx)? {
                self.right_rows.push(rrow);
                if self.join_type.preserves_right() {
                    self.right_matches.flags.push(false);
                }
            }
        }

        loop {
            if self.current_left.is_none() {
                let Some(lrow) = self.left.next_row(ctx)? else {
                    return Ok(self.right_matches.next(
                        &mut self.right_rows,
                        self.joined_cols.len() - self.right_col_count,
                    ));
                };
                if let Some(src) = &self.function {
                    self.cursor = Some(src.open(
                        ctx,
                        &self.joined_cols[..self.joined_cols.len() - self.right_col_count],
                        &lrow,
                        ctx.params,
                    )?);
                }
                self.current_left = Some(lrow);
                self.right_idx = 0;
                self.matched = false;
            }

            let lrow = self.current_left.as_ref().expect("current_left set above");
            let dynamic = if let Some(cursor) = &mut self.cursor {
                crate::runtime::tick()?;
                cursor.next().transpose()?
            } else {
                None
            };
            if let Some(rrow) = dynamic
                .as_ref()
                .or_else(|| self.right_rows.get(self.right_idx))
            {
                self.right_idx += 1;

                let mut combined = Vec::with_capacity(lrow.len() + rrow.len());
                combined.extend_from_slice(lrow);
                combined.extend_from_slice(rrow);

                let ok = match self.on.as_deref() {
                    Some(pred) => {
                        let params = ctx.params;
                        let sq = if ctx.has_active_scope(self.outer) {
                            Some(SubqueryEnv {
                                driver: ctx,
                                outer: self.outer,
                            })
                        } else {
                            None
                        };
                        is_truthy(&eval_bound_expr_with_sq(
                            pred,
                            &self.joined_cols,
                            &combined,
                            &[],
                            &[],
                            params,
                            sq,
                        )?)
                    }
                    None => true,
                };
                if ok {
                    self.right_matches.record(self.right_idx - 1);
                    self.matched = true;
                    return Ok(Some(combined));
                }
            } else {
                let emit_unmatched = self.join_type.preserves_left() && !self.matched;
                let finished_left = self.current_left.take();
                if emit_unmatched && let Some(mut lrow) = finished_left {
                    lrow.resize(lrow.len() + self.right_col_count, Value::Null);
                    return Ok(Some(lrow));
                }
            }
        }
    }
}

struct IndexNestedLoopJoinStream<'op, R: QueryReader> {
    scratch: super::executor::JoinScratch,
    specs: Option<Vec<IndexColumnSpec>>,
    left: Box<dyn RowStream<R> + 'op>,
    left_columns: Cow<'op, [BoundColumn]>,
    right_schema: Cow<'op, TableSchema>,
    right_index: Option<Cow<'op, IndexSchema>>,
    right_col_count: usize,
    joined_cols: Vec<BoundColumn>,
    join_type: JoinType,
    lookup_keys: Cow<'op, [(Expr, usize)]>,
    covering: bool,
    residual_on: Option<Cow<'op, Expr>>,
    outer: &'op [OuterFrame<'op>],
    buf: VecDeque<Vec<Value>>,
    exhausted: bool,
}

impl<R: QueryReader> RowStream<R> for IndexNestedLoopJoinStream<'_, R> {
    fn next_row(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        loop {
            if let Some(row) = self.buf.pop_front() {
                return Ok(Some(row));
            }
            if self.exhausted {
                return Ok(None);
            }
            let Some(lrow) = self.left.next_row(ctx)? else {
                self.exhausted = true;
                return Ok(None);
            };

            probe_index_nested_loop_row(
                &mut self.scratch,
                &lrow,
                &self.left_columns,
                &self.right_schema,
                self.right_index.as_deref(),
                self.specs.as_deref(),
                self.right_col_count,
                &self.joined_cols,
                self.join_type,
                &self.lookup_keys,
                self.covering,
                self.residual_on.as_deref(),
                ctx,
                self.outer,
                &mut |combined| {
                    self.buf.push_back(combined.to_vec());
                    Ok(())
                },
            )?;
        }
    }
}

struct HashJoinStream<'op, R: QueryReader> {
    build_stream: Option<Box<dyn RowStream<R> + 'op>>,
    probe_stream: Box<dyn RowStream<R> + 'op>,
    join_type: JoinType,
    build_on_left: bool,
    left_columns: Cow<'op, [BoundColumn]>,
    right_columns: Cow<'op, [BoundColumn]>,
    joined_cols: Vec<BoundColumn>,
    hash_keys: Cow<'op, [HashJoinKey]>,
    side_affs: Vec<(
        Option<sqlite_types::Affinity>,
        Option<sqlite_types::Affinity>,
    )>,
    residual_on: Option<Cow<'op, Expr>>,
    outer: &'op [OuterFrame<'op>],
    build_rows: Vec<Vec<Value>>,
    right_matches: RightMatches,
    heads: HashMap<u64, usize>,
    entries: Vec<HashBuildEntry>,
    built: bool,
    current_probe: Option<Vec<Value>>,
    probe_keys: Vec<Value>,
    next_entry_idx: Option<usize>,
    matched: bool,
    spilled_results: Option<std::vec::IntoIter<Vec<Value>>>,
}

impl<R: QueryReader> HashJoinStream<'_, R> {
    #[allow(clippy::too_many_lines)]
    fn build_hash_table(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<(), EngineError> {
        if self.built {
            return Ok(());
        }
        self.built = true;
        let Some(mut bstream) = self.build_stream.take() else {
            return Ok(());
        };
        let build_cols: &[BoundColumn] = if self.build_on_left {
            &self.left_columns
        } else {
            &self.right_columns
        };
        let mut buffered_bytes = 0usize;
        while let Some(brow) = bstream.next_row(ctx)? {
            let mut keys = Vec::with_capacity(self.hash_keys.len());
            let mut has_null = false;
            for (k, hk) in self.hash_keys.iter().enumerate() {
                let (expr, aff) = if self.build_on_left {
                    (&hk.left_expr, self.side_affs[k].0)
                } else {
                    (&hk.right_expr, self.side_affs[k].1)
                };
                let params = ctx.params;
                let sq = if ctx.has_active_scope(self.outer) {
                    Some(SubqueryEnv {
                        driver: ctx,
                        outer: self.outer,
                    })
                } else {
                    None
                };
                let raw = eval_bound_expr_with_sq(expr, build_cols, &brow, &[], &[], params, sq)?;
                let val = apply_optional_value_affinity(aff, raw);
                has_null |= matches!(val, Value::Null);
                keys.push(val);
            }
            if has_null && !self.join_type.preserves_right() {
                continue;
            }
            buffered_bytes = buffered_bytes
                .saturating_add(super::estimate_row_bytes(&brow))
                .saturating_add(super::estimate_row_bytes(&keys))
                .saturating_add(std::mem::size_of::<HashBuildEntry>());
            let spill_cfg = super::current_spill_config();
            if spill_cfg.check_or_should_spill("HashJoin", buffered_bytes)? {
                let mut spill_join = super::spill::hash_join::SpillableHashJoin::new(
                    self.join_type,
                    self.build_on_left,
                    self.left_columns.len(),
                    self.right_columns.len(),
                    self.hash_keys.to_vec(),
                    self.side_affs.clone(),
                    spill_cfg,
                    super::current_spill_tracker(),
                );
                let existing_rows = std::mem::take(&mut self.build_rows);
                let existing_entries = std::mem::take(&mut self.entries);
                self.heads.clear();
                for (existing_row, entry) in existing_rows.into_iter().zip(existing_entries) {
                    spill_join.push_build_row(existing_row, entry.keys)?;
                }
                spill_join.push_build_row(brow, keys)?;
                while let Some(next_brow) = bstream.next_row(ctx)? {
                    let mut bkeys = Vec::with_capacity(self.hash_keys.len());
                    let mut b_has_null = false;
                    for (k, hk) in self.hash_keys.iter().enumerate() {
                        let (expr, aff) = if self.build_on_left {
                            (&hk.left_expr, self.side_affs[k].0)
                        } else {
                            (&hk.right_expr, self.side_affs[k].1)
                        };
                        let params = ctx.params;
                        let sq = if ctx.has_active_scope(self.outer) {
                            Some(SubqueryEnv {
                                driver: ctx,
                                outer: self.outer,
                            })
                        } else {
                            None
                        };
                        let raw = eval_bound_expr_with_sq(
                            expr,
                            build_cols,
                            &next_brow,
                            &[],
                            &[],
                            params,
                            sq,
                        )?;
                        let val = apply_optional_value_affinity(aff, raw);
                        b_has_null |= matches!(val, Value::Null);
                        bkeys.push(val);
                    }
                    if !b_has_null || self.join_type.preserves_right() {
                        spill_join.push_build_row(next_brow, bkeys)?;
                    }
                }
                let probe_cols: &[BoundColumn] = if self.build_on_left {
                    &self.right_columns
                } else {
                    &self.left_columns
                };
                while let Some(prow) = self.probe_stream.next_row(ctx)? {
                    let mut pkeys = Vec::with_capacity(self.hash_keys.len());
                    for (k, hk) in self.hash_keys.iter().enumerate() {
                        let (expr, aff) = if self.build_on_left {
                            (&hk.right_expr, self.side_affs[k].1)
                        } else {
                            (&hk.left_expr, self.side_affs[k].0)
                        };
                        let params = ctx.params;
                        let sq = if ctx.has_active_scope(self.outer) {
                            Some(SubqueryEnv {
                                driver: ctx,
                                outer: self.outer,
                            })
                        } else {
                            None
                        };
                        let raw =
                            eval_bound_expr_with_sq(expr, probe_cols, &prow, &[], &[], params, sq)?;
                        let val = apply_optional_value_affinity(aff, raw);
                        pkeys.push(val);
                    }
                    spill_join.push_probe_row(prow, pkeys)?;
                }
                let residual_pred = self.residual_on.as_deref();
                let joined_cols = &self.joined_cols;
                let outer = self.outer;
                let results = spill_join.finish_with_residual(|combined| match residual_pred {
                    Some(pred) => {
                        let params = ctx.params;
                        let sq = if ctx.has_active_scope(outer) {
                            Some(SubqueryEnv { driver: ctx, outer })
                        } else {
                            None
                        };
                        Ok(is_truthy(&eval_bound_expr_with_sq(
                            pred,
                            joined_cols,
                            combined,
                            &[],
                            &[],
                            params,
                            sq,
                        )?))
                    }
                    None => Ok(true),
                })?;
                self.spilled_results = Some(results.into_iter());
                return Ok(());
            }
            let row_idx = self.build_rows.len();
            self.build_rows.push(brow);
            if self.join_type.preserves_right() {
                self.right_matches.flags.push(false);
            }
            let hash = hash_join_keys(&keys, &self.hash_keys);
            let entry_idx = self.entries.len();
            let prev = self.heads.insert(hash, entry_idx);
            self.entries.push(HashBuildEntry {
                row_idx,
                keys,
                next: prev,
            });
        }
        Ok(())
    }
}

/// Logical left/right order is independent of which input built the hash table.
#[derive(Clone, Copy)]
struct JoinedRow<'a>(&'a [Value], &'a [Value]);

impl<'a> super::expression::BorrowedRowAccess<'a> for JoinedRow<'a> {
    fn col_ref(&self, idx: usize) -> Result<sqlite_types::ValueRef<'a>, EngineError> {
        if idx < self.0.len() {
            self.0.col_ref(idx)
        } else {
            self.1.col_ref(idx - self.0.len())
        }
    }
}

impl<R: QueryReader> RowStream<R> for HashJoinStream<'_, R> {
    fn next_row(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        crate::runtime::tick()?;
        self.build_hash_table(ctx)?;
        if let Some(iter) = &mut self.spilled_results {
            return Ok(iter.next());
        }
        self.next_probe(ctx, None)
    }

    fn next_filtered(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
        filter: RowFilter<'_>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        self.build_hash_table(ctx)?;
        // A WHERE rejection must not turn an outer match into an unmatched row.
        if self.join_type != JoinType::Inner || self.spilled_results.is_some() {
            return filter.next_from(self, ctx);
        }
        self.next_probe(ctx, Some(&filter))
    }
}

impl<R: QueryReader> HashJoinStream<'_, R> {
    #[allow(clippy::too_many_lines)]
    fn next_probe(
        &mut self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
        filter: Option<&RowFilter<'_>>,
    ) -> Result<Option<Vec<Value>>, EngineError> {
        let probe_cols: &[BoundColumn] = if self.build_on_left {
            &self.right_columns
        } else {
            &self.left_columns
        };

        loop {
            if self.current_probe.is_none() {
                let Some(prow) = self.probe_stream.next_row(ctx)? else {
                    return Ok(self
                        .right_matches
                        .next(&mut self.build_rows, self.left_columns.len()));
                };
                #[cfg(feature = "write-profile")]
                let mark = std::time::Instant::now();
                self.probe_keys.clear();
                let mut has_null = false;
                for (k, hk) in self.hash_keys.iter().enumerate() {
                    let (expr, aff) = if self.build_on_left {
                        (&hk.right_expr, self.side_affs[k].1)
                    } else {
                        (&hk.left_expr, self.side_affs[k].0)
                    };
                    let params = ctx.params;
                    let sq = if ctx.has_active_scope(self.outer) {
                        Some(SubqueryEnv {
                            driver: ctx,
                            outer: self.outer,
                        })
                    } else {
                        None
                    };
                    let raw =
                        eval_bound_expr_with_sq(expr, probe_cols, &prow, &[], &[], params, sq)?;
                    let val = apply_optional_value_affinity(aff, raw);
                    if matches!(val, Value::Null) {
                        has_null = true;
                        break;
                    }
                    self.probe_keys.push(val);
                }

                if has_null {
                    if self.join_type.preserves_left() && !self.build_on_left {
                        let mut combined = prow;
                        combined.resize(combined.len() + self.right_columns.len(), Value::Null);
                        return Ok(Some(combined));
                    }
                    continue;
                }

                let hash = hash_join_keys(&self.probe_keys, &self.hash_keys);
                self.next_entry_idx = self.heads.get(&hash).copied();
                #[cfg(feature = "write-profile")]
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.hash_key_ns += mark.elapsed().as_nanos();
                    p.hash_count += 1;
                });
                self.current_probe = Some(prow);
                self.matched = false;
            }

            if let Some(entry_idx) = self.next_entry_idx {
                let entry = &self.entries[entry_idx];
                self.next_entry_idx = entry.next;
                if keys_equal_collated(&self.probe_keys, &entry.keys, &self.hash_keys) {
                    let brow = &self.build_rows[entry.row_idx];
                    let prow = self.current_probe.as_ref().expect("current_probe set");
                    let (lrow, rrow) = if self.build_on_left {
                        (brow.as_slice(), prow.as_slice())
                    } else {
                        (prow.as_slice(), brow.as_slice())
                    };
                    if let Some(pred) = self.residual_on.as_deref() {
                        let on = RowFilter {
                            predicate: pred,
                            columns: &self.joined_cols,
                            outer: self.outer,
                        };
                        if !on.accepts(ctx, JoinedRow(lrow, rrow))? {
                            continue;
                        }
                    }
                    if let Some(filter) = filter
                        && !filter.accepts(ctx, JoinedRow(lrow, rrow))?
                    {
                        continue;
                    }
                    {
                        #[cfg(feature = "write-profile")]
                        let mark = std::time::Instant::now();
                        let mut combined = Vec::with_capacity(lrow.len() + rrow.len());
                        if self.next_entry_idx.is_none() {
                            // The last successful candidate can consume the probe row.
                            let probe = self.current_probe.take().expect("current probe");
                            if self.build_on_left {
                                combined.extend_from_slice(brow);
                                combined.extend(probe);
                            } else {
                                combined.extend(probe);
                                combined.extend_from_slice(brow);
                            }
                        } else {
                            combined.extend_from_slice(lrow);
                            combined.extend_from_slice(rrow);
                        }
                        #[cfg(feature = "write-profile")]
                        sqlite_types::write_profile::with_write_profile_mut(|p| {
                            p.merge_ns += mark.elapsed().as_nanos();
                            p.merge_count += 1;
                        });
                        self.right_matches.record(entry.row_idx);
                        self.matched = true;
                        return Ok(Some(combined));
                    }
                }
            } else {
                let emit_unmatched =
                    self.join_type.preserves_left() && !self.build_on_left && !self.matched;
                let finished_probe = self.current_probe.take();
                if emit_unmatched && let Some(mut prow) = finished_probe {
                    prow.resize(prow.len() + self.right_columns.len(), Value::Null);
                    return Ok(Some(prow));
                }
            }
        }
    }
}
