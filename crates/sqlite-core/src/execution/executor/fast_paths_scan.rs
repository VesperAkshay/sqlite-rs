use super::{
    BoundColumn, Cell, CompiledFilter, EngineError, EvalIndexSeekBounds, ExecutionStats, Expr,
    IndexColumnSpec, IndexSeekRequest, LazyIndexRow, LazyTableRow, OrderByItem, PhysicalOperator,
    ProjectedColumn, QueryReader, QueryResult, RangeBoundExpr, RecordScratch, RowidBoundEval,
    ScanControl, StreamingAggregator, TableLeafCell, TableSchema, Value, apply_value_affinity,
    collect_expr_required_cols, compute_aggregate_needed_cols, decode_record, eval_bound_expr_ref,
    eval_bound_expr_with_params, eval_index_seek_bounds, eval_rowid_bound, is_truthy,
    is_truthy_ref, materialize_row, max_record_cols_needed,
};

#[allow(clippy::too_many_arguments)]
pub(super) fn parse_filtered_record<'buf, 'scratch>(
    scratch: &'scratch mut RecordScratch,
    payload: &'buf [u8],
    rowid: i64,
    rowid_alias: Option<usize>,
    row_columns: &[BoundColumn],
    filter: Option<&CompiledFilter<'_>>,
    filter_max_cols: usize,
    all_max_cols: usize,
    params: &[Value],
    decoded_cell: &Cell<u64>,
) -> Result<Option<sqlite_types::BorrowedRecord<'buf, 'scratch>>, EngineError> {
    if let Some(pred) = filter {
        let rec = scratch
            .parse(payload, Some(filter_max_cols))
            .map_err(|e| EngineError::Execution(format!("corrupt record header: {e}")))?;
        let lazy = LazyTableRow::new(rowid, rowid_alias, rec, row_columns, decoded_cell);
        if !pred.is_truthy(row_columns, &lazy, params)? {
            return Ok(None);
        }
        scratch
            .extend_to(payload, Some(all_max_cols))
            .map(Some)
            .map_err(|e| EngineError::Execution(format!("corrupt record header: {e}")))
    } else {
        scratch
            .parse(payload, Some(all_max_cols))
            .map(Some)
            .map_err(|e| EngineError::Execution(format!("corrupt record header: {e}")))
    }
}

pub(super) fn unwrap_table_scan_with_filter(
    op: &PhysicalOperator,
) -> Option<(&TableSchema, Option<&Expr>)> {
    match op {
        PhysicalOperator::TableScan { schema } if !schema.without_rowid => Some((schema, None)),
        PhysicalOperator::Filter {
            input, predicate, ..
        } => match input.as_ref() {
            PhysicalOperator::TableScan { schema } if !schema.without_rowid => {
                Some((schema, Some(predicate)))
            }
            _ => None,
        },
        _ => None,
    }
}

pub(super) struct RowidScanPlanRef<'a> {
    schema: &'a TableSchema,
    eq_expr: Option<&'a Expr>,
    range_lower: Option<&'a RangeBoundExpr>,
    range_upper: Option<&'a RangeBoundExpr>,
    reverse: bool,
}

pub(super) fn unwrap_rowid_scan_with_filter(
    op: &PhysicalOperator,
) -> Option<(RowidScanPlanRef<'_>, Option<&Expr>)> {
    match op {
        PhysicalOperator::RowidScan {
            schema,
            eq_expr,
            range_lower,
            range_upper,
            reverse,
        } => Some((
            RowidScanPlanRef {
                schema,
                eq_expr: eq_expr.as_ref(),
                range_lower: range_lower.as_ref(),
                range_upper: range_upper.as_ref(),
                reverse: *reverse,
            },
            None,
        )),
        PhysicalOperator::Filter {
            input, predicate, ..
        } => match input.as_ref() {
            PhysicalOperator::RowidScan {
                schema,
                eq_expr,
                range_lower,
                range_upper,
                reverse,
            } => Some((
                RowidScanPlanRef {
                    schema,
                    eq_expr: eq_expr.as_ref(),
                    range_lower: range_lower.as_ref(),
                    range_upper: range_upper.as_ref(),
                    reverse: *reverse,
                },
                Some(predicate),
            )),
            _ => None,
        },
        _ => None,
    }
}

pub(in crate::execution) enum RowidScanBounds {
    Empty,
    Point(i64),
    Range {
        lower: Option<i64>,
        upper: Option<i64>,
        extra_lower: Option<(Value, bool)>,
        extra_upper: Option<(Value, bool)>,
    },
}

pub(in crate::execution) fn eval_rowid_scan_bounds(
    schema: &TableSchema,
    eq_expr: Option<&Expr>,
    range_lower: Option<&RangeBoundExpr>,
    range_upper: Option<&RangeBoundExpr>,
    outer: &[crate::execution::expression::OuterFrame<'_>],
    params: &[Value],
) -> Result<RowidScanBounds, EngineError> {
    if schema.without_rowid {
        return Ok(RowidScanBounds::Range {
            lower: None,
            upper: None,
            extra_lower: None,
            extra_upper: None,
        });
    }
    let aff = schema
        .rowid_alias_index()
        .map_or(sqlite_types::Affinity::Integer, |pk_idx| {
            schema.columns[pk_idx].affinity
        });
    if let Some(expr) = eq_expr {
        let raw = crate::execution::expression::eval_expr_with_outer(expr, outer, params)?;
        let coerced = apply_value_affinity(aff, raw);
        return Ok(match coerced {
            Value::Integer(rowid) => RowidScanBounds::Point(rowid),
            _ => RowidScanBounds::Empty,
        });
    }

    let mut extra_lower = None;
    let lower = if let Some(b) = range_lower {
        match eval_rowid_bound(&b.expr, aff, true, b.inclusive, outer, params)? {
            RowidBoundEval::Empty => return Ok(RowidScanBounds::Empty),
            RowidBoundEval::Unbounded => {
                let raw =
                    crate::execution::expression::eval_expr_with_outer(&b.expr, outer, params)?;
                let coerced = apply_value_affinity(aff, raw);
                if matches!(coerced, Value::Real(_)) {
                    extra_lower = Some((coerced, b.inclusive));
                }
                None
            }
            RowidBoundEval::Inclusive(k) => Some(k),
        }
    } else {
        None
    };

    let mut extra_upper = None;
    let upper = if let Some(b) = range_upper {
        match eval_rowid_bound(&b.expr, aff, false, b.inclusive, outer, params)? {
            RowidBoundEval::Empty => return Ok(RowidScanBounds::Empty),
            RowidBoundEval::Unbounded => {
                let raw =
                    crate::execution::expression::eval_expr_with_outer(&b.expr, outer, params)?;
                let coerced = apply_value_affinity(aff, raw);
                if matches!(coerced, Value::Real(_)) {
                    extra_upper = Some((coerced, b.inclusive));
                }
                None
            }
            RowidBoundEval::Inclusive(k) => Some(k),
        }
    } else {
        None
    };

    if let (Some(lo), Some(hi)) = (lower, upper)
        && lo > hi
    {
        return Ok(RowidScanBounds::Empty);
    }

    Ok(RowidScanBounds::Range {
        lower,
        upper,
        extra_lower,
        extra_upper,
    })
}

pub(in crate::execution) fn rowid_matches_extra_bounds(
    rowid: i64,
    extra_lower: Option<&(Value, bool)>,
    extra_upper: Option<&(Value, bool)>,
) -> bool {
    let rv = Value::Integer(rowid);
    if let Some((bound, inclusive)) = extra_lower {
        let ord = rv.sqlite_cmp(bound);
        if if *inclusive {
            ord == std::cmp::Ordering::Less
        } else {
            ord != std::cmp::Ordering::Greater
        } {
            return false;
        }
    }
    if let Some((bound, inclusive)) = extra_upper {
        let ord = rv.sqlite_cmp(bound);
        if if *inclusive {
            ord == std::cmp::Ordering::Greater
        } else {
            ord != std::cmp::Ordering::Less
        } {
            return false;
        }
    }
    true
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn eval_streaming_rowid_projection<R: QueryReader>(
    scan: &RowidScanPlanRef<'_>,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    columns: &[ProjectedColumn],
    limit_window: Option<(usize, Option<usize>)>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    let (skip_target, take_limit) = limit_window.unwrap_or((0, None));
    if take_limit == Some(0) {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    }

    let bounds = eval_rowid_scan_bounds(
        scan.schema,
        scan.eq_expr,
        scan.range_lower,
        scan.range_upper,
        &[],
        params,
    )?;

    match bounds {
        RowidScanBounds::Empty => Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        }),
        RowidScanBounds::Point(rowid) => {
            let Some(cell) =
                reader.lookup_table_row_with_metrics(scan.schema.root_page, rowid, stats)?
            else {
                return Ok(QueryResult {
                    columns: headers,
                    rows: Vec::new(),
                });
            };
            let row = materialize_row(scan.schema, &cell);
            if let Some(pred) = filter {
                let pred_val =
                    eval_bound_expr_with_params(pred, row_columns, &row, &[], &[], params)?;
                if !is_truthy(&pred_val) {
                    return Ok(QueryResult {
                        columns: headers,
                        rows: Vec::new(),
                    });
                }
            }
            if skip_target > 0 {
                return Ok(QueryResult {
                    columns: headers,
                    rows: Vec::new(),
                });
            }
            let mut projected = Vec::with_capacity(columns.len());
            for proj in columns {
                projected.push(eval_bound_expr_with_params(
                    &proj.expr,
                    row_columns,
                    &row,
                    &[],
                    &[],
                    params,
                )?);
            }
            Ok(QueryResult {
                columns: headers,
                rows: vec![projected],
            })
        }
        RowidScanBounds::Range {
            lower,
            upper,
            extra_lower,
            extra_upper,
        } => {
            let rowid_alias = scan.schema.rowid_alias_index();
            let filter_has_pseudo = filter
                .is_some_and(|pred| super::dml::expr_references_pseudo_rowid(pred, scan.schema));
            let mut filter_needed = vec![false; row_columns.len()];
            if let Some(pred) = filter
                && !filter_has_pseudo
            {
                collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
            }
            let filter_max_cols = if filter_has_pseudo {
                scan.schema.columns.len()
            } else {
                max_record_cols_needed(&filter_needed, rowid_alias)
            };

            let proj_has_pseudo: Vec<bool> = columns
                .iter()
                .map(|p| super::dml::expr_references_pseudo_rowid(&p.expr, scan.schema))
                .collect();
            let any_proj_pseudo = proj_has_pseudo.iter().any(|&b| b);
            let mut all_needed = filter_needed;
            for (proj, &has_pseudo) in columns.iter().zip(&proj_has_pseudo) {
                if !has_pseudo {
                    collect_expr_required_cols(&proj.expr, row_columns, &mut all_needed)?;
                }
            }
            let all_max_cols = if filter_has_pseudo || any_proj_pseudo {
                scan.schema.columns.len()
            } else {
                max_record_cols_needed(&all_needed, rowid_alias)
            };

            let mut rows = Vec::new();
            let mut skipped = 0_usize;
            let mut scratch = RecordScratch::new();
            let decoded_cell = Cell::new(0_u64);
            let mut owned_allocs = 0_u64;
            let compiled_filter = if filter_has_pseudo {
                None
            } else {
                filter
                    .map(|pred| CompiledFilter::compile(pred, row_columns, params))
                    .transpose()?
            };

            let mut poll = crate::runtime::Poll::new();
            let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
                poll.check()?;
                if !rowid_matches_extra_bounds(rowid, extra_lower.as_ref(), extra_upper.as_ref()) {
                    return Ok(ScanControl::Continue);
                }
                let Some(record) = parse_filtered_record(
                    &mut scratch,
                    payload,
                    rowid,
                    rowid_alias,
                    row_columns,
                    compiled_filter.as_ref(),
                    filter_max_cols,
                    all_max_cols,
                    params,
                    &decoded_cell,
                )?
                else {
                    return Ok(ScanControl::Continue);
                };

                if filter_has_pseudo && let Some(pred) = filter {
                    let eff_pred =
                        super::dml::substitute_pseudo_rowid_expr(pred, scan.schema, rowid);
                    let lazy_f =
                        LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
                    let cond =
                        eval_bound_expr_ref(&eff_pred, row_columns, &lazy_f, &[], &[], params)?;
                    if !super::is_truthy_ref(cond.as_ref()) {
                        return Ok(ScanControl::Continue);
                    }
                }

                if skipped < skip_target {
                    skipped += 1;
                    return Ok(ScanControl::Continue);
                }

                let lazy =
                    LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
                let mut projected = Vec::with_capacity(columns.len());
                for (proj, &has_pseudo) in columns.iter().zip(&proj_has_pseudo) {
                    let eff_storage = has_pseudo.then(|| {
                        super::dml::substitute_pseudo_rowid_expr(&proj.expr, scan.schema, rowid)
                    });
                    let eff_expr = eff_storage.as_ref().unwrap_or(&proj.expr);
                    let val = eval_bound_expr_ref(eff_expr, row_columns, &lazy, &[], &[], params)?;
                    projected.push(val.into_owned_counted(&mut owned_allocs));
                }
                rows.push(projected);

                if let Some(limit_n) = take_limit
                    && rows.len() >= limit_n
                {
                    return Ok(ScanControl::Stop);
                }
                Ok(ScanControl::Continue)
            };

            reader.visit_table_range_stream_with_metrics(
                scan.schema.root_page,
                lower,
                upper,
                scan.reverse,
                stats,
                &mut on_row,
            )?;
            stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
            stats.owned_values_allocated =
                stats.owned_values_allocated.saturating_add(owned_allocs);
            Ok(QueryResult {
                columns: headers,
                rows,
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn eval_rowid_scan<R: QueryReader>(
    schema: &TableSchema,
    eq_expr: Option<&Expr>,
    range_lower: Option<&RangeBoundExpr>,
    range_upper: Option<&RangeBoundExpr>,
    reverse: bool,
    outer: &[crate::execution::expression::OuterFrame<'_>],
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    match eval_rowid_scan_bounds(schema, eq_expr, range_lower, range_upper, outer, params)? {
        RowidScanBounds::Empty => Ok(Vec::new()),
        RowidScanBounds::Point(rowid) => Ok(reader
            .lookup_table_row_with_metrics(schema.root_page, rowid, stats)?
            .map_or_else(Vec::new, |cell| vec![materialize_row(schema, &cell)])),
        RowidScanBounds::Range {
            lower,
            upper,
            extra_lower,
            extra_upper,
        } => {
            let mut rows = Vec::new();
            let mut poll = crate::runtime::Poll::new();
            let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
                poll.check()?;
                if !rowid_matches_extra_bounds(rowid, extra_lower.as_ref(), extra_upper.as_ref()) {
                    return Ok(ScanControl::Continue);
                }
                let decoded = decode_record(payload)
                    .map_err(|err| EngineError::Execution(format!("corrupt record: {err}")))?;
                let cell = TableLeafCell {
                    rowid,
                    values: decoded,
                };
                rows.push(materialize_row(schema, &cell));
                Ok(ScanControl::Continue)
            };
            reader.visit_table_range_stream_with_metrics(
                schema.root_page,
                lower,
                upper,
                reverse,
                stats,
                &mut on_row,
            )?;
            Ok(rows)
        }
    }
}

pub(in crate::execution) fn eval_in_probe_keys(
    schema: &TableSchema,
    index: &crate::schema::IndexSchema,
    eq_len: usize,
    in_list: &[Expr],
    reverse: bool,
    outer: &[crate::execution::expression::OuterFrame<'_>],
    params: &[Value],
) -> Result<Vec<Value>, EngineError> {
    let Some(idx_col) = index.columns.get(eq_len) else {
        return Ok(Vec::new());
    };
    let affinity = idx_col
        .column_index
        .map_or(sqlite_types::Affinity::Blob, |idx| {
            schema.columns[idx].affinity
        });
    let collation = idx_col.collation;
    let scan_desc = idx_col.descending ^ reverse;

    let mut keys = Vec::with_capacity(in_list.len());
    for expr in in_list {
        let raw = crate::execution::expression::eval_expr_with_outer(expr, outer, params)?;
        if matches!(raw, Value::Null) {
            continue;
        }
        keys.push(apply_value_affinity(affinity, raw));
    }
    keys.sort_by(|a, b| {
        let ord = a.sqlite_cmp_collation(b, collation);
        if scan_desc { ord.reverse() } else { ord }
    });
    keys.dedup_by(|a, b| a.sqlite_cmp_collation(b, collation) == std::cmp::Ordering::Equal);
    Ok(keys)
}

pub(super) struct IndexScanPlanRef<'a> {
    pub(super) schema: &'a TableSchema,
    pub(super) index: &'a crate::schema::IndexSchema,
    pub(super) eq_prefix: &'a [Expr],
    pub(super) range_lower: Option<&'a RangeBoundExpr>,
    pub(super) range_upper: Option<&'a RangeBoundExpr>,
    pub(super) in_list: Option<&'a [Expr]>,
    pub(super) reverse: bool,
    pub(super) covering: bool,
}

pub(super) fn unwrap_index_scan_with_filter(
    op: &PhysicalOperator,
) -> Option<(IndexScanPlanRef<'_>, Option<&Expr>)> {
    match op {
        PhysicalOperator::IndexRangeScan {
            schema,
            index,
            eq_prefix,
            range_lower,
            range_upper,
            in_list,
            reverse,
            covering,
        } if !schema.without_rowid => Some((
            IndexScanPlanRef {
                schema,
                index,
                eq_prefix,
                range_lower: range_lower.as_ref(),
                range_upper: range_upper.as_ref(),
                in_list: in_list.as_deref(),
                reverse: *reverse,
                covering: *covering,
            },
            None,
        )),
        PhysicalOperator::Filter {
            input, predicate, ..
        } => match input.as_ref() {
            PhysicalOperator::IndexRangeScan {
                schema,
                index,
                eq_prefix,
                range_lower,
                range_upper,
                in_list,
                reverse,
                covering,
            } if !schema.without_rowid => Some((
                IndexScanPlanRef {
                    schema,
                    index,
                    eq_prefix,
                    range_lower: range_lower.as_ref(),
                    range_upper: range_upper.as_ref(),
                    in_list: in_list.as_deref(),
                    reverse: *reverse,
                    covering: *covering,
                },
                Some(predicate),
            )),
            _ => None,
        },
        _ => None,
    }
}

pub(super) fn max_index_cols_needed(
    needed: &[bool],
    col_to_index_pos: &[Option<usize>],
    rowid_alias: Option<usize>,
    rowid_pos: usize,
) -> usize {
    let mut max_pos = 0_usize;
    for (col_idx, &flag) in needed.iter().enumerate() {
        if !flag {
            continue;
        }
        if rowid_alias == Some(col_idx) {
            max_pos = max_pos.max(rowid_pos + 1);
        } else if let Some(Some(pos)) = col_to_index_pos.get(col_idx).copied() {
            max_pos = max_pos.max(pos + 1);
        }
    }
    max_pos
}

#[allow(clippy::too_many_arguments)]
pub(super) fn stream_index_scan_with_in_list<R: QueryReader>(
    scan: &IndexScanPlanRef<'_>,
    specs: &[IndexColumnSpec],
    bounds: &EvalIndexSeekBounds,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
    on_entry: &mut dyn FnMut(&[u8]) -> Result<ScanControl, EngineError>,
) -> Result<(), EngineError> {
    if let Some(list) = scan.in_list {
        let probe_keys = eval_in_probe_keys(
            scan.schema,
            scan.index,
            bounds.eq_vals.len(),
            list,
            scan.reverse,
            &[],
            params,
        )?;
        if probe_keys.is_empty() {
            return Ok(());
        }
        let mut eq_buf = bounds.eq_vals.clone();
        for key in probe_keys {
            eq_buf.push(key);
            let mut stopped = false;
            let mut poll = crate::runtime::Poll::new();
            let mut wrapped = |payload: &[u8]| -> Result<ScanControl, EngineError> {
                poll.check()?;
                let ctrl = on_entry(payload)?;
                if ctrl == ScanControl::Stop {
                    stopped = true;
                }
                Ok(ctrl)
            };
            reader.visit_index_range_stream_with_metrics(
                IndexSeekRequest {
                    root_page: scan.index.root_page,
                    specs,
                    eq_prefix: &eq_buf,
                    range_lower: None,
                    range_upper: None,
                    reverse: scan.reverse,
                },
                stats,
                &mut wrapped,
            )?;
            eq_buf.pop();
            if stopped {
                break;
            }
        }
        Ok(())
    } else {
        reader.visit_index_range_stream_with_metrics(
            IndexSeekRequest {
                root_page: scan.index.root_page,
                specs,
                eq_prefix: &bounds.eq_vals,
                range_lower: bounds.lower_bound.as_ref(),
                range_upper: bounds.upper_bound.as_ref(),
                reverse: scan.reverse,
            },
            stats,
            on_entry,
        )
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn eval_streaming_index_projection<R: QueryReader>(
    scan: &IndexScanPlanRef<'_>,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    columns: &[ProjectedColumn],
    limit_window: Option<(usize, Option<usize>)>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    let Some(bounds) = eval_index_seek_bounds(
        scan.schema,
        scan.index,
        scan.eq_prefix,
        scan.range_lower,
        scan.range_upper,
        &[],
        params,
    )?
    else {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    };

    let specs = scan.index.specs();
    let rowid_pos = scan.index.columns.len();
    let (skip_target, take_limit) = limit_window.unwrap_or((0, None));
    if take_limit == Some(0) {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    }

    if scan.covering {
        let rowid_alias = scan.schema.rowid_alias_index();
        let mut col_to_index_pos = vec![None; row_columns.len()];
        for (pos, idx_col) in scan.index.columns.iter().enumerate() {
            if let Some(col_idx) = idx_col.column_index
                && col_idx < col_to_index_pos.len()
            {
                col_to_index_pos[col_idx] = Some(pos);
            }
        }

        let mut filter_needed = vec![false; row_columns.len()];
        if let Some(pred) = filter {
            collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
        }
        let filter_idx_max =
            max_index_cols_needed(&filter_needed, &col_to_index_pos, rowid_alias, rowid_pos);

        let mut all_needed = filter_needed;
        for proj in columns {
            collect_expr_required_cols(&proj.expr, row_columns, &mut all_needed)?;
        }
        let all_idx_max =
            max_index_cols_needed(&all_needed, &col_to_index_pos, rowid_alias, rowid_pos);

        let positions = columns
            .iter()
            .map(|proj| {
                let Expr::Column { table, name } = &proj.expr else {
                    return None;
                };
                let col =
                    super::resolve_bound_column_index(table.as_deref(), name, row_columns).ok()?;
                if Some(col) == rowid_alias {
                    Some(rowid_pos)
                } else {
                    *col_to_index_pos.get(col)?
                }
            })
            .collect::<Option<Vec<_>>>();
        let mut rows = Vec::new();
        let mut skipped = 0_usize;
        let mut scratch = RecordScratch::new();
        let decoded_cell = Cell::new(0_u64);
        let mut owned_allocs = 0_u64;

        let mut poll = crate::runtime::Poll::new();
        let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
            poll.check()?;
            #[cfg(feature = "write-profile")]
            let decode_at = std::time::Instant::now();
            let mut record = scratch
                .parse(
                    payload,
                    Some(if filter.is_some() {
                        filter_idx_max
                    } else {
                        all_idx_max
                    }),
                )
                .map_err(|err| EngineError::Execution(format!("corrupt index record: {err}")))?;
            if let Some(pred) = filter {
                let lazy = LazyIndexRow::new(
                    record,
                    &col_to_index_pos,
                    rowid_alias,
                    rowid_pos,
                    &decoded_cell,
                );
                let pred_val = eval_bound_expr_ref(pred, row_columns, &lazy, &[], &[], params)?;
                if !is_truthy_ref(pred_val.as_ref()) {
                    return Ok(ScanControl::Continue);
                }
                if all_idx_max > filter_idx_max {
                    record = scratch
                        .extend_to(payload, Some(all_idx_max))
                        .map_err(|err| {
                            EngineError::Execution(format!("corrupt index record: {err}"))
                        })?;
                }
            }
            if skipped < skip_target {
                skipped += 1;
                return Ok(ScanControl::Continue);
            }
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.read_path.decode_ns += decode_at.elapsed().as_nanos();
            });
            #[cfg(feature = "write-profile")]
            let output_at = std::time::Instant::now();
            let mut projected = Vec::with_capacity(columns.len());
            if let Some(positions) = &positions {
                for &pos in positions {
                    let v = record
                        .get_column(pos)
                        .map_err(|e| EngineError::Execution(format!("corrupt index record: {e}")))?
                        .unwrap_or(sqlite_types::ValueRef::Null);
                    projected.push(
                        crate::execution::expression::EvalVal::Borrowed(v)
                            .into_owned_counted(&mut owned_allocs),
                    );
                }
                decoded_cell.set(decoded_cell.get() + positions.len() as u64);
            } else {
                let lazy = LazyIndexRow::new(
                    record,
                    &col_to_index_pos,
                    rowid_alias,
                    rowid_pos,
                    &decoded_cell,
                );
                for proj in columns {
                    let val =
                        eval_bound_expr_ref(&proj.expr, row_columns, &lazy, &[], &[], params)?;
                    projected.push(val.into_owned_counted(&mut owned_allocs));
                }
            }
            rows.push(projected);
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.read_path.output_ns += output_at.elapsed().as_nanos();
            });
            if let Some(limit_n) = take_limit
                && rows.len() >= limit_n
            {
                return Ok(ScanControl::Stop);
            }
            Ok(ScanControl::Continue)
        };

        #[cfg(feature = "write-profile")]
        let index_at = std::time::Instant::now();
        stream_index_scan_with_in_list(
            scan,
            &specs,
            &bounds,
            params,
            reader,
            stats,
            &mut on_entry,
        )?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.read_path.index_ns += index_at.elapsed().as_nanos();
        });
        stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
        stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
        return Ok(QueryResult {
            columns: headers,
            rows,
        });
    }

    let mut rowids = Vec::new();
    let max_rowids = if filter.is_none() {
        take_limit.map(|l| skip_target.saturating_add(l))
    } else {
        None
    };
    let mut scratch = RecordScratch::new();
    let mut poll = crate::runtime::Poll::new();
    let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
        poll.check()?;
        let record = scratch
            .parse(payload, Some(rowid_pos + 1))
            .map_err(|err| EngineError::Execution(format!("corrupt index record: {err}")))?;
        if let Ok(Some(sqlite_types::ValueRef::Integer(rowid))) = record.get_column(rowid_pos) {
            rowids.push(rowid);
            if let Some(cap) = max_rowids
                && rowids.len() >= cap
            {
                return Ok(ScanControl::Stop);
            }
        }
        Ok(ScanControl::Continue)
    };
    stream_index_scan_with_in_list(scan, &specs, &bounds, params, reader, stats, &mut on_entry)?;

    let mut rows = Vec::new();
    let mut skipped = 0_usize;
    for rowid in rowids {
        let Some(cell) =
            reader.lookup_table_row_with_metrics(scan.schema.root_page, rowid, stats)?
        else {
            continue;
        };
        let row = materialize_row(scan.schema, &cell);
        if let Some(pred) = filter {
            let pred_val = eval_bound_expr_with_params(pred, row_columns, &row, &[], &[], params)?;
            if !is_truthy(&pred_val) {
                continue;
            }
        }
        if skipped < skip_target {
            skipped += 1;
            continue;
        }
        let mut projected = Vec::with_capacity(columns.len());
        for proj in columns {
            projected.push(eval_bound_expr_with_params(
                &proj.expr,
                row_columns,
                &row,
                &[],
                &[],
                params,
            )?);
        }
        rows.push(projected);
        if let Some(limit_n) = take_limit
            && rows.len() >= limit_n
        {
            break;
        }
    }
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn eval_streaming_index_aggregate<R: QueryReader>(
    scan: &IndexScanPlanRef<'_>,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    group_by: &[Expr],
    aggregates: &[Expr],
    having: Option<&Expr>,
    projections: &[ProjectedColumn],
    order_by: &[OrderByItem],
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let mut aggregator = StreamingAggregator::new(
        row_columns,
        group_by,
        aggregates,
        having,
        projections,
        order_by,
    )?;
    let Some(bounds) = eval_index_seek_bounds(
        scan.schema,
        scan.index,
        scan.eq_prefix,
        scan.range_lower,
        scan.range_upper,
        &[],
        params,
    )?
    else {
        return aggregator.finalize(having, projections, order_by, params, stats);
    };

    let rowid_alias = scan.schema.rowid_alias_index();
    let rowid_pos = scan.index.columns.len();
    let mut col_to_index_pos = vec![None; row_columns.len()];
    for (pos, idx_col) in scan.index.columns.iter().enumerate() {
        if let Some(col_idx) = idx_col.column_index
            && col_idx < col_to_index_pos.len()
        {
            col_to_index_pos[col_idx] = Some(pos);
        }
    }

    let mut filter_needed = vec![false; row_columns.len()];
    if let Some(pred) = filter {
        collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
    }
    let filter_idx_max =
        max_index_cols_needed(&filter_needed, &col_to_index_pos, rowid_alias, rowid_pos);

    let agg_needed = compute_aggregate_needed_cols(
        row_columns,
        group_by,
        aggregates,
        having,
        projections,
        order_by,
    )?;
    let mut all_needed = filter_needed;
    for (slot, &flag) in all_needed.iter_mut().zip(&agg_needed) {
        *slot |= flag;
    }
    let all_idx_max = max_index_cols_needed(&all_needed, &col_to_index_pos, rowid_alias, rowid_pos);

    let specs = scan.index.specs();
    let mut scratch = RecordScratch::new();
    let decoded_cell = Cell::new(0_u64);
    let mut owned_allocs = 0_u64;

    let mut poll = crate::runtime::Poll::new();
    let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
        poll.check()?;
        let mut record = scratch
            .parse(
                payload,
                Some(if filter.is_some() {
                    filter_idx_max
                } else {
                    all_idx_max
                }),
            )
            .map_err(|err| EngineError::Execution(format!("corrupt index record: {err}")))?;
        if let Some(pred) = filter {
            let lazy = LazyIndexRow::new(
                record,
                &col_to_index_pos,
                rowid_alias,
                rowid_pos,
                &decoded_cell,
            );
            let pred_val = eval_bound_expr_ref(pred, row_columns, &lazy, &[], &[], params)?;
            if !is_truthy_ref(pred_val.as_ref()) {
                return Ok(ScanControl::Continue);
            }
            if all_idx_max > filter_idx_max {
                record = scratch
                    .extend_to(payload, Some(all_idx_max))
                    .map_err(|err| {
                        EngineError::Execution(format!("corrupt index record: {err}"))
                    })?;
            }
        }
        let lazy = LazyIndexRow::new(
            record,
            &col_to_index_pos,
            rowid_alias,
            rowid_pos,
            &decoded_cell,
        );
        aggregator.step_row(&lazy, params, &mut owned_allocs)?;
        Ok(ScanControl::Continue)
    };

    stream_index_scan_with_in_list(scan, &specs, &bounds, params, reader, stats, &mut on_entry)?;

    stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
    stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
    aggregator.finalize(having, projections, order_by, params, stats)
}

pub(super) fn expr_has_column_ref(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Raise(_) => false,
        Expr::Column { .. }
        | Expr::InSubquery { .. }
        | Expr::Exists { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Window(_) => true,
        Expr::Function { args, filter, .. } => {
            args.iter().any(expr_has_column_ref)
                || filter.as_deref().is_some_and(expr_has_column_ref)
        }
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } | Expr::Cast { expr, .. } => {
            expr_has_column_ref(expr)
        }
        Expr::Binary { left, right, .. } => expr_has_column_ref(left) || expr_has_column_ref(right),
        Expr::Between {
            expr, low, high, ..
        } => expr_has_column_ref(expr) || expr_has_column_ref(low) || expr_has_column_ref(high),
        Expr::InList { expr, list, .. } => {
            expr_has_column_ref(expr) || list.iter().any(expr_has_column_ref)
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            operand.as_deref().is_some_and(expr_has_column_ref)
                || when_clauses
                    .iter()
                    .any(|(w, t)| expr_has_column_ref(w) || expr_has_column_ref(t))
                || else_clause.as_deref().is_some_and(expr_has_column_ref)
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            expr_has_column_ref(expr)
                || expr_has_column_ref(pattern)
                || escape.as_deref().is_some_and(expr_has_column_ref)
        }
        Expr::RowValue(items) => items.iter().any(expr_has_column_ref),
    }
}

pub(super) fn is_plain_count_all(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Function {
            name,
            wildcard: true,
            distinct: false,
            filter: None,
            ..
        } if name.eq_ignore_ascii_case("COUNT")
    )
}
