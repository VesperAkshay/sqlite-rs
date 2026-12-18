use super::{
    BoundColumn, EngineError, ExecutionStats, ExecutorSubqueryContext, Expr, HashJoinKey,
    IndexSeekRequest, JoinType, OuterFrame, PhysicalOperator, QueryReader, QueryResult,
    RangeBoundExpr, SubqueryEnv, TableSchema, Value, eval_bound_expr_ref_with_sq,
    eval_bound_expr_with_params, eval_bound_expr_with_sq, eval_expr_with_params,
    eval_in_probe_keys, eval_index_seek_bounds, eval_physical_query_with_ctx, eval_rowid_scan,
    is_truthy, is_truthy_ref, materialize_row, materialize_row_owned, probe_index_nested_loop_row,
    resolve_order_by_collations,
};

pub(super) fn apply_limit(
    mut result: QueryResult,
    limit: &Expr,
    offset: Option<&Expr>,
    params: &[Value],
) -> Result<QueryResult, EngineError> {
    let (skip_usize, take_opt) = eval_limit_window(limit, offset, params)?;
    let mut iter = result.rows.into_iter().skip(skip_usize);
    result.rows = match take_opt {
        None => iter.collect(),
        Some(count) => iter.by_ref().take(count).collect(),
    };
    Ok(result)
}

pub(super) fn eval_projection_with_ctx<R: QueryReader>(
    source_rows: Vec<Vec<Value>>,
    row_columns: &[BoundColumn],
    columns: &[crate::planner::ProjectedColumn],
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    let mut rows = Vec::with_capacity(source_rows.len());
    let params = ctx.params;
    for row in source_rows {
        let mut projected = Vec::with_capacity(columns.len());
        for proj in columns {
            let sq = if ctx.has_active_scope(outer) {
                Some(SubqueryEnv { driver: ctx, outer })
            } else {
                None
            };
            projected.push(eval_bound_expr_with_sq(
                &proj.expr,
                row_columns,
                &row,
                &[],
                &[],
                params,
                sq,
            )?);
        }
        rows.push(projected);
    }
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

pub(super) fn eval_sort_with_ctx<R: QueryReader>(
    source_rows: Vec<Vec<Value>>,
    row_columns: &[BoundColumn],
    order_by: &[crate::sql::OrderByItem],
    projections: &[crate::planner::ProjectedColumn],
    top_n: Option<usize>,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = projections.iter().map(|c| c.name.clone()).collect();
    if top_n == Some(0) {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    }
    let collations = resolve_order_by_collations(row_columns, projections, order_by);
    let mut sorter = crate::execution::spill::sort::ExternalSorter::new(
        order_by.to_vec(),
        collations,
        top_n,
        crate::execution::current_spill_config(),
        crate::execution::current_spill_tracker(),
    );
    let params = ctx.params;

    for row in source_rows {
        let mut projected = Vec::with_capacity(projections.len());
        for proj in projections {
            let sq = if ctx.has_active_scope(outer) {
                Some(SubqueryEnv { driver: ctx, outer })
            } else {
                None
            };
            projected.push(eval_bound_expr_with_sq(
                &proj.expr,
                row_columns,
                &row,
                &[],
                &[],
                params,
                sq,
            )?);
        }
        let aliases: Vec<(&str, &Value)> = projections
            .iter()
            .zip(&projected)
            .map(|(p, val)| (p.name.as_str(), val))
            .collect();
        let mut sort_keys = Vec::with_capacity(order_by.len());
        for item in order_by {
            let sq = if ctx.has_active_scope(outer) {
                Some(SubqueryEnv { driver: ctx, outer })
            } else {
                None
            };
            sort_keys.push(eval_bound_expr_with_sq(
                &item.expr,
                row_columns,
                &row,
                &aliases,
                &[],
                params,
                sq,
            )?);
        }
        sorter.push(projected, sort_keys)?;
    }

    let rows = sorter.finish_into_rows(ctx.stats)?;
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

#[allow(clippy::too_many_lines)]
pub(super) fn eval_row_stream_with_ctx<R: QueryReader>(
    op: &PhysicalOperator,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
) -> Result<Vec<Vec<Value>>, EngineError> {
    match op {
        PhysicalOperator::SubqueryScan { input, .. } => {
            eval_physical_query_with_ctx(input, ctx, outer).map(|r| r.rows)
        }
        PhysicalOperator::CteScan { cte_name, .. } => ctx
            .ctes
            .iter()
            .rev()
            .find(|(name, _)| name.eq_ignore_ascii_case(cte_name))
            .map(|(_, rows)| rows.clone())
            .ok_or_else(|| EngineError::Execution(format!("unknown CTE '{cte_name}'"))),
        PhysicalOperator::Filter {
            input,
            row_columns,
            predicate,
        } => {
            let mut rows = eval_row_stream_with_ctx(input, ctx, outer)?;
            let params = ctx.params;
            let mut write_idx = 0usize;
            for read_idx in 0..rows.len() {
                let sq = if ctx.has_active_scope(outer) {
                    Some(SubqueryEnv { driver: ctx, outer })
                } else {
                    None
                };
                let cond = eval_bound_expr_ref_with_sq(
                    predicate,
                    row_columns,
                    &&rows[read_idx][..],
                    &[],
                    &[],
                    params,
                    sq,
                )?;
                if is_truthy_ref(cond.as_ref()) {
                    if write_idx != read_idx {
                        rows.swap(write_idx, read_idx);
                    }
                    write_idx += 1;
                }
            }
            rows.truncate(write_idx);
            Ok(rows)
        }
        PhysicalOperator::NestedLoopJoin {
            left,
            right,
            join_type,
            left_columns,
            right_columns,
            on,
        } => {
            let left_rows = eval_row_stream_with_ctx(left, ctx, outer)?;
            let right_rows = eval_row_stream_with_ctx(right, ctx, outer)?;
            let mut joined_cols = left_columns.clone();
            joined_cols.extend(right_columns.iter().cloned());
            let params = ctx.params;
            let mut out = Vec::new();
            for lrow in &left_rows {
                let mut matched = false;
                for rrow in &right_rows {
                    let mut combined = Vec::with_capacity(lrow.len() + rrow.len());
                    combined.extend_from_slice(lrow);
                    combined.extend_from_slice(rrow);
                    let ok = match on {
                        Some(pred) => {
                            let sq = if ctx.has_active_scope(outer) {
                                Some(SubqueryEnv { driver: ctx, outer })
                            } else {
                                None
                            };
                            is_truthy(&eval_bound_expr_with_sq(
                                pred,
                                &joined_cols,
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
                        out.push(combined);
                        matched = true;
                    }
                }
                if *join_type == JoinType::Left && !matched {
                    let mut combined = Vec::with_capacity(lrow.len() + right_columns.len());
                    combined.extend_from_slice(lrow);
                    combined.resize(lrow.len() + right_columns.len(), Value::Null);
                    out.push(combined);
                }
            }
            Ok(out)
        }
        PhysicalOperator::HashJoin { .. }
        | PhysicalOperator::IndexNestedLoopJoin { .. }
        | PhysicalOperator::WithCtes { .. }
        | PhysicalOperator::Compound { .. } => {
            let mut stream = super::stream::build_row_stream(op, ctx, outer, 64)?;
            let mut out = Vec::new();
            while let Some(row) = stream.next_row(ctx)? {
                out.push(row);
            }
            Ok(out)
        }
        other => eval_row_stream_with_outer(other, ctx.reader, outer, ctx.params, ctx.stats),
    }
}

pub(super) fn eval_row_stream<R: QueryReader>(
    op: &PhysicalOperator,
    reader: &mut R,
    params: &[Value],
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    eval_row_stream_with_outer(op, reader, &[], params, stats)
}

#[allow(clippy::too_many_lines)]
fn eval_row_stream_with_outer<R: QueryReader>(
    op: &PhysicalOperator,
    reader: &mut R,
    outer: &[OuterFrame<'_>],
    params: &[Value],
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    match op {
        PhysicalOperator::ConstantRow => Ok(vec![Vec::new()]),
        PhysicalOperator::TableScan { schema } => {
            if let Some(layout) = schema.without_rowid_layout() {
                let specs = layout.index_specs();
                let entries = reader.seek_index_range_with_metrics(
                    IndexSeekRequest {
                        root_page: schema.root_page,
                        specs: &specs,
                        eq_prefix: &[],
                        range_lower: None,
                        range_upper: None,
                        reverse: false,
                    },
                    stats,
                )?;
                stats.rows_materialized = stats
                    .rows_materialized
                    .saturating_add(u64::try_from(entries.len()).unwrap_or(u64::MAX));
                let mut rows = Vec::with_capacity(entries.len());
                for entry in entries {
                    rows.push(crate::schema::without_rowid::decode_without_rowid_record(
                        schema, &entry,
                    )?);
                }
                return Ok(rows);
            }
            let cells = reader.read_table_with_metrics(schema.root_page, stats)?;
            stats.rows_materialized = stats
                .rows_materialized
                .saturating_add(u64::try_from(cells.len()).unwrap_or(u64::MAX));
            for cell in &cells {
                stats.values_decoded = stats
                    .values_decoded
                    .saturating_add(u64::try_from(cell.values.len()).unwrap_or(u64::MAX));
                for v in &cell.values {
                    if matches!(v, Value::Text(_) | Value::Blob(_)) {
                        stats.owned_values_allocated =
                            stats.owned_values_allocated.saturating_add(1);
                    }
                }
            }
            Ok(cells
                .into_iter()
                .map(|cell| materialize_row_owned(schema, cell))
                .collect())
        }
        PhysicalOperator::RowidScan {
            schema,
            eq_expr,
            range_lower,
            range_upper,
            reverse,
        } => eval_rowid_scan(
            schema,
            eq_expr.as_ref(),
            range_lower.as_ref(),
            range_upper.as_ref(),
            *reverse,
            outer,
            params,
            reader,
            stats,
        ),
        PhysicalOperator::IndexRangeScan {
            schema,
            index,
            eq_prefix,
            range_lower,
            range_upper,
            in_list,
            reverse,
            covering,
        } => eval_index_range_scan(
            schema,
            index,
            eq_prefix,
            range_lower.as_ref(),
            range_upper.as_ref(),
            in_list.as_deref(),
            *reverse,
            *covering,
            outer,
            params,
            reader,
            stats,
        ),
        PhysicalOperator::NestedLoopJoin {
            left,
            right,
            join_type,
            left_columns,
            right_columns,
            on,
        } => eval_nested_loop_join(
            left,
            right,
            *join_type,
            left_columns,
            right_columns,
            on.as_ref(),
            params,
            reader,
            stats,
        ),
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
        } => eval_index_nested_loop_join(
            left,
            left_columns,
            right_schema,
            right_index.as_ref(),
            right_columns,
            *join_type,
            lookup_keys,
            *covering,
            residual_on.as_ref(),
            params,
            reader,
            stats,
        ),
        PhysicalOperator::HashJoin { .. } => {
            let mut ctx = ExecutorSubqueryContext {
                reader,
                params,
                stats,
                subqueries: Vec::new(),
                cache: Vec::new(),
                ctes: Vec::new(),
            };
            let mut stream = super::stream::build_row_stream(op, &mut ctx, &[], 64)?;
            let mut out = Vec::new();
            while let Some(row) = stream.next_row(&mut ctx)? {
                out.push(row);
            }
            Ok(out)
        }
        PhysicalOperator::Filter {
            input,
            row_columns,
            predicate,
        } => {
            let mut rows = eval_row_stream_with_outer(input, reader, outer, params, stats)?;
            let mut write_idx = 0usize;
            for read_idx in 0..rows.len() {
                let cond = eval_bound_expr_with_params(
                    predicate,
                    row_columns,
                    &rows[read_idx],
                    &[],
                    &[],
                    params,
                )?;
                if is_truthy(&cond) {
                    if write_idx != read_idx {
                        rows.swap(write_idx, read_idx);
                    }
                    write_idx += 1;
                }
            }
            rows.truncate(write_idx);
            Ok(rows)
        }
        other => Err(EngineError::Execution(format!(
            "unexpected operator in row stream: {other:?}"
        ))),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn eval_nested_loop_join<R: QueryReader>(
    left: &PhysicalOperator,
    right: &PhysicalOperator,
    join_type: JoinType,
    left_columns: &[BoundColumn],
    right_columns: &[BoundColumn],
    on: Option<&Expr>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    let left_rows = eval_row_stream(left, reader, params, stats)?;
    let right_rows = eval_row_stream(right, reader, params, stats)?;
    let mut joined_cols = left_columns.to_vec();
    joined_cols.extend(right_columns.iter().cloned());

    let mut out = Vec::new();
    for lrow in &left_rows {
        let mut matched = false;
        for rrow in &right_rows {
            let mut combined = Vec::with_capacity(lrow.len() + rrow.len());
            combined.extend_from_slice(lrow);
            combined.extend_from_slice(rrow);

            let ok = match on {
                Some(pred) => is_truthy(&eval_bound_expr_with_params(
                    pred,
                    &joined_cols,
                    &combined,
                    &[],
                    &[],
                    params,
                )?),
                None => true,
            };
            if ok {
                out.push(combined);
                matched = true;
            }
        }
        if join_type == JoinType::Left && !matched {
            let mut combined = Vec::with_capacity(lrow.len() + right_columns.len());
            combined.extend_from_slice(lrow);
            combined.resize(lrow.len() + right_columns.len(), Value::Null);
            out.push(combined);
        }
    }
    Ok(out)
}

pub(in crate::execution) struct HashBuildEntry {
    pub(in crate::execution) row_idx: usize,
    pub(in crate::execution) keys: Vec<Value>,
    pub(in crate::execution) next: Option<usize>,
}

pub(in crate::execution) fn keys_equal_collated(
    lhs: &[Value],
    rhs: &[Value],
    specs: &[HashJoinKey],
) -> bool {
    lhs.iter()
        .zip(rhs.iter())
        .zip(specs.iter())
        .all(|((l, r), spec)| {
            l.as_ref().sqlite_cmp_collation(r.as_ref(), spec.collation) == std::cmp::Ordering::Equal
        })
}

pub(in crate::execution) fn hash_join_keys(keys: &[Value], specs: &[HashJoinKey]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mix = |h: &mut u64, byte: u8| {
        *h ^= u64::from(byte);
        *h = h.wrapping_mul(0x0100_0000_01b3);
    };
    let mix_u64 = |h: &mut u64, v: u64| {
        for b in v.to_le_bytes() {
            mix(h, b);
        }
    };
    for (val, spec) in keys.iter().zip(specs) {
        match val {
            Value::Null => mix(&mut h, 0),
            Value::Integer(i) => {
                mix(&mut h, 1);
                mix_u64(&mut h, i.cast_unsigned());
            }
            Value::Real(f) => {
                if f.is_finite()
                    && f.fract() == 0.0
                    && *f >= -9_223_372_036_854_775_808.0_f64
                    && *f < 9_223_372_036_854_775_808.0_f64
                {
                    #[allow(clippy::cast_possible_truncation)]
                    let i = *f as i64;
                    mix(&mut h, 1);
                    mix_u64(&mut h, i.cast_unsigned());
                } else if f.is_nan() {
                    mix(&mut h, 0);
                } else {
                    mix(&mut h, 2);
                    let bits = if *f == 0.0 {
                        0.0_f64.to_bits()
                    } else {
                        f.to_bits()
                    };
                    mix_u64(&mut h, bits);
                }
            }
            Value::Text(s) => {
                mix(&mut h, 3);
                let bytes = match spec.collation {
                    sqlite_types::Collation::Rtrim => s.trim_end_matches(' ').as_bytes(),
                    _ => s.as_bytes(),
                };
                mix_u64(&mut h, bytes.len() as u64);
                match spec.collation {
                    sqlite_types::Collation::NoCase => {
                        for &b in bytes {
                            mix(&mut h, b.to_ascii_lowercase());
                        }
                    }
                    sqlite_types::Collation::Binary | sqlite_types::Collation::Rtrim => {
                        for &b in bytes {
                            mix(&mut h, b);
                        }
                    }
                }
            }
            Value::Blob(b) => {
                mix(&mut h, 4);
                mix_u64(&mut h, b.len() as u64);
                for &byte in b {
                    mix(&mut h, byte);
                }
            }
        }
    }
    h
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn eval_index_nested_loop_join<R: QueryReader>(
    left: &PhysicalOperator,
    left_columns: &[BoundColumn],
    right_schema: &TableSchema,
    right_index: Option<&crate::schema::IndexSchema>,
    right_columns: &[BoundColumn],
    join_type: JoinType,
    lookup_keys: &[(Expr, usize)],
    covering: bool,
    residual_on: Option<&Expr>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    let mut out = Vec::new();
    for_each_index_nested_loop_match(
        left,
        left_columns,
        right_schema,
        right_index,
        right_columns,
        join_type,
        lookup_keys,
        covering,
        residual_on,
        params,
        reader,
        stats,
        &mut |combined| {
            out.push(combined.to_vec());
            Ok(())
        },
    )?;
    Ok(out)
}
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn for_each_index_nested_loop_match<R: QueryReader, F>(
    left: &PhysicalOperator,
    left_columns: &[BoundColumn],
    right_schema: &TableSchema,
    right_index: Option<&crate::schema::IndexSchema>,
    right_columns: &[BoundColumn],
    join_type: JoinType,
    lookup_keys: &[(Expr, usize)],
    covering: bool,
    residual_on: Option<&Expr>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
    on_match: &mut F,
) -> Result<(), EngineError>
where
    F: FnMut(&[Value]) -> Result<(), EngineError>,
{
    let left_rows = eval_row_stream(left, reader, params, stats)?;
    let mut joined_cols = left_columns.to_vec();
    joined_cols.extend(right_columns.iter().cloned());

    let specs = right_index.map(crate::schema::IndexSchema::specs);
    let mut ctx = ExecutorSubqueryContext {
        reader,
        params,
        stats,
        subqueries: Vec::new(),
        cache: Vec::new(),
        ctes: Vec::new(),
    };
    for lrow in &left_rows {
        probe_index_nested_loop_row(
            lrow,
            left_columns,
            right_schema,
            right_index,
            specs.as_deref(),
            right_columns.len(),
            &joined_cols,
            join_type,
            lookup_keys,
            covering,
            residual_on,
            &mut ctx,
            &[],
            on_match,
        )?;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn eval_index_range_scan<R: QueryReader>(
    schema: &TableSchema,
    index: &crate::schema::IndexSchema,
    eq_prefix: &[Expr],
    range_lower: Option<&RangeBoundExpr>,
    range_upper: Option<&RangeBoundExpr>,
    in_list: Option<&[Expr]>,
    reverse: bool,
    covering: bool,
    outer: &[OuterFrame<'_>],
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Vec<Vec<Value>>, EngineError> {
    let Some(bounds) = eval_index_seek_bounds(
        schema,
        index,
        eq_prefix,
        range_lower,
        range_upper,
        outer,
        params,
    )?
    else {
        return Ok(Vec::new());
    };

    let specs = index.specs();
    let entries = if let Some(list) = in_list {
        let probe_keys = eval_in_probe_keys(
            schema,
            index,
            bounds.eq_vals.len(),
            list,
            reverse,
            outer,
            params,
        )?;
        if probe_keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut all_entries = Vec::new();
        let mut eq_buf = bounds.eq_vals.clone();
        for key in probe_keys {
            eq_buf.push(key);
            let part = reader.seek_index_range_with_metrics(
                IndexSeekRequest {
                    root_page: index.root_page,
                    specs: &specs,
                    eq_prefix: &eq_buf,
                    range_lower: None,
                    range_upper: None,
                    reverse,
                },
                stats,
            )?;
            all_entries.extend(part);
            eq_buf.pop();
        }
        all_entries
    } else {
        reader.seek_index_range_with_metrics(
            IndexSeekRequest {
                root_page: index.root_page,
                specs: &specs,
                eq_prefix: &bounds.eq_vals,
                range_lower: bounds.lower_bound.as_ref(),
                range_upper: bounds.upper_bound.as_ref(),
                reverse,
            },
            stats,
        )?
    };

    let mut rows = Vec::with_capacity(entries.len());
    for entry in entries {
        if let Some(row) = materialize_index_entry(schema, index, &entry, covering, reader, stats)?
        {
            rows.push(row);
        }
    }
    Ok(rows)
}

pub(in crate::execution) fn materialize_index_entry<R: QueryReader>(
    schema: &TableSchema,
    index: &crate::schema::IndexSchema,
    entry: &[Value],
    covering: bool,
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<Option<Vec<Value>>, EngineError> {
    if covering {
        let mut row = vec![Value::Null; schema.columns.len()];
        for (pos, idx_col) in index.columns.iter().enumerate() {
            if let Some(col_idx) = idx_col.column_index
                && let Some(val) = entry.get(pos)
            {
                row[col_idx] = val.clone();
            }
        }
        if let Some(alias_idx) = schema.rowid_alias_index()
            && let Some(Value::Integer(rowid)) = entry.last()
        {
            row[alias_idx] = Value::Integer(*rowid);
        } else if schema.without_rowid {
            let plain_cols: Vec<Option<usize>> =
                index.columns.iter().map(|c| c.column_index).collect();
            let suffix = crate::schema::without_rowid::without_rowid_secondary_index_suffix(
                schema,
                &plain_cols,
            );
            let base = index.columns.len();
            for (offset, col_idx) in suffix.into_iter().enumerate() {
                if let Some(val) = entry.get(base + offset) {
                    row[col_idx] = val.clone();
                }
            }
        }
        Ok(Some(row))
    } else if schema.without_rowid {
        let Some(layout) = schema.without_rowid_layout() else {
            return Err(EngineError::Execution(format!(
                "missing WITHOUT ROWID layout for '{}'",
                schema.name
            )));
        };
        let pk = crate::schema::without_rowid::extract_pk_from_secondary_index_entry(
            schema, index, entry,
        )?;
        let specs = layout.index_specs();
        let mut matched = reader.seek_index_range_with_metrics(
            IndexSeekRequest {
                root_page: schema.root_page,
                specs: &specs,
                eq_prefix: &pk,
                range_lower: None,
                range_upper: None,
                reverse: false,
            },
            stats,
        )?;
        if let Some(row_entry) = matched.pop() {
            Ok(Some(
                crate::schema::without_rowid::decode_without_rowid_record(schema, &row_entry)?,
            ))
        } else {
            Ok(None)
        }
    } else if let Some(Value::Integer(rowid)) = entry.last() {
        Ok(reader
            .lookup_table_row_with_metrics(schema.root_page, *rowid, stats)?
            .map(|cell| materialize_row(schema, &cell)))
    } else {
        Ok(None)
    }
}

/// Clamps SQLite `LIMIT` and `OFFSET` integer values into `(skip, remaining)`.
///
/// Negative `OFFSET` is clamped to `0`; negative `LIMIT` means unbounded (`None`);
/// values exceeding `usize::MAX` saturate at `usize::MAX`.
#[must_use]
pub(in crate::execution) fn clamp_limit_window(
    limit: i64,
    offset: Option<i64>,
) -> (usize, Option<usize>) {
    let skip = offset.unwrap_or(0).max(0);
    let skip_u = usize::try_from(skip).unwrap_or(usize::MAX);
    let remaining = (limit >= 0).then(|| usize::try_from(limit).unwrap_or(usize::MAX));
    (skip_u, remaining)
}

/// Evaluates `LIMIT` and optional `OFFSET` expressions and clamps them via [`clamp_limit_window`].
pub(in crate::execution) fn eval_limit_window(
    limit: &Expr,
    offset: Option<&Expr>,
    params: &[Value],
) -> Result<(usize, Option<usize>), EngineError> {
    let skip = match offset {
        Some(expr) => Some(eval_limit_int(expr, "OFFSET", params)?),
        None => None,
    };
    let take_limit = eval_limit_int(limit, "LIMIT", params)?;
    Ok(clamp_limit_window(take_limit, skip))
}

pub(in crate::execution) fn eval_limit_int(
    expr: &Expr,
    clause: &str,
    params: &[Value],
) -> Result<i64, EngineError> {
    match eval_expr_with_params(expr, &[], &[], &[], params)? {
        Value::Integer(n) => Ok(n),
        Value::Text(s) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| EngineError::Execution(format!("datatype mismatch in {clause} clause"))),
        _ => Err(EngineError::Execution(format!(
            "datatype mismatch in {clause} clause"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::clamp_limit_window;

    #[test]
    fn clamp_limit_window_handles_zero_negative_and_i64_max() {
        assert_eq!(clamp_limit_window(0, None), (0, Some(0)));
        assert_eq!(clamp_limit_window(0, Some(-5)), (0, Some(0)));
        assert_eq!(clamp_limit_window(-1, None), (0, None));
        assert_eq!(clamp_limit_window(-10, Some(-3)), (0, None));
        assert_eq!(clamp_limit_window(-1, Some(7)), (7, None));
        assert_eq!(
            clamp_limit_window(i64::MAX, Some(i64::MAX)),
            (
                usize::try_from(i64::MAX).unwrap_or(usize::MAX),
                Some(usize::try_from(i64::MAX).unwrap_or(usize::MAX)),
            )
        );
        assert_eq!(clamp_limit_window(i64::MIN, Some(i64::MIN)), (0, None));
    }
}
