use super::{
    BTreeSet, Collation, CompoundOp, EngineError, ExecutionStats, ExecutorSubqueryContext, Expr,
    Literal, MAX_RECURSIVE_CTE_ITERATIONS, MAX_RECURSIVE_CTE_ROWS, OrderByItem, OuterFrame,
    PhysicalCte, PhysicalOperator, ProjectedColumn, QueryReader, QueryResult, SqliteGroupKey,
    SubqueryEnv, Value, apply_limit, compare_sort_keys, deduplicate_rows, deduplicate_rows_ordered,
    eval_aggregate_with_sq, eval_limit_window, eval_projection_with_ctx, eval_row_stream_with_ctx,
    eval_sort_with_ctx, eval_streaming_aggregate, eval_streaming_index_aggregate,
    eval_streaming_index_join_aggregate, eval_streaming_index_projection,
    eval_streaming_projection, eval_streaming_rowid_projection, eval_streaming_sort,
    unwrap_index_scan_with_filter, unwrap_rowid_scan_with_filter, unwrap_table_scan_with_filter,
};

#[allow(clippy::too_many_lines)]
pub(super) fn eval_physical_query<R: QueryReader>(
    op: &PhysicalOperator,
    reader: &mut R,
    params: &[Value],
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let mut ctx = ExecutorSubqueryContext {
        reader,
        params,
        stats,
        subqueries: Vec::new(),
        cache: Vec::new(),
        ctes: Vec::new(),
    };
    eval_physical_query_with_ctx(op, &mut ctx, &[])
}

#[allow(clippy::too_many_lines)]
pub(in crate::execution) fn eval_physical_query_with_ctx<R: QueryReader>(
    op: &PhysicalOperator,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
) -> Result<QueryResult, EngineError> {
    match op {
        PhysicalOperator::SubqueryScope { input, subqueries } => {
            let prev_len = ctx.subqueries.len();
            ctx.subqueries.extend(subqueries.iter().cloned());
            ctx.cache.resize(ctx.subqueries.len(), None);
            let res = eval_physical_query_with_ctx(input, ctx, outer);
            ctx.subqueries.truncate(prev_len);
            ctx.cache.truncate(prev_len);
            res
        }
        PhysicalOperator::WithCtes { ctes, input } => {
            let prev_ctes_len = ctx.ctes.len();
            for cte in ctes {
                let rows = eval_cte_rows(cte, ctx)?;
                ctx.ctes.push((cte.name.clone(), rows));
            }
            let res = eval_physical_query_with_ctx(input, ctx, outer);
            ctx.ctes.truncate(prev_ctes_len);
            res
        }
        PhysicalOperator::Compound {
            left,
            op,
            right,
            output_columns,
            order_by,
            limit,
            offset,
        } => {
            let left_res = eval_physical_query_with_ctx(left, ctx, outer)?;
            let right_res = eval_physical_query_with_ctx(right, ctx, outer)?;
            let mut rows = apply_compound_set_op(left_res.rows, *op, right_res.rows)?;
            if !order_by.is_empty() {
                sort_compound_rows(&mut rows, output_columns, order_by, ctx.stats)?;
            }
            if let Some(lim_expr) = limit {
                let (skip_u, take_u) = eval_limit_window(lim_expr, offset.as_ref(), ctx.params)?;
                rows = slice_rows(rows, skip_u, take_u);
            }
            Ok(QueryResult {
                columns: output_columns.iter().map(|c| c.name.clone()).collect(),
                rows,
            })
        }
        PhysicalOperator::Limit {
            input,
            limit,
            offset,
        } => eval_limit_operator(input, limit, offset.as_ref(), ctx, outer),
        PhysicalOperator::Projection {
            input,
            row_columns,
            columns,
        } => {
            if !ctx.has_active_scope(outer) && !input_needs_materialized_row(input) {
                if let Some((schema, filter)) = unwrap_table_scan_with_filter(input) {
                    return eval_streaming_projection(
                        schema,
                        filter,
                        row_columns,
                        columns,
                        None,
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
                    );
                }
                if let Some((scan, filter)) = unwrap_rowid_scan_with_filter(input) {
                    return eval_streaming_rowid_projection(
                        &scan,
                        filter,
                        row_columns,
                        columns,
                        None,
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
                    );
                }
                if let Some((scan, filter)) = unwrap_index_scan_with_filter(input) {
                    return eval_streaming_index_projection(
                        &scan,
                        filter,
                        row_columns,
                        columns,
                        None,
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
                    );
                }
            }
            let stream_rows = eval_row_stream_with_ctx(input, ctx, outer)?;
            eval_projection_with_ctx(stream_rows, row_columns, columns, ctx, outer)
        }
        PhysicalOperator::Sort {
            input,
            row_columns,
            order_by,
            projections,
        } => {
            if !ctx.has_active_scope(outer)
                && !input_needs_materialized_row(input)
                && let Some((schema, filter)) = unwrap_table_scan_with_filter(input)
            {
                return eval_streaming_sort(
                    schema,
                    filter,
                    row_columns,
                    order_by,
                    projections,
                    None,
                    ctx.params,
                    ctx.reader,
                    ctx.stats,
                );
            }
            let stream_rows = eval_row_stream_with_ctx(input, ctx, outer)?;
            eval_sort_with_ctx(
                stream_rows,
                row_columns,
                order_by,
                projections,
                None,
                ctx,
                outer,
            )
        }
        PhysicalOperator::Aggregate {
            input,
            row_columns,
            group_by,
            aggregates,
            having,
            projections,
            order_by,
        } => {
            if !ctx.has_active_scope(outer) && !input_needs_materialized_row(input) {
                if let Some((schema, filter)) = unwrap_table_scan_with_filter(input) {
                    return eval_streaming_aggregate(
                        schema,
                        filter,
                        row_columns,
                        group_by,
                        aggregates,
                        having.as_ref(),
                        projections,
                        order_by,
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
                    );
                }
                if let Some((scan, filter)) = unwrap_index_scan_with_filter(input)
                    && scan.covering
                {
                    return eval_streaming_index_aggregate(
                        &scan,
                        filter,
                        row_columns,
                        group_by,
                        aggregates,
                        having.as_ref(),
                        projections,
                        order_by,
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
                    );
                }
                if ctx.ctes.is_empty()
                    && let PhysicalOperator::IndexNestedLoopJoin {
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
                    } = input.as_ref()
                {
                    return eval_streaming_index_join_aggregate(
                        left,
                        left_columns,
                        right_schema,
                        right_index.as_ref(),
                        right_columns,
                        *join_type,
                        lookup_keys,
                        *covering,
                        residual_on.as_ref(),
                        row_columns,
                        group_by,
                        aggregates,
                        having.as_ref(),
                        projections,
                        order_by,
                        ctx.params,
                        ctx.reader,
                        ctx.stats,
                    );
                }
            }
            let rows = eval_row_stream_with_ctx(input, ctx, outer)?;
            let params = ctx.params;
            let mut stats_placeholder = std::mem::take(ctx.stats);
            let sq = if ctx.has_active_scope(outer) {
                Some(SubqueryEnv { driver: ctx, outer })
            } else {
                None
            };
            let res = eval_aggregate_with_sq(
                &rows,
                row_columns,
                group_by,
                aggregates,
                having.as_ref(),
                projections,
                order_by,
                params,
                &mut stats_placeholder,
                sq,
            );
            *ctx.stats = stats_placeholder;
            res
        }
        PhysicalOperator::Window {
            input,
            row_columns,
            aggregate,
            windows,
            projections,
            order_by,
        } => {
            let rows = eval_row_stream_with_ctx(input, ctx, outer)?;
            let params = ctx.params;
            let mut stats_placeholder = std::mem::take(ctx.stats);
            let sq = if ctx.has_active_scope(outer) {
                Some(SubqueryEnv { driver: ctx, outer })
            } else {
                None
            };
            let res = crate::execution::window::eval_window_with_sq(
                rows,
                row_columns,
                aggregate.as_ref(),
                windows,
                projections,
                order_by,
                params,
                &mut stats_placeholder,
                sq,
            );
            *ctx.stats = stats_placeholder;
            res
        }
        PhysicalOperator::Distinct { input } => {
            let mut result = eval_physical_query_with_ctx(input, ctx, outer)?;
            let colls: Vec<_> = match input.as_ref() {
                PhysicalOperator::Projection {
                    columns: projections,
                    row_columns,
                    ..
                }
                | PhysicalOperator::Aggregate {
                    projections,
                    row_columns,
                    ..
                }
                | PhysicalOperator::Sort {
                    projections,
                    row_columns,
                    ..
                } => projections
                    .iter()
                    .map(|p| crate::planner::plan::infer_expr_collation(&p.expr, row_columns))
                    .collect(),
                _ => Vec::new(),
            };
            result.rows = if colls.iter().any(|c| *c != sqlite_types::Collation::Binary) {
                let rows = &result.rows;
                crate::execution::check_operator_memory(
                    "Distinct",
                    rows.len().saturating_mul(2 * std::mem::size_of::<usize>()),
                )?;
                let mut ids: Vec<_> = (0..rows.len()).collect();
                let cmp = |i: usize, j: usize| {
                    rows[i]
                        .iter()
                        .zip(&rows[j])
                        .zip(&colls)
                        .map(|((x, y), c)| x.as_ref().sqlite_cmp_collation(y.as_ref(), *c))
                        .find(|x| !x.is_eq())
                        .unwrap_or(std::cmp::Ordering::Equal)
                };
                ids.sort_by(|i, j| cmp(*i, *j));
                ids.dedup_by(|i, j| cmp(*i, *j).is_eq());
                ids.sort_unstable();
                ids.into_iter()
                    .map(|i| std::mem::take(&mut result.rows[i]))
                    .collect()
            } else if operator_preserves_order(input) {
                deduplicate_rows_ordered(result.rows)?
            } else {
                deduplicate_rows(result.rows)?
            };
            Ok(result)
        }
        PhysicalOperator::ConstantRow
        | PhysicalOperator::TableScan { .. }
        | PhysicalOperator::RowidScan { .. }
        | PhysicalOperator::IndexRangeScan { .. }
        | PhysicalOperator::NestedLoopJoin { .. }
        | PhysicalOperator::IndexNestedLoopJoin { .. }
        | PhysicalOperator::HashJoin { .. }
        | PhysicalOperator::Filter { .. }
        | PhysicalOperator::SubqueryScan { .. }
        | PhysicalOperator::Rows(_)
        | PhysicalOperator::CteScan { .. } => {
            unreachable!(
                "scan, join, and filter operators always feed Projection, Sort, or Aggregate"
            )
        }
    }
}

pub(super) fn eval_cte_rows<R: QueryReader>(
    cte: &PhysicalCte,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
) -> Result<Vec<Vec<Value>>, EngineError> {
    if !cte.recursive {
        return eval_physical_query_with_ctx(&cte.op, ctx, &[]).map(|r| r.rows);
    }
    let PhysicalOperator::Compound {
        left: anchor,
        op,
        right: recursive_term,
        output_columns,
        order_by,
        limit,
        offset,
    } = &cte.op
    else {
        return eval_physical_query_with_ctx(&cte.op, ctx, &[]).map(|r| r.rows);
    };

    let mut working = eval_physical_query_with_ctx(anchor, ctx, &[])?.rows;
    let is_union_distinct = *op == CompoundOp::Union;
    let mut seen: BTreeSet<SqliteGroupKey> = BTreeSet::new();
    let mut all_rows = Vec::new();
    if is_union_distinct {
        for row in working.drain(..) {
            if seen.insert(SqliteGroupKey(row.clone())) {
                all_rows.push(row);
            }
        }
        working.clone_from(&all_rows);
    } else {
        all_rows.extend(working.iter().cloned());
    }

    let cte_slot = ctx.ctes.len();
    ctx.ctes.push((cte.name.clone(), Vec::new()));

    for iter in 0..MAX_RECURSIVE_CTE_ITERATIONS {
        crate::runtime::tick()?;
        if iter >= crate::runtime::limits().max_cte_depth {
            return Err(EngineError::TooBig);
        }
        if working.is_empty() {
            break;
        }
        ctx.ctes[cte_slot].1 = working;
        let next_res = eval_physical_query_with_ctx(recursive_term, ctx, &[]);
        let next_rows = match next_res {
            Ok(r) => r.rows,
            Err(e) => {
                ctx.ctes.truncate(cte_slot);
                return Err(e);
            }
        };

        let mut new_rows = Vec::new();
        if is_union_distinct {
            for row in next_rows {
                if seen.insert(SqliteGroupKey(row.clone())) {
                    new_rows.push(row);
                }
            }
        } else {
            new_rows = next_rows;
        }

        if all_rows.len().saturating_add(new_rows.len()) > MAX_RECURSIVE_CTE_ROWS {
            ctx.ctes.truncate(cte_slot);
            return Err(EngineError::Execution(format!(
                "recursive CTE '{}' exceeded maximum row limit ({MAX_RECURSIVE_CTE_ROWS})",
                cte.name
            )));
        }
        all_rows.extend(new_rows.iter().cloned());
        working = new_rows;

        if iter + 1 == MAX_RECURSIVE_CTE_ITERATIONS && !working.is_empty() {
            ctx.ctes.truncate(cte_slot);
            return Err(EngineError::Execution(format!(
                "recursive CTE '{}' exceeded maximum iteration limit ({MAX_RECURSIVE_CTE_ITERATIONS})",
                cte.name
            )));
        }
    }

    ctx.ctes.truncate(cte_slot);

    if !order_by.is_empty() {
        sort_compound_rows(&mut all_rows, output_columns, order_by, ctx.stats)?;
    }
    if let Some(lim_expr) = limit {
        let (skip_u, take_u) = eval_limit_window(lim_expr, offset.as_ref(), ctx.params)?;
        all_rows = slice_rows(all_rows, skip_u, take_u);
    }

    Ok(all_rows)
}

pub(super) fn apply_compound_set_op(
    mut left: Vec<Vec<Value>>,
    op: CompoundOp,
    right: Vec<Vec<Value>>,
) -> Result<Vec<Vec<Value>>, EngineError> {
    match op {
        CompoundOp::UnionAll => {
            left.extend(right);
            Ok(left)
        }
        CompoundOp::Union => {
            left.extend(right);
            deduplicate_rows(left)
        }
        CompoundOp::Intersect => {
            let right_set: BTreeSet<SqliteGroupKey> =
                right.into_iter().map(SqliteGroupKey).collect();
            let filtered: Vec<Vec<Value>> = left
                .into_iter()
                .filter(|r| right_set.contains(&SqliteGroupKey(r.clone())))
                .collect();
            deduplicate_rows(filtered)
        }
        CompoundOp::Except => {
            let right_set: BTreeSet<SqliteGroupKey> =
                right.into_iter().map(SqliteGroupKey).collect();
            let filtered: Vec<Vec<Value>> = left
                .into_iter()
                .filter(|r| !right_set.contains(&SqliteGroupKey(r.clone())))
                .collect();
            deduplicate_rows(filtered)
        }
    }
}

pub(super) fn sort_compound_rows(
    rows: &mut Vec<Vec<Value>>,
    output_columns: &[ProjectedColumn],
    order_by: &[OrderByItem],
    stats: &mut ExecutionStats,
) -> Result<(), EngineError> {
    let mut col_indices = Vec::with_capacity(order_by.len());
    let mut collations = Vec::with_capacity(order_by.len());
    for item in order_by {
        let mut coll = Collation::Binary;
        let mut inner = &item.expr;
        while let Expr::Collate { expr, collation } = inner {
            coll = crate::schema::table::parse_collation_name(
                Some(collation.as_str()),
                Collation::Binary,
            )?;
            inner = expr;
        }
        let idx = match inner {
            Expr::Literal(Literal::Integer(pos)) => usize::try_from(*pos - 1).map_err(|_| {
                EngineError::Execution("compound ORDER BY position out of range".to_owned())
            })?,
            Expr::Column { table: None, name } => output_columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| {
                    EngineError::Execution(format!("unknown ORDER BY column '{name}'"))
                })?,
            _ => {
                return Err(EngineError::Execution(
                    "unsupported compound ORDER BY expression".to_owned(),
                ));
            }
        };
        if idx >= output_columns.len() {
            return Err(EngineError::Execution(
                "compound ORDER BY position out of range".to_owned(),
            ));
        }
        col_indices.push(idx);
        collations.push(coll);
    }

    let mut sorter = crate::execution::spill::sort::ExternalSorter::new(
        order_by.to_vec(),
        collations,
        None,
        crate::execution::current_spill_config(),
        crate::execution::current_spill_tracker(),
    );
    for row in rows.drain(..) {
        let keys = col_indices
            .iter()
            .map(|&idx| row.get(idx).cloned().unwrap_or(Value::Null))
            .collect();
        sorter.push(row, keys)?;
    }
    *rows = sorter.finish_into_rows(stats)?;
    let _ = compare_sort_keys;
    Ok(())
}

#[allow(clippy::too_many_lines)]
pub(super) fn eval_limit_operator<R: QueryReader>(
    input: &PhysicalOperator,
    limit: &Expr,
    offset: Option<&Expr>,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
) -> Result<QueryResult, EngineError> {
    let params = ctx.params;
    if !ctx.has_active_scope(outer) {
        if let PhysicalOperator::Projection {
            input: proj_input,
            row_columns,
            columns,
        } = input
            && !input_needs_materialized_row(proj_input)
        {
            if let Some((schema, filter)) = unwrap_table_scan_with_filter(proj_input) {
                let window = eval_limit_window(limit, offset, params)?;
                return eval_streaming_projection(
                    schema,
                    filter,
                    row_columns,
                    columns,
                    Some(window),
                    params,
                    ctx.reader,
                    ctx.stats,
                );
            }
            if let Some((scan, filter)) = unwrap_rowid_scan_with_filter(proj_input) {
                let window = eval_limit_window(limit, offset, params)?;
                return eval_streaming_rowid_projection(
                    &scan,
                    filter,
                    row_columns,
                    columns,
                    Some(window),
                    params,
                    ctx.reader,
                    ctx.stats,
                );
            }
            if let Some((scan, filter)) = unwrap_index_scan_with_filter(proj_input) {
                let window = eval_limit_window(limit, offset, params)?;
                return eval_streaming_index_projection(
                    &scan,
                    filter,
                    row_columns,
                    columns,
                    Some(window),
                    params,
                    ctx.reader,
                    ctx.stats,
                );
            }
        }
        if let PhysicalOperator::Sort {
            input: sort_input,
            row_columns,
            order_by,
            projections,
        } = input
        {
            let (skip_u, take_u) = eval_limit_window(limit, offset, params)?;
            if take_u == Some(0) {
                return Ok(QueryResult {
                    columns: projections.iter().map(|c| c.name.clone()).collect(),
                    rows: Vec::new(),
                });
            }
            let top_n = take_u.map(|l| skip_u.saturating_add(l));
            let mut result = if !input_needs_materialized_row(sort_input)
                && let Some((schema, filter)) = unwrap_table_scan_with_filter(sort_input)
            {
                eval_streaming_sort(
                    schema,
                    filter,
                    row_columns,
                    order_by,
                    projections,
                    top_n,
                    params,
                    ctx.reader,
                    ctx.stats,
                )?
            } else {
                let rows = eval_row_stream_with_ctx(sort_input, ctx, outer)?;
                eval_sort_with_ctx(rows, row_columns, order_by, projections, top_n, ctx, outer)?
            };
            if skip_u > 0 {
                result.rows = result.rows.into_iter().skip(skip_u).collect();
            }
            if let Some(l) = take_u {
                result.rows.truncate(l);
            }
            return Ok(result);
        }
    }
    if let Some(columns) = operator_output_columns(input)
        && is_row_streamable_for_limit(input)
    {
        let (skip_u, remaining) = eval_limit_window(limit, offset, ctx.params)?;
        if remaining == Some(0) {
            return Ok(QueryResult {
                columns,
                rows: Vec::new(),
            });
        }
        let child_hint = remaining.map_or(64, |rem| skip_u.saturating_add(rem).clamp(1, 64));
        let (inner_op, prev_sq_len) = match input {
            PhysicalOperator::SubqueryScope {
                input: inner,
                subqueries,
            } => {
                let prev = ctx.subqueries.len();
                ctx.subqueries.extend(subqueries.iter().cloned());
                ctx.cache.resize(ctx.subqueries.len(), None);
                (inner.as_ref(), Some(prev))
            }
            _ => (input, None),
        };
        let stream_res = (|| {
            let mut stream = super::stream::build_row_stream(inner_op, ctx, outer, child_hint)?;
            for _ in 0..skip_u {
                if stream.next_row(ctx)?.is_none() {
                    return Ok(QueryResult {
                        columns: columns.clone(),
                        rows: Vec::new(),
                    });
                }
            }
            let mut rows = Vec::with_capacity(remaining.unwrap_or(0).min(1024));
            let mut left = remaining;
            while left != Some(0) {
                let Some(row) = stream.next_row(ctx)? else {
                    break;
                };
                rows.push(row);
                if let Some(rem) = &mut left {
                    *rem = rem.saturating_sub(1);
                }
            }
            Ok(QueryResult {
                columns: columns.clone(),
                rows,
            })
        })();
        if let Some(prev) = prev_sq_len {
            ctx.subqueries.truncate(prev);
            ctx.cache.truncate(prev);
        }
        return stream_res;
    }

    let result = eval_physical_query_with_ctx(input, ctx, outer)?;
    apply_limit(result, limit, offset, ctx.params)
}

pub(super) fn operator_output_columns(op: &PhysicalOperator) -> Option<Vec<String>> {
    match op {
        PhysicalOperator::SubqueryScope { input, .. }
        | PhysicalOperator::WithCtes { input, .. }
        | PhysicalOperator::Distinct { input }
        | PhysicalOperator::Limit { input, .. } => operator_output_columns(input),
        PhysicalOperator::Projection { columns, .. } => {
            Some(columns.iter().map(|c| c.name.clone()).collect())
        }
        PhysicalOperator::Sort { projections, .. }
        | PhysicalOperator::Aggregate { projections, .. }
        | PhysicalOperator::Window { projections, .. } => {
            Some(projections.iter().map(|c| c.name.clone()).collect())
        }
        PhysicalOperator::Compound { output_columns, .. } => {
            Some(output_columns.iter().map(|c| c.name.clone()).collect())
        }
        _ => None,
    }
}

fn input_needs_materialized_row(op: &PhysicalOperator) -> bool {
    match op {
        PhysicalOperator::TableScan { schema, .. }
        | PhysicalOperator::RowidScan { schema, .. }
        | PhysicalOperator::IndexRangeScan { schema, .. } => {
            schema.strict || schema.has_virtual_columns()
        }
        PhysicalOperator::Filter { input, .. } => input_needs_materialized_row(input),
        _ => false,
    }
}

pub(super) fn is_row_streamable_for_limit(op: &PhysicalOperator) -> bool {
    match op {
        PhysicalOperator::SubqueryScope { input, .. } | PhysicalOperator::Limit { input, .. } => {
            is_row_streamable_for_limit(input)
        }
        PhysicalOperator::Projection { .. } => true,
        _ => false,
    }
}

pub(super) fn slice_rows(
    rows: Vec<Vec<Value>>,
    skip: usize,
    take: Option<usize>,
) -> Vec<Vec<Value>> {
    let iter = rows.into_iter().skip(skip);
    match take {
        Some(n) => iter.take(n).collect(),
        None => iter.collect(),
    }
}

fn operator_preserves_order(op: &PhysicalOperator) -> bool {
    match op {
        PhysicalOperator::Sort { .. } | PhysicalOperator::IndexRangeScan { .. } => true,
        PhysicalOperator::Window { order_by, .. } => !order_by.is_empty(),
        PhysicalOperator::Projection { input, .. }
        | PhysicalOperator::Filter { input, .. }
        | PhysicalOperator::SubqueryScope { input, .. } => operator_preserves_order(input),
        _ => false,
    }
}
