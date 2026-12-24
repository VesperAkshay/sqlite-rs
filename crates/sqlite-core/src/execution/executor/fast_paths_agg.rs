use super::{
    AggregateBinding, BoundColumn, Cell, CompiledFilter, EngineError, ExecutionStats,
    ExecutorSubqueryContext, Expr, IndexColumnSpec, IndexSeekRequest, JoinType, LazyTableRow,
    OrderByItem, OuterFrame, PhysicalOperator, ProjectedColumn, QueryReader, QueryResult,
    RecordScratch, ScanControl, StreamingAggregator, SubqueryEnv, TableSchema, Value,
    apply_value_affinity, collect_expr_required_cols, compute_aggregate_needed_cols,
    eval_bound_expr_ref, eval_bound_expr_with_params, eval_bound_expr_with_sq, eval_row_stream,
    expr_has_column_ref, for_each_index_nested_loop_match, is_plain_count_all, is_truthy,
    materialize_row_owned, max_record_cols_needed, parse_filtered_record,
    resolve_bound_column_index, resolve_order_by_collations,
};

#[allow(clippy::too_many_arguments)]
pub(super) fn eval_streaming_projection<R: QueryReader>(
    schema: &TableSchema,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    columns: &[ProjectedColumn],
    limit_window: Option<(usize, Option<usize>)>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    let rowid_alias = schema.rowid_alias_index();
    let filter_has_pseudo =
        filter.is_some_and(|pred| super::dml::expr_references_pseudo_rowid(pred, schema));

    let mut filter_needed = vec![false; row_columns.len()];
    if let Some(pred) = filter
        && !filter_has_pseudo
    {
        collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
    }
    let filter_max_cols = if filter_has_pseudo {
        schema.columns.len()
    } else {
        max_record_cols_needed(&filter_needed, rowid_alias)
    };

    let proj_has_pseudo: Vec<bool> = columns
        .iter()
        .map(|p| super::dml::expr_references_pseudo_rowid(&p.expr, schema))
        .collect();
    let any_proj_pseudo = proj_has_pseudo.iter().any(|&b| b);
    let mut all_needed = filter_needed;
    for (proj, &has_pseudo) in columns.iter().zip(&proj_has_pseudo) {
        if !has_pseudo {
            collect_expr_required_cols(&proj.expr, row_columns, &mut all_needed)?;
        }
    }
    let all_max_cols = if filter_has_pseudo || any_proj_pseudo {
        schema.columns.len()
    } else {
        max_record_cols_needed(&all_needed, rowid_alias)
    };

    let mut rows = Vec::new();
    let mut skipped = 0_usize;
    let (skip_target, take_limit) = limit_window.unwrap_or((0, None));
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
            let eff_pred = super::dml::substitute_pseudo_rowid_expr(pred, schema, rowid);
            let lazy_f = LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
            let pass = eval_bound_expr_ref(&eff_pred, row_columns, &lazy_f, &[], &[], params)?;
            if !super::is_truthy_ref(pass.as_ref()) {
                return Ok(ScanControl::Continue);
            }
        }

        if skipped < skip_target {
            skipped += 1;
            return Ok(ScanControl::Continue);
        }

        let lazy = LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
        let mut projected = Vec::with_capacity(columns.len());
        for (proj, &has_pseudo) in columns.iter().zip(&proj_has_pseudo) {
            let eff_storage = has_pseudo
                .then(|| super::dml::substitute_pseudo_rowid_expr(&proj.expr, schema, rowid));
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
    reader.visit_table_stream_with_metrics(schema.root_page, stats, &mut on_row)?;

    stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
    stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

pub(super) fn collect_cols_with_aliases(
    expr: &Expr,
    row_columns: &[BoundColumn],
    aliases: &[&str],
    needed: &mut [bool],
) -> Result<(), EngineError> {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Raise(_) => Ok(()),
        Expr::Column { table, name } => {
            if table.is_none() && aliases.iter().any(|a| a.eq_ignore_ascii_case(name)) {
                return Ok(());
            }
            let idx = resolve_bound_column_index(table.as_deref(), name, row_columns)?;
            if let Some(slot) = needed.get_mut(idx) {
                *slot = true;
            }
            Ok(())
        }
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } | Expr::Cast { expr, .. } => {
            collect_cols_with_aliases(expr, row_columns, aliases, needed)
        }
        Expr::Binary { left, right, .. } => {
            collect_cols_with_aliases(left, row_columns, aliases, needed)?;
            collect_cols_with_aliases(right, row_columns, aliases, needed)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_cols_with_aliases(expr, row_columns, aliases, needed)?;
            collect_cols_with_aliases(low, row_columns, aliases, needed)?;
            collect_cols_with_aliases(high, row_columns, aliases, needed)
        }
        Expr::InList { expr, list, .. } => {
            collect_cols_with_aliases(expr, row_columns, aliases, needed)?;
            for item in list {
                collect_cols_with_aliases(item, row_columns, aliases, needed)?;
            }
            Ok(())
        }
        Expr::InSubquery { expr, .. } => {
            collect_cols_with_aliases(expr, row_columns, aliases, needed)?;
            needed.fill(true);
            Ok(())
        }
        Expr::Exists { .. } | Expr::ScalarSubquery(_) | Expr::Window(_) => {
            needed.fill(true);
            Ok(())
        }
        Expr::Function { args, filter, .. } => {
            for arg in args {
                collect_cols_with_aliases(arg, row_columns, aliases, needed)?;
            }
            if let Some(pred) = filter {
                collect_cols_with_aliases(pred, row_columns, aliases, needed)?;
            }
            Ok(())
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op) = operand {
                collect_cols_with_aliases(op, row_columns, aliases, needed)?;
            }
            for (w, t) in when_clauses {
                collect_cols_with_aliases(w, row_columns, aliases, needed)?;
                collect_cols_with_aliases(t, row_columns, aliases, needed)?;
            }
            if let Some(el) = else_clause {
                collect_cols_with_aliases(el, row_columns, aliases, needed)?;
            }
            Ok(())
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            collect_cols_with_aliases(expr, row_columns, aliases, needed)?;
            collect_cols_with_aliases(pattern, row_columns, aliases, needed)?;
            if let Some(esc) = escape {
                collect_cols_with_aliases(esc, row_columns, aliases, needed)?;
            }
            Ok(())
        }
        Expr::RowValue(items) => {
            for item in items {
                collect_cols_with_aliases(item, row_columns, aliases, needed)?;
            }
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn eval_streaming_sort<R: QueryReader>(
    schema: &TableSchema,
    filter: Option<&Expr>,
    row_columns: &[BoundColumn],
    order_by: &[OrderByItem],
    projections: &[ProjectedColumn],
    top_n: Option<usize>,
    params: &[Value],
    reader: &mut R,
    stats: &mut ExecutionStats,
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = projections.iter().map(|c| c.name.clone()).collect();
    if top_n == Some(0) {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    }
    let collations = resolve_order_by_collations(row_columns, projections, order_by);
    let alias_names: Vec<&str> = projections.iter().map(|p| p.name.as_str()).collect();
    let rowid_alias = schema.rowid_alias_index();

    let filter_has_pseudo =
        filter.is_some_and(|pred| super::dml::expr_references_pseudo_rowid(pred, schema));
    let proj_has_pseudo: Vec<bool> = projections
        .iter()
        .map(|p| super::dml::expr_references_pseudo_rowid(&p.expr, schema))
        .collect();
    let order_has_pseudo: Vec<bool> = order_by
        .iter()
        .map(|item| {
            let is_alias = matches!(
                &item.expr,
                Expr::Column { table: None, name }
                    if alias_names.iter().any(|a| a.eq_ignore_ascii_case(name))
            );
            !is_alias && super::dml::expr_references_pseudo_rowid(&item.expr, schema)
        })
        .collect();
    let any_pseudo = filter_has_pseudo
        || proj_has_pseudo.iter().any(|&b| b)
        || order_has_pseudo.iter().any(|&b| b);

    let mut filter_needed = vec![false; row_columns.len()];
    if let Some(pred) = filter
        && !filter_has_pseudo
    {
        collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
    }
    let filter_max_cols = if filter_has_pseudo {
        schema.columns.len()
    } else {
        max_record_cols_needed(&filter_needed, rowid_alias)
    };

    let mut all_needed = filter_needed;
    for (proj, &has_pseudo) in projections.iter().zip(&proj_has_pseudo) {
        if !has_pseudo {
            collect_expr_required_cols(&proj.expr, row_columns, &mut all_needed)?;
        }
    }
    for (item, &has_pseudo) in order_by.iter().zip(&order_has_pseudo) {
        if !has_pseudo {
            collect_cols_with_aliases(&item.expr, row_columns, &alias_names, &mut all_needed)?;
        }
    }
    let all_max_cols = if any_pseudo {
        schema.columns.len()
    } else {
        max_record_cols_needed(&all_needed, rowid_alias)
    };

    let mut sorter = crate::execution::spill::sort::ExternalSorter::new(
        order_by.to_vec(),
        collations,
        top_n,
        crate::execution::current_spill_config(),
        crate::execution::current_spill_tracker(),
    );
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
            let eff_pred = super::dml::substitute_pseudo_rowid_expr(pred, schema, rowid);
            let lazy_f = LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
            let cond = eval_bound_expr_ref(&eff_pred, row_columns, &lazy_f, &[], &[], params)?;
            if !super::is_truthy_ref(cond.as_ref()) {
                return Ok(ScanControl::Continue);
            }
        }

        let lazy = LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
        let mut projected = Vec::with_capacity(projections.len());
        for (proj, &has_pseudo) in projections.iter().zip(&proj_has_pseudo) {
            let eff_storage = has_pseudo
                .then(|| super::dml::substitute_pseudo_rowid_expr(&proj.expr, schema, rowid));
            let eff_expr = eff_storage.as_ref().unwrap_or(&proj.expr);
            let val = eval_bound_expr_ref(eff_expr, row_columns, &lazy, &[], &[], params)?;
            projected.push(val.into_owned_counted(&mut owned_allocs));
        }
        let aliases: Vec<(&str, &Value)> = projections
            .iter()
            .zip(&projected)
            .map(|(p, val)| (p.name.as_str(), val))
            .collect();
        let mut sort_keys = Vec::with_capacity(order_by.len());
        for (item, &has_pseudo) in order_by.iter().zip(&order_has_pseudo) {
            let eff_storage = has_pseudo
                .then(|| super::dml::substitute_pseudo_rowid_expr(&item.expr, schema, rowid));
            let eff_expr = eff_storage.as_ref().unwrap_or(&item.expr);
            let val = eval_bound_expr_ref(eff_expr, row_columns, &lazy, &aliases, &[], params)?;
            sort_keys.push(val.into_owned_counted(&mut owned_allocs));
        }
        sorter.push(projected, sort_keys)?;
        Ok(ScanControl::Continue)
    };
    reader.visit_table_stream_with_metrics(schema.root_page, stats, &mut on_row)?;

    stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
    stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
    let rows = sorter.finish_into_rows(stats)?;
    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn eval_streaming_aggregate<R: QueryReader>(
    schema: &TableSchema,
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
    if filter.is_none()
        && !schema.without_rowid
        && group_by.is_empty()
        && having.is_none()
        && order_by.is_empty()
        && !aggregates.is_empty()
        && aggregates.iter().all(is_plain_count_all)
        && !projections.iter().any(|p| expr_has_column_ref(&p.expr))
    {
        let total = reader.count_table_rows_with_metrics(schema.root_page, stats)?;
        let count_val = Value::Integer(i64::try_from(total).unwrap_or(i64::MAX));
        let bindings: Vec<AggregateBinding<'_>> = aggregates
            .iter()
            .map(|expr| AggregateBinding {
                expr,
                value: &count_val,
            })
            .collect();
        let headers: Vec<String> = projections.iter().map(|c| c.name.clone()).collect();
        let mut row = Vec::with_capacity(projections.len());
        for proj in projections {
            row.push(eval_bound_expr_with_params(
                &proj.expr,
                row_columns,
                &[],
                &[],
                &bindings,
                params,
            )?);
        }
        return Ok(QueryResult {
            columns: headers,
            rows: vec![row],
        });
    }

    let rowid_alias = schema.rowid_alias_index();
    let mut filter_needed = vec![false; row_columns.len()];
    if let Some(pred) = filter {
        collect_expr_required_cols(pred, row_columns, &mut filter_needed)?;
    }
    let filter_max_cols = max_record_cols_needed(&filter_needed, rowid_alias);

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
    let all_max_cols = max_record_cols_needed(&all_needed, rowid_alias);

    let mut aggregator = StreamingAggregator::new(
        row_columns,
        group_by,
        aggregates,
        having,
        projections,
        order_by,
    )?;
    let mut scratch = RecordScratch::new();
    let decoded_cell = Cell::new(0_u64);
    let mut owned_allocs = 0_u64;
    let compiled_filter = filter
        .map(|pred| CompiledFilter::compile(pred, row_columns, params))
        .transpose()?;

    if let Some(agg_col) = aggregator.single_scalar_column()
        && compiled_filter
            .as_ref()
            .is_none_or(|cf| cf.single_col_index() == Some(agg_col))
    {
        let default_val = row_columns
            .get(agg_col)
            .map_or(sqlite_types::ValueRef::Null, |bc| {
                bc.column.default_value.as_ref()
            });
        let mut decoded_count = 0_u64;
        let filter_ref = compiled_filter.as_ref();
        let mut poll = crate::runtime::Poll::new();
        let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
            poll.check()?;
            let val = if rowid_alias == Some(agg_col) {
                sqlite_types::ValueRef::Integer(rowid)
            } else {
                decoded_count = decoded_count.saturating_add(1);
                match sqlite_types::read_single_column_ref(payload, agg_col)
                    .map_err(|e| EngineError::Execution(format!("corrupt record header: {e}")))?
                {
                    Some(v) => v,
                    None => default_val,
                }
            };
            if let Some(cf) = filter_ref
                && !cf.is_truthy_col_val(val)
            {
                return Ok(ScanControl::Continue);
            }
            aggregator.step_scalar_single_col(val, &mut owned_allocs);
            Ok(ScanControl::Continue)
        };
        reader.visit_table_stream_with_metrics(schema.root_page, stats, &mut on_row)?;
        stats.values_decoded = stats.values_decoded.saturating_add(decoded_count);
        stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
        return aggregator.finalize(having, projections, order_by, params, stats);
    }

    let mut poll = crate::runtime::Poll::new();
    let mut on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
        poll.check()?;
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

        let lazy = LazyTableRow::new(rowid, rowid_alias, record, row_columns, &decoded_cell);
        aggregator.step_row(&lazy, params, &mut owned_allocs)?;
        Ok(ScanControl::Continue)
    };
    reader.visit_table_stream_with_metrics(schema.root_page, stats, &mut on_row)?;

    stats.values_decoded = stats.values_decoded.saturating_add(decoded_cell.get());
    stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
    aggregator.finalize(having, projections, order_by, params, stats)
}
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn eval_streaming_index_join_aggregate<R: QueryReader>(
    left: &PhysicalOperator,
    left_columns: &[BoundColumn],
    right_schema: &TableSchema,
    right_index: Option<&crate::schema::IndexSchema>,
    right_columns: &[BoundColumn],
    join_type: JoinType,
    lookup_keys: &[(Expr, usize)],
    covering: bool,
    residual_on: Option<&Expr>,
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
    if group_by.is_empty()
        && !right_schema.without_rowid
        && having.is_none()
        && order_by.is_empty()
        && !aggregates.is_empty()
        && aggregates.iter().all(is_plain_count_all)
        && !projections.iter().any(|p| expr_has_column_ref(&p.expr))
        && join_type == JoinType::Inner
        && residual_on.is_none()
    {
        #[cfg(feature = "write-profile")]
        let mark = std::time::Instant::now();
        let left_rows = eval_row_stream(left, reader, params, stats)?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.outer_ns += mark.elapsed().as_nanos();
        });
        #[cfg(feature = "write-profile")]
        let mark = std::time::Instant::now();

        let mut probe_vals = Vec::with_capacity(lookup_keys.len());
        let specs = right_index.map(crate::schema::IndexSchema::specs);
        let mut total = 0_u64;

        for lrow in &left_rows {
            probe_vals.clear();
            let mut has_null = false;
            for (outer_expr, right_col_idx) in lookup_keys {
                let raw =
                    eval_bound_expr_with_params(outer_expr, left_columns, lrow, &[], &[], params)?;
                if matches!(raw, Value::Null) {
                    has_null = true;
                    break;
                }
                let aff = right_schema.columns[*right_col_idx].affinity;
                probe_vals.push(apply_value_affinity(aff, raw));
            }
            if has_null {
                continue;
            }
            match (right_index, specs.as_deref()) {
                (Some(index), Some(specs)) => {
                    let mut poll = crate::runtime::Poll::new();
                    let mut on_entry = |_payload: &[u8]| -> Result<ScanControl, EngineError> {
                        poll.check()?;
                        total = total.saturating_add(1);
                        Ok(ScanControl::Continue)
                    };
                    reader.visit_index_range_stream_with_metrics(
                        IndexSeekRequest {
                            root_page: index.root_page,
                            specs,
                            eq_prefix: &probe_vals,
                            range_lower: None,
                            range_upper: None,
                            reverse: false,
                        },
                        stats,
                        &mut on_entry,
                    )?;
                }
                _ => {
                    if let Some(Value::Integer(rowid)) = probe_vals.first()
                        && reader
                            .lookup_table_row_with_metrics(right_schema.root_page, *rowid, stats)?
                            .is_some()
                    {
                        total = total.saturating_add(1);
                    }
                }
            }
        }

        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.inner_ns += mark.elapsed().as_nanos();
        });
        let count_val = Value::Integer(i64::try_from(total).unwrap_or(i64::MAX));
        let bindings: Vec<AggregateBinding<'_>> = aggregates
            .iter()
            .map(|expr| AggregateBinding {
                expr,
                value: &count_val,
            })
            .collect();
        let headers: Vec<String> = projections.iter().map(|c| c.name.clone()).collect();
        let mut row = Vec::with_capacity(projections.len());
        for proj in projections {
            row.push(eval_bound_expr_with_params(
                &proj.expr,
                row_columns,
                &[],
                &[],
                &bindings,
                params,
            )?);
        }
        return Ok(QueryResult {
            columns: headers,
            rows: vec![row],
        });
    }

    let mut aggregator = StreamingAggregator::new(
        row_columns,
        group_by,
        aggregates,
        having,
        projections,
        order_by,
    )?;
    let mut owned_allocs = 0_u64;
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
        &mut |combined| aggregator.step_row(&combined, params, &mut owned_allocs),
    )?;
    stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned_allocs);
    aggregator.finalize(having, projections, order_by, params, stats)
}

#[derive(Default)]
pub(in crate::execution) struct JoinScratch {
    probe_vals: Vec<Value>,
    matched_rowids: Vec<i64>,
    index_scratch: RecordScratch,
    rrow_buf: Vec<Value>,
    combined_buf: Vec<Value>,
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(in crate::execution) fn probe_index_nested_loop_row<R: QueryReader, F>(
    scratch: &mut JoinScratch,
    lrow: &[Value],
    left_columns: &[BoundColumn],
    right_schema: &TableSchema,
    right_index: Option<&crate::schema::IndexSchema>,
    specs: Option<&[IndexColumnSpec]>,
    right_col_count: usize,
    joined_cols: &[BoundColumn],
    join_type: JoinType,
    lookup_keys: &[(Expr, usize)],
    covering: bool,
    residual_on: Option<&Expr>,
    ctx: &mut ExecutorSubqueryContext<'_, R>,
    outer: &[OuterFrame<'_>],
    on_match: &mut F,
) -> Result<(), EngineError>
where
    F: FnMut(&[Value]) -> Result<(), EngineError>,
{
    let JoinScratch {
        probe_vals,
        matched_rowids,
        index_scratch,
        rrow_buf,
        combined_buf,
    } = scratch;
    probe_vals.clear();
    let mut has_null = false;
    for (outer_expr, right_col_idx) in lookup_keys {
        let params = ctx.params;
        let sq = if ctx.has_active_scope(outer) {
            Some(SubqueryEnv { driver: ctx, outer })
        } else {
            None
        };
        let raw = eval_bound_expr_with_sq(outer_expr, left_columns, lrow, &[], &[], params, sq)?;
        if matches!(raw, Value::Null) {
            has_null = true;
            break;
        }
        let aff = right_schema.columns[*right_col_idx].affinity;
        probe_vals.push(apply_value_affinity(aff, raw));
    }

    let mut matched = false;

    let rowid_alias = right_schema.rowid_alias_index();

    if !has_null {
        match (right_index, specs) {
            (Some(index), Some(specs)) if covering => {
                let rowid_pos = index.columns.len();
                let need_sq_defer = residual_on.is_some() && ctx.has_active_scope(outer);
                if need_sq_defer {
                    let mut collected_rrows: Vec<Vec<Value>> = Vec::new();
                    let mut poll = crate::runtime::Poll::new();
                    let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
                        poll.check()?;
                        let rec = index_scratch.parse(payload, None).map_err(|e| {
                            EngineError::Execution(format!("corrupt index record: {e}"))
                        })?;
                        let mut rrow = vec![Value::Null; right_schema.columns.len()];
                        for (pos, idx_col) in index.columns.iter().enumerate() {
                            if let Some(col_idx) = idx_col.column_index
                                && let Some(vr) = rec.get_column(pos).map_err(|e| {
                                    EngineError::Execution(format!("corrupt index column: {e}"))
                                })?
                            {
                                rrow[col_idx] = vr.to_owned();
                            }
                        }
                        if let Some(alias_idx) = rowid_alias
                            && let Some(sqlite_types::ValueRef::Integer(rowid)) =
                                rec.get_column(rowid_pos).map_err(|e| {
                                    EngineError::Execution(format!("corrupt index rowid: {e}"))
                                })?
                        {
                            rrow[alias_idx] = Value::Integer(rowid);
                        }
                        collected_rrows.push(rrow);
                        Ok(ScanControl::Continue)
                    };
                    ctx.reader.visit_index_range_stream_with_metrics(
                        IndexSeekRequest {
                            root_page: index.root_page,
                            specs,
                            eq_prefix: probe_vals,
                            range_lower: None,
                            range_upper: None,
                            reverse: false,
                        },
                        ctx.stats,
                        &mut on_entry,
                    )?;
                    for rrow in &collected_rrows {
                        combined_buf.clear();
                        combined_buf.extend_from_slice(lrow);
                        combined_buf.extend_from_slice(rrow);
                        let ok = match residual_on {
                            Some(pred) => {
                                let params = ctx.params;
                                let sq = if ctx.has_active_scope(outer) {
                                    Some(SubqueryEnv { driver: ctx, outer })
                                } else {
                                    None
                                };
                                is_truthy(&eval_bound_expr_with_sq(
                                    pred,
                                    joined_cols,
                                    combined_buf,
                                    &[],
                                    &[],
                                    params,
                                    sq,
                                )?)
                            }
                            None => true,
                        };
                        if ok {
                            matched = true;
                            on_match(combined_buf)?;
                        }
                    }
                } else {
                    let params = ctx.params;
                    let mut poll = crate::runtime::Poll::new();
                    let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
                        poll.check()?;
                        let rec = index_scratch.parse(payload, None).map_err(|e| {
                            EngineError::Execution(format!("corrupt index record: {e}"))
                        })?;
                        rrow_buf.clear();
                        rrow_buf.resize(right_schema.columns.len(), Value::Null);
                        for (pos, idx_col) in index.columns.iter().enumerate() {
                            if let Some(col_idx) = idx_col.column_index
                                && let Some(vr) = rec.get_column(pos).map_err(|e| {
                                    EngineError::Execution(format!("corrupt index column: {e}"))
                                })?
                            {
                                rrow_buf[col_idx] = vr.to_owned();
                            }
                        }
                        if let Some(alias_idx) = rowid_alias
                            && let Some(sqlite_types::ValueRef::Integer(rowid)) =
                                rec.get_column(rowid_pos).map_err(|e| {
                                    EngineError::Execution(format!("corrupt index rowid: {e}"))
                                })?
                        {
                            rrow_buf[alias_idx] = Value::Integer(rowid);
                        }
                        combined_buf.clear();
                        combined_buf.extend_from_slice(lrow);
                        combined_buf.extend_from_slice(rrow_buf);
                        let ok = match residual_on {
                            Some(pred) => is_truthy(&eval_bound_expr_with_params(
                                pred,
                                joined_cols,
                                combined_buf,
                                &[],
                                &[],
                                params,
                            )?),
                            None => true,
                        };
                        if ok {
                            matched = true;
                            on_match(combined_buf)?;
                        }
                        Ok(ScanControl::Continue)
                    };
                    ctx.reader.visit_index_range_stream_with_metrics(
                        IndexSeekRequest {
                            root_page: index.root_page,
                            specs,
                            eq_prefix: probe_vals,
                            range_lower: None,
                            range_upper: None,
                            reverse: false,
                        },
                        ctx.stats,
                        &mut on_entry,
                    )?;
                }
            }
            (Some(index), Some(specs)) => {
                matched_rowids.clear();
                let rowid_pos = index.columns.len();
                let mut poll = crate::runtime::Poll::new();
                let mut on_entry = |payload: &[u8]| -> Result<ScanControl, EngineError> {
                    poll.check()?;
                    let rec = index_scratch.parse(payload, None).map_err(|e| {
                        EngineError::Execution(format!("corrupt index record: {e}"))
                    })?;
                    if let Some(sqlite_types::ValueRef::Integer(rowid)) = rec
                        .get_column(rowid_pos)
                        .map_err(|e| EngineError::Execution(format!("corrupt index rowid: {e}")))?
                    {
                        matched_rowids.push(rowid);
                    }
                    Ok(ScanControl::Continue)
                };
                ctx.reader.visit_index_range_stream_with_metrics(
                    IndexSeekRequest {
                        root_page: index.root_page,
                        specs,
                        eq_prefix: probe_vals,
                        range_lower: None,
                        range_upper: None,
                        reverse: false,
                    },
                    ctx.stats,
                    &mut on_entry,
                )?;
                for &rowid in matched_rowids.iter() {
                    if let Some(cell) = ctx.reader.lookup_table_row_with_metrics(
                        right_schema.root_page,
                        rowid,
                        ctx.stats,
                    )? {
                        let rrow = materialize_row_owned(right_schema, cell);
                        combined_buf.clear();
                        combined_buf.extend_from_slice(lrow);
                        combined_buf.extend(rrow);
                        let ok = match residual_on {
                            Some(pred) => {
                                let params = ctx.params;
                                let sq = if ctx.has_active_scope(outer) {
                                    Some(SubqueryEnv { driver: ctx, outer })
                                } else {
                                    None
                                };
                                is_truthy(&eval_bound_expr_with_sq(
                                    pred,
                                    joined_cols,
                                    combined_buf,
                                    &[],
                                    &[],
                                    params,
                                    sq,
                                )?)
                            }
                            None => true,
                        };
                        if ok {
                            matched = true;
                            on_match(combined_buf)?;
                        }
                    }
                }
            }
            _ => {
                if let Some(Value::Integer(rowid)) = probe_vals.first()
                    && let Some(cell) = ctx.reader.lookup_table_row_with_metrics(
                        right_schema.root_page,
                        *rowid,
                        ctx.stats,
                    )?
                {
                    let rrow = materialize_row_owned(right_schema, cell);
                    combined_buf.clear();
                    combined_buf.extend_from_slice(lrow);
                    combined_buf.extend(rrow);
                    let ok = match residual_on {
                        Some(pred) => {
                            let params = ctx.params;
                            let sq = if ctx.has_active_scope(outer) {
                                Some(SubqueryEnv { driver: ctx, outer })
                            } else {
                                None
                            };
                            is_truthy(&eval_bound_expr_with_sq(
                                pred,
                                joined_cols,
                                combined_buf,
                                &[],
                                &[],
                                params,
                                sq,
                            )?)
                        }
                        None => true,
                    };
                    if ok {
                        matched = true;
                        on_match(combined_buf)?;
                    }
                }
            }
        }
    }

    if join_type == JoinType::Left && !matched {
        combined_buf.clear();
        combined_buf.extend_from_slice(lrow);
        combined_buf.resize(lrow.len() + right_col_count, Value::Null);
        on_match(combined_buf)?;
    }

    Ok(())
}
