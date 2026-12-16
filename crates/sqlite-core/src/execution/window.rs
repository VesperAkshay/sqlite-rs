//! SQL window function execution (`OVER (...)`, named `WINDOW`, `ROWS`/`RANGE`/`GROUPS`, `EXCLUDE`).

use std::cmp::Ordering;

use sqlite_types::{Collation, Value};

use crate::execution::aggregate::{
    Accumulator, StreamingAggregator, compare_sort_keys, resolve_order_by_collations,
};
use crate::execution::expression::{
    AggregateBinding, SubqueryEnv, eval_bound_expr_with_sq, is_truthy,
};
use crate::execution::{
    EngineError, ExecutionStats, QueryResult, estimate_row_bytes, estimate_value_bytes,
};
use crate::planner::{PlannedWindow, ProjectedColumn, WindowAggregateSpec};
use crate::schema::BoundColumn;
use crate::sql::{
    Expr, NullsOrder, OrderByItem, SortDirection, WindowCall, WindowFrame, WindowFrameBound,
    WindowFrameExclude, WindowFrameUnits, WindowSpec,
};

struct RowInput {
    row: Vec<Value>,
    agg_values: Vec<Value>,
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) fn eval_window_with_sq(
    source_rows: Vec<Vec<Value>>,
    row_columns: &[BoundColumn],
    aggregate: Option<&WindowAggregateSpec>,
    windows: &[PlannedWindow],
    projections: &[ProjectedColumn],
    order_by: &[OrderByItem],
    params: &[Value],
    stats: &mut ExecutionStats,
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<QueryResult, EngineError> {
    let headers: Vec<String> = projections.iter().map(|c| c.name.clone()).collect();
    let spill_cfg = crate::execution::current_spill_config();
    let spill_tracker = crate::execution::current_spill_tracker();
    let mut used_bytes = 0usize;

    let (inputs, agg_exprs): (Vec<RowInput>, &[Expr]) = if let Some(agg_spec) = aggregate {
        let mut agg = StreamingAggregator::new(
            row_columns,
            &agg_spec.group_by,
            &agg_spec.aggregates,
            agg_spec.having.as_ref(),
            projections,
            order_by,
        )?;
        for row in &source_rows {
            let slice = row.as_slice();
            agg.step_row(&slice, params, &mut stats.owned_values_allocated)?;
        }
        let groups = agg.finalize_groups_with_sq(
            agg_spec.having.as_ref(),
            params,
            sq.as_mut().map(SubqueryEnv::reborrow),
        )?;
        let mut out = Vec::with_capacity(groups.len());
        for (row, agg_values) in groups {
            used_bytes = used_bytes
                .saturating_add(estimate_row_bytes(&row))
                .saturating_add(estimate_row_bytes(&agg_values));
            spill_cfg.check_or_should_spill("Window", used_bytes)?;
            out.push(RowInput { row, agg_values });
        }
        (out, agg_spec.aggregates.as_slice())
    } else {
        let mut out = Vec::with_capacity(source_rows.len());
        for row in source_rows {
            used_bytes = used_bytes.saturating_add(estimate_row_bytes(&row));
            spill_cfg.check_or_should_spill("Window", used_bytes)?;
            out.push(RowInput {
                row,
                agg_values: Vec::new(),
            });
        }
        (out, &[])
    };

    if inputs.is_empty() {
        return Ok(QueryResult {
            columns: headers,
            rows: Vec::new(),
        });
    }

    let num_rows = inputs.len();
    let mut win_values: Vec<Vec<Value>> = vec![vec![Value::Null; windows.len()]; num_rows];
    used_bytes = used_bytes.saturating_add(
        num_rows
            .saturating_mul(windows.len())
            .saturating_mul(std::mem::size_of::<Value>()),
    );
    spill_cfg.check_or_should_spill("Window", used_bytes)?;

    // Group windows that share identical (partition_by, order_by) so we sort once per spec.
    let mut groups: Vec<Vec<usize>> = Vec::new();
    for (idx, pw) in windows.iter().enumerate() {
        if let Some(group) = groups.iter_mut().find(|g| {
            let first = &windows[g[0]].spec;
            first.partition_by == pw.spec.partition_by && first.order_by == pw.spec.order_by
        }) {
            group.push(idx);
        } else {
            groups.push(vec![idx]);
        }
    }

    for group in groups {
        let rep_spec = &windows[group[0]].spec;
        let part_collations = resolve_partition_collations(row_columns, &rep_spec.partition_by);
        let order_collations = resolve_order_by_collations(row_columns, &[], &rep_spec.order_by);

        let mut entries: Vec<(usize, Vec<Value>, Vec<Value>)> = Vec::with_capacity(num_rows);
        let mut key_bytes = 0usize;
        for (row_id, input) in inputs.iter().enumerate() {
            let bindings = make_agg_bindings(agg_exprs, &input.agg_values);
            let mut pkeys = Vec::with_capacity(rep_spec.partition_by.len());
            for expr in &rep_spec.partition_by {
                let v = eval_bound_expr_with_sq(
                    expr,
                    row_columns,
                    &input.row,
                    &[],
                    &bindings,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?;
                key_bytes = key_bytes.saturating_add(estimate_value_bytes(&v));
                pkeys.push(v);
            }
            let mut okeys = Vec::with_capacity(rep_spec.order_by.len());
            for item in &rep_spec.order_by {
                let v = eval_bound_expr_with_sq(
                    &item.expr,
                    row_columns,
                    &input.row,
                    &[],
                    &bindings,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?;
                key_bytes = key_bytes.saturating_add(estimate_value_bytes(&v));
                okeys.push(v);
            }
            spill_cfg.check_or_should_spill("Window", used_bytes.saturating_add(key_bytes))?;
            entries.push((row_id, pkeys, okeys));
        }

        if spill_cfg.check_or_should_spill("Window", used_bytes.saturating_add(key_bytes))? {
            let win_entries: Vec<crate::execution::spill::window::WindowEntry> = entries
                .into_iter()
                .map(|(row_id, pkeys, okeys)| (row_id as u64, Vec::new(), pkeys, okeys))
                .collect();
            let partitioner = crate::execution::spill::window::SpillableWindowPartitions::new(
                spill_cfg.clone(),
                spill_tracker.clone(),
            );
            let mut sort_stats = ExecutionStats::default();
            partitioner.sort_and_partition(
                win_entries,
                rep_spec.partition_by.len(),
                &rep_spec.order_by,
                &order_collations,
                &mut sort_stats,
                |part_slice_u64| {
                    let part_slice: Vec<(usize, Vec<Value>, Vec<Value>)> = part_slice_u64
                        .iter()
                        .map(|(rid, _, okeys)| {
                            (
                                usize::try_from(*rid).unwrap_or(usize::MAX),
                                Vec::new(),
                                okeys.clone(),
                            )
                        })
                        .collect();
                    let (peer_group_id, group_bounds) =
                        compute_peer_groups(&part_slice, &rep_spec.order_by, &order_collations);
                    for &win_idx in &group {
                        let pw = &windows[win_idx];
                        let Expr::Window(ref call) = pw.expr else {
                            continue;
                        };
                        eval_window_over_partition(
                            win_idx,
                            call,
                            &pw.spec,
                            &part_slice,
                            &peer_group_id,
                            &group_bounds,
                            &order_collations,
                            &inputs,
                            row_columns,
                            agg_exprs,
                            params,
                            stats,
                            sq.as_mut().map(SubqueryEnv::reborrow),
                            &mut win_values,
                        )?;
                    }
                    Ok(())
                },
            )?;
            stats.sort_comparisons = stats
                .sort_comparisons
                .saturating_add(sort_stats.sort_comparisons);
            continue;
        }

        if !rep_spec.partition_by.is_empty() || !rep_spec.order_by.is_empty() {
            let mut cmp_count = 0u64;
            entries.sort_by(|(_, pa, oa), (_, pb, ob)| {
                cmp_count = cmp_count.saturating_add(1);
                let p_cmp = compare_partition_keys(pa, pb, &part_collations);
                if p_cmp != Ordering::Equal {
                    return p_cmp;
                }
                compare_sort_keys(oa, ob, &rep_spec.order_by, &order_collations)
            });
            stats.sort_comparisons = stats.sort_comparisons.saturating_add(cmp_count);
        }

        let mut part_start = 0usize;
        while part_start < entries.len() {
            let mut part_end = part_start + 1;
            if rep_spec.partition_by.is_empty() {
                part_end = entries.len();
            } else {
                while part_end < entries.len()
                    && compare_partition_keys(
                        &entries[part_start].1,
                        &entries[part_end].1,
                        &part_collations,
                    ) == Ordering::Equal
                {
                    part_end += 1;
                }
            }

            let part_slice = &entries[part_start..part_end];
            let (peer_group_id, group_bounds) =
                compute_peer_groups(part_slice, &rep_spec.order_by, &order_collations);

            for &win_idx in &group {
                let pw = &windows[win_idx];
                let Expr::Window(ref call) = pw.expr else {
                    continue;
                };
                eval_window_over_partition(
                    win_idx,
                    call,
                    &pw.spec,
                    part_slice,
                    &peer_group_id,
                    &group_bounds,
                    &order_collations,
                    &inputs,
                    row_columns,
                    agg_exprs,
                    params,
                    stats,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                    &mut win_values,
                )?;
            }

            part_start = part_end;
        }
    }

    let mut out_entries: Vec<(Vec<Value>, Vec<Value>)> = Vec::with_capacity(num_rows);
    let order_collations = resolve_order_by_collations(row_columns, projections, order_by);

    for (row_id, input) in inputs.iter().enumerate() {
        let mut bindings = make_agg_bindings(agg_exprs, &input.agg_values);
        for (pw, val) in windows.iter().zip(&win_values[row_id]) {
            bindings.push(AggregateBinding {
                expr: &pw.expr,
                value: val,
            });
        }

        let mut projected = Vec::with_capacity(projections.len());
        for proj in projections {
            projected.push(eval_bound_expr_with_sq(
                &proj.expr,
                row_columns,
                &input.row,
                &[],
                &bindings,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?);
        }

        let aliases: Vec<(&str, &Value)> = projections
            .iter()
            .zip(&projected)
            .map(|(p, v)| (p.name.as_str(), v))
            .collect();

        let mut sort_keys = Vec::with_capacity(order_by.len());
        for item in order_by {
            let key = if let Expr::Literal(crate::sql::Literal::Integer(n)) = item.expr
                && let Ok(ord) = usize::try_from(n)
                && (1..=projected.len()).contains(&ord)
            {
                projected[ord - 1].clone()
            } else {
                eval_bound_expr_with_sq(
                    &item.expr,
                    row_columns,
                    &input.row,
                    &aliases,
                    &bindings,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?
            };
            sort_keys.push(key);
        }
        out_entries.push((projected, sort_keys));
    }

    let rows = if order_by.is_empty() {
        out_entries.into_iter().map(|(r, _)| r).collect()
    } else {
        let mut sorter = crate::execution::spill::sort::ExternalSorter::new(
            order_by.to_vec(),
            order_collations,
            None,
            spill_cfg,
            spill_tracker,
        );
        for (row, keys) in out_entries {
            sorter.push(row, keys)?;
        }
        sorter.finish_into_rows(stats)?
    };

    Ok(QueryResult {
        columns: headers,
        rows,
    })
}

fn make_agg_bindings<'a>(
    agg_exprs: &'a [Expr],
    agg_values: &'a [Value],
) -> Vec<AggregateBinding<'a>> {
    agg_exprs
        .iter()
        .zip(agg_values)
        .map(|(expr, value)| AggregateBinding { expr, value })
        .collect()
}

fn resolve_partition_collations(
    row_columns: &[BoundColumn],
    partition_by: &[Expr],
) -> Vec<Collation> {
    partition_by
        .iter()
        .map(|expr| match expr {
            Expr::Collate { collation, .. } => {
                if collation.eq_ignore_ascii_case("NOCASE") {
                    Collation::NoCase
                } else if collation.eq_ignore_ascii_case("RTRIM") {
                    Collation::Rtrim
                } else {
                    Collation::Binary
                }
            }
            Expr::Column { table, name } => {
                crate::execution::expression::resolve_bound_column_index(
                    table.as_deref(),
                    name,
                    row_columns,
                )
                .ok()
                .map_or(Collation::Binary, |idx| row_columns[idx].column.collation)
            }
            _ => Collation::Binary,
        })
        .collect()
}

fn compare_partition_keys(a: &[Value], b: &[Value], collations: &[Collation]) -> Ordering {
    for (idx, (va, vb)) in a.iter().zip(b.iter()).enumerate() {
        let col = collations.get(idx).copied().unwrap_or(Collation::Binary);
        let cmp = match (matches!(va, Value::Null), matches!(vb, Value::Null)) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => va.sqlite_cmp_collation(vb, col),
        };
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    Ordering::Equal
}

fn compute_peer_groups(
    part_slice: &[(usize, Vec<Value>, Vec<Value>)],
    order_by: &[OrderByItem],
    order_collations: &[Collation],
) -> (Vec<usize>, Vec<(usize, usize)>) {
    let n = part_slice.len();
    let mut peer_group_id = vec![0usize; n];
    let mut group_bounds = Vec::new();
    if order_by.is_empty() {
        group_bounds.push((0, n));
        return (peer_group_id, group_bounds);
    }

    let mut start = 0usize;
    let mut gid = 0usize;
    for i in 1..n {
        if compare_sort_keys(
            &part_slice[i - 1].2,
            &part_slice[i].2,
            order_by,
            order_collations,
        ) != Ordering::Equal
        {
            group_bounds.push((start, i));
            start = i;
            gid += 1;
        }
        peer_group_id[i] = gid;
    }
    group_bounds.push((start, n));
    (peer_group_id, group_bounds)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn eval_window_over_partition(
    win_idx: usize,
    call: &WindowCall,
    spec: &WindowSpec,
    part_slice: &[(usize, Vec<Value>, Vec<Value>)],
    peer_group_id: &[usize],
    group_bounds: &[(usize, usize)],
    order_collations: &[Collation],
    inputs: &[RowInput],
    row_columns: &[BoundColumn],
    agg_exprs: &[Expr],
    params: &[Value],
    stats: &mut ExecutionStats,
    mut sq: Option<SubqueryEnv<'_, '_>>,
    win_values: &mut [Vec<Value>],
) -> Result<(), EngineError> {
    let n = part_slice.len();
    let upper = call.name.to_ascii_uppercase();

    match upper.as_str() {
        "ROW_NUMBER" => {
            for (i, (row_id, _, _)) in part_slice.iter().enumerate() {
                let idx_i64 = i64::try_from(i + 1).unwrap_or(i64::MAX);
                win_values[*row_id][win_idx] = Value::Integer(idx_i64);
            }
            return Ok(());
        }
        "RANK" => {
            for (i, (row_id, _, _)) in part_slice.iter().enumerate() {
                let g_start = group_bounds[peer_group_id[i]].0;
                let rank = i64::try_from(g_start + 1).unwrap_or(i64::MAX);
                win_values[*row_id][win_idx] = Value::Integer(rank);
            }
            return Ok(());
        }
        "DENSE_RANK" => {
            for (i, (row_id, _, _)) in part_slice.iter().enumerate() {
                let rank = i64::try_from(peer_group_id[i] + 1).unwrap_or(i64::MAX);
                win_values[*row_id][win_idx] = Value::Integer(rank);
            }
            return Ok(());
        }
        "PERCENT_RANK" => {
            for (i, (row_id, _, _)) in part_slice.iter().enumerate() {
                let val = if n <= 1 {
                    0.0
                } else {
                    #[allow(clippy::cast_precision_loss)]
                    {
                        group_bounds[peer_group_id[i]].0 as f64 / (n - 1) as f64
                    }
                };
                win_values[*row_id][win_idx] = Value::Real(val);
            }
            return Ok(());
        }
        "CUME_DIST" => {
            for (i, (row_id, _, _)) in part_slice.iter().enumerate() {
                let g_end = group_bounds[peer_group_id[i]].1;
                #[allow(clippy::cast_precision_loss)]
                let val = g_end as f64 / n as f64;
                win_values[*row_id][win_idx] = Value::Real(val);
            }
            return Ok(());
        }
        "NTILE" => {
            for (i, (row_id, _, _)) in part_slice.iter().enumerate() {
                let input = &inputs[*row_id];
                let bindings = make_agg_bindings(agg_exprs, &input.agg_values);
                let arg_val = eval_bound_expr_with_sq(
                    &call.args[0],
                    row_columns,
                    &input.row,
                    &[],
                    &bindings,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?;
                let buckets =
                    parse_positive_int(&arg_val, "argument of ntile must be a positive integer")?;
                let buckets_usize = usize::try_from(buckets).unwrap_or(usize::MAX);
                let bucket = if n <= buckets_usize {
                    i + 1
                } else {
                    let base = n / buckets_usize;
                    let rem = n % buckets_usize;
                    let big_count = rem * (base + 1);
                    if i < big_count {
                        i / (base + 1) + 1
                    } else {
                        rem + (i - big_count) / base + 1
                    }
                };
                win_values[*row_id][win_idx] =
                    Value::Integer(i64::try_from(bucket).unwrap_or(i64::MAX));
            }
            return Ok(());
        }
        "LAG" | "LEAD" => {
            let is_lead = upper == "LEAD";
            for (i, (row_id, _, _)) in part_slice.iter().enumerate() {
                let input = &inputs[*row_id];
                let bindings = make_agg_bindings(agg_exprs, &input.agg_values);
                let offset_opt: Option<i64> = if call.args.len() >= 2 {
                    let off_val = eval_bound_expr_with_sq(
                        &call.args[1],
                        row_columns,
                        &input.row,
                        &[],
                        &bindings,
                        params,
                        sq.as_mut().map(SubqueryEnv::reborrow),
                    )?;
                    if matches!(off_val, Value::Null) {
                        None
                    } else {
                        Some(coerce_to_i64(&off_val)?)
                    }
                } else {
                    Some(1)
                };

                let target_idx: Option<usize> = offset_opt.and_then(|off| {
                    let signed_i = isize::try_from(i).ok()?;
                    let signed_off = isize::try_from(off).ok()?;
                    let target = if is_lead {
                        signed_i.checked_add(signed_off)?
                    } else {
                        signed_i.checked_sub(signed_off)?
                    };
                    if target >= 0 {
                        usize::try_from(target).ok().filter(|&t| t < n)
                    } else {
                        None
                    }
                });

                let out_val = if let Some(t_idx) = target_idx {
                    let target_row_id = part_slice[t_idx].0;
                    let target_input = &inputs[target_row_id];
                    let target_bindings = make_agg_bindings(agg_exprs, &target_input.agg_values);
                    eval_bound_expr_with_sq(
                        &call.args[0],
                        row_columns,
                        &target_input.row,
                        &[],
                        &target_bindings,
                        params,
                        sq.as_mut().map(SubqueryEnv::reborrow),
                    )?
                } else if call.args.len() >= 3 {
                    eval_bound_expr_with_sq(
                        &call.args[2],
                        row_columns,
                        &input.row,
                        &[],
                        &bindings,
                        params,
                        sq.as_mut().map(SubqueryEnv::reborrow),
                    )?
                } else {
                    Value::Null
                };
                win_values[*row_id][win_idx] = out_val;
            }
            return Ok(());
        }
        _ => {}
    }

    let effective_frame = if let Some(frame) = &spec.frame {
        frame.clone()
    } else if !spec.order_by.is_empty() {
        WindowFrame {
            units: WindowFrameUnits::Range,
            start: WindowFrameBound::UnboundedPreceding,
            end: WindowFrameBound::CurrentRow,
            exclude: WindowFrameExclude::NoOthers,
        }
    } else {
        WindowFrame {
            units: WindowFrameUnits::Range,
            start: WindowFrameBound::UnboundedPreceding,
            end: WindowFrameBound::UnboundedFollowing,
            exclude: WindowFrameExclude::NoOthers,
        }
    };

    for (i, (row_id, _, _)) in part_slice.iter().enumerate() {
        let input = &inputs[*row_id];
        let bindings = make_agg_bindings(agg_exprs, &input.agg_values);
        let range = compute_frame_range(
            i,
            &effective_frame,
            spec,
            part_slice,
            peer_group_id,
            group_bounds,
            order_collations,
            &inputs[*row_id],
            row_columns,
            &bindings,
            params,
            sq.as_mut().map(SubqueryEnv::reborrow),
        )?;

        let val = eval_frame_function(
            &upper,
            call,
            i,
            range,
            effective_frame.exclude,
            part_slice,
            peer_group_id,
            inputs,
            row_columns,
            agg_exprs,
            params,
            stats,
            sq.as_mut().map(SubqueryEnv::reborrow),
        )?;
        win_values[*row_id][win_idx] = val;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn compute_frame_range(
    i: usize,
    frame: &WindowFrame,
    spec: &WindowSpec,
    part_slice: &[(usize, Vec<Value>, Vec<Value>)],
    peer_group_id: &[usize],
    group_bounds: &[(usize, usize)],
    order_collations: &[Collation],
    cur_input: &RowInput,
    row_columns: &[BoundColumn],
    cur_bindings: &[AggregateBinding<'_>],
    params: &[Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<Option<(usize, usize)>, EngineError> {
    let n = part_slice.len();
    match frame.units {
        WindowFrameUnits::Rows => {
            let start_off = eval_non_negative_int_bound(
                &frame.start,
                row_columns,
                &cur_input.row,
                cur_bindings,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
                "frame starting offset must be a non-negative integer",
            )?;
            let end_off = eval_non_negative_int_bound(
                &frame.end,
                row_columns,
                &cur_input.row,
                cur_bindings,
                params,
                sq,
                "frame ending offset must be a non-negative integer",
            )?;
            let i_isize = isize::try_from(i).unwrap_or(isize::MAX);
            let n_isize = isize::try_from(n).unwrap_or(isize::MAX);
            let start_idx = match start_off {
                BoundOffset::UnboundedPreceding => 0isize,
                BoundOffset::UnboundedFollowing => n_isize,
                BoundOffset::CurrentRow => i_isize,
                BoundOffset::Preceding(k) => {
                    i_isize.saturating_sub(isize::try_from(k).unwrap_or(isize::MAX))
                }
                BoundOffset::Following(k) => {
                    i_isize.saturating_add(isize::try_from(k).unwrap_or(isize::MAX))
                }
            };
            let end_idx = match end_off {
                BoundOffset::UnboundedPreceding => -1isize,
                BoundOffset::UnboundedFollowing => n_isize - 1,
                BoundOffset::CurrentRow => i_isize,
                BoundOffset::Preceding(k) => {
                    i_isize.saturating_sub(isize::try_from(k).unwrap_or(isize::MAX))
                }
                BoundOffset::Following(k) => {
                    i_isize.saturating_add(isize::try_from(k).unwrap_or(isize::MAX))
                }
            };
            Ok(clamp_inclusive_range(start_idx, end_idx, n))
        }
        WindowFrameUnits::Groups => {
            let start_off = eval_non_negative_int_bound(
                &frame.start,
                row_columns,
                &cur_input.row,
                cur_bindings,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
                "frame starting offset must be a non-negative integer",
            )?;
            let end_off = eval_non_negative_int_bound(
                &frame.end,
                row_columns,
                &cur_input.row,
                cur_bindings,
                params,
                sq,
                "frame ending offset must be a non-negative integer",
            )?;
            let g = isize::try_from(peer_group_id[i]).unwrap_or(isize::MAX);
            let num_g = isize::try_from(group_bounds.len()).unwrap_or(isize::MAX);
            let start_g = match start_off {
                BoundOffset::UnboundedPreceding => 0isize,
                BoundOffset::UnboundedFollowing => num_g,
                BoundOffset::CurrentRow => g,
                BoundOffset::Preceding(k) => {
                    g.saturating_sub(isize::try_from(k).unwrap_or(isize::MAX))
                }
                BoundOffset::Following(k) => {
                    g.saturating_add(isize::try_from(k).unwrap_or(isize::MAX))
                }
            };
            let end_g = match end_off {
                BoundOffset::UnboundedPreceding => -1isize,
                BoundOffset::UnboundedFollowing => num_g - 1,
                BoundOffset::CurrentRow => g,
                BoundOffset::Preceding(k) => {
                    g.saturating_sub(isize::try_from(k).unwrap_or(isize::MAX))
                }
                BoundOffset::Following(k) => {
                    g.saturating_add(isize::try_from(k).unwrap_or(isize::MAX))
                }
            };
            if start_g > end_g || end_g < 0 || start_g >= num_g {
                return Ok(None);
            }
            let sg = usize::try_from(start_g.max(0)).unwrap_or(0);
            let eg = usize::try_from(end_g.min(num_g - 1)).unwrap_or(group_bounds.len() - 1);
            let s_row = group_bounds[sg].0;
            let e_row = group_bounds[eg].1 - 1;
            if s_row > e_row {
                Ok(None)
            } else {
                Ok(Some((s_row, e_row)))
            }
        }
        WindowFrameUnits::Range => {
            let has_offset = matches!(
                frame.start,
                WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
            ) || matches!(
                frame.end,
                WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
            );

            if !has_offset {
                let g = peer_group_id[i];
                let s_row = match frame.start {
                    WindowFrameBound::UnboundedPreceding => 0,
                    WindowFrameBound::CurrentRow => group_bounds[g].0,
                    WindowFrameBound::UnboundedFollowing => n,
                    _ => unreachable!(),
                };
                let e_row = match frame.end {
                    WindowFrameBound::UnboundedPreceding => return Ok(None),
                    WindowFrameBound::CurrentRow => group_bounds[g].1 - 1,
                    WindowFrameBound::UnboundedFollowing => n - 1,
                    _ => unreachable!(),
                };
                if s_row > e_row || s_row >= n {
                    return Ok(None);
                }
                return Ok(Some((s_row, e_row)));
            }

            let start_off = eval_non_negative_num_bound(
                &frame.start,
                row_columns,
                &cur_input.row,
                cur_bindings,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
                "frame starting offset must be a non-negative number",
            )?;
            let end_off = eval_non_negative_num_bound(
                &frame.end,
                row_columns,
                &cur_input.row,
                cur_bindings,
                params,
                sq,
                "frame ending offset must be a non-negative number",
            )?;

            let order_item = &spec.order_by[0];
            let collation = order_collations
                .first()
                .copied()
                .unwrap_or(Collation::Binary);
            let cur_val = &part_slice[i].2[0];
            let g = peer_group_id[i];

            // Non-numeric / NULL current value in RANGE with numeric offset:
            // NULL +/- offset is NULL (peers with NULL); non-numeric +/- offset peers with itself.
            if matches!(cur_val, Value::Null | Value::Text(_) | Value::Blob(_)) {
                let s_row = match start_off {
                    RangeOffset::UnboundedPreceding => 0,
                    RangeOffset::UnboundedFollowing => n,
                    RangeOffset::Preceding(_)
                    | RangeOffset::CurrentRow
                    | RangeOffset::Following(_) => group_bounds[g].0,
                };
                let e_row = match end_off {
                    RangeOffset::UnboundedPreceding => return Ok(None),
                    RangeOffset::UnboundedFollowing => n - 1,
                    RangeOffset::Preceding(_)
                    | RangeOffset::CurrentRow
                    | RangeOffset::Following(_) => group_bounds[g].1 - 1,
                };
                if s_row > e_row || s_row >= n {
                    return Ok(None);
                }
                return Ok(Some((s_row, e_row)));
            }

            let mut first_match: Option<usize> = None;
            let mut last_match: Option<usize> = None;
            for (j, (_, _, okeys)) in part_slice.iter().enumerate() {
                let cand = &okeys[0];
                if range_in_bounds(
                    cur_val,
                    cand,
                    &start_off,
                    &end_off,
                    order_item.direction,
                    order_item.effective_nulls(),
                    collation,
                ) {
                    if first_match.is_none() {
                        first_match = Some(j);
                    }
                    last_match = Some(j);
                }
            }
            Ok(first_match.zip(last_match))
        }
    }
}

fn clamp_inclusive_range(start: isize, end: isize, n: usize) -> Option<(usize, usize)> {
    if n == 0 || start > end || end < 0 {
        return None;
    }
    let n_isize = isize::try_from(n).unwrap_or(isize::MAX);
    if start >= n_isize {
        return None;
    }
    let s = usize::try_from(start.max(0)).unwrap_or(0);
    let e = usize::try_from(end.min(n_isize - 1)).unwrap_or(n - 1);
    if s > e { None } else { Some((s, e)) }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn eval_frame_function(
    upper: &str,
    call: &WindowCall,
    cur_idx: usize,
    range: Option<(usize, usize)>,
    exclude: WindowFrameExclude,
    part_slice: &[(usize, Vec<Value>, Vec<Value>)],
    peer_group_id: &[usize],
    inputs: &[RowInput],
    row_columns: &[BoundColumn],
    agg_exprs: &[Expr],
    params: &[Value],
    stats: &mut ExecutionStats,
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<Value, EngineError> {
    let cur_peer = peer_group_id[cur_idx];
    let is_included = |j: usize| -> bool {
        match exclude {
            WindowFrameExclude::NoOthers => true,
            WindowFrameExclude::CurrentRow => j != cur_idx,
            WindowFrameExclude::Group => peer_group_id[j] != cur_peer,
            WindowFrameExclude::Ties => peer_group_id[j] != cur_peer || j == cur_idx,
        }
    };

    match upper {
        "FIRST_VALUE" => {
            let Some((s, e)) = range else {
                return Ok(Value::Null);
            };
            for (j, &(row_id, _, _)) in part_slice.iter().enumerate().take(e + 1).skip(s) {
                if is_included(j) {
                    let input = &inputs[row_id];
                    let bindings = make_agg_bindings(agg_exprs, &input.agg_values);
                    return eval_bound_expr_with_sq(
                        &call.args[0],
                        row_columns,
                        &input.row,
                        &[],
                        &bindings,
                        params,
                        sq,
                    );
                }
            }
            Ok(Value::Null)
        }
        "LAST_VALUE" => {
            let Some((s, e)) = range else {
                return Ok(Value::Null);
            };
            for j in (s..=e).rev() {
                if is_included(j) {
                    let row_id = part_slice[j].0;
                    let input = &inputs[row_id];
                    let bindings = make_agg_bindings(agg_exprs, &input.agg_values);
                    return eval_bound_expr_with_sq(
                        &call.args[0],
                        row_columns,
                        &input.row,
                        &[],
                        &bindings,
                        params,
                        sq,
                    );
                }
            }
            Ok(Value::Null)
        }
        "NTH_VALUE" => {
            let cur_input = &inputs[part_slice[cur_idx].0];
            let cur_bindings = make_agg_bindings(agg_exprs, &cur_input.agg_values);
            let nth_val = eval_bound_expr_with_sq(
                &call.args[1],
                row_columns,
                &cur_input.row,
                &[],
                &cur_bindings,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            let nth = parse_positive_int(
                &nth_val,
                "second argument to nth_value must be a positive integer",
            )?;
            let Some((s, e)) = range else {
                return Ok(Value::Null);
            };
            let mut seen = 0i64;
            for (j, &(row_id, _, _)) in part_slice.iter().enumerate().take(e + 1).skip(s) {
                if is_included(j) {
                    seen += 1;
                    if seen == nth {
                        let input = &inputs[row_id];
                        let bindings = make_agg_bindings(agg_exprs, &input.agg_values);
                        return eval_bound_expr_with_sq(
                            &call.args[0],
                            row_columns,
                            &input.row,
                            &[],
                            &bindings,
                            params,
                            sq,
                        );
                    }
                }
            }
            Ok(Value::Null)
        }
        _ => {
            let mut acc = Accumulator::from_parts(&call.name, call.wildcard, call.distinct)?;
            if let Some((s, e)) = range {
                for (j, &(row_id, _, _)) in part_slice.iter().enumerate().take(e + 1).skip(s) {
                    if !is_included(j) {
                        continue;
                    }
                    let input = &inputs[row_id];
                    let bindings = make_agg_bindings(agg_exprs, &input.agg_values);
                    if let Some(pred) = &call.filter {
                        let cond = eval_bound_expr_with_sq(
                            pred,
                            row_columns,
                            &input.row,
                            &[],
                            &bindings,
                            params,
                            sq.as_mut().map(SubqueryEnv::reborrow),
                        )?;
                        if !is_truthy(&cond) {
                            continue;
                        }
                    }
                    if call.wildcard {
                        acc.step_count_all();
                    } else if upper == "GROUP_CONCAT" {
                        let val = eval_bound_expr_with_sq(
                            &call.args[0],
                            row_columns,
                            &input.row,
                            &[],
                            &bindings,
                            params,
                            sq.as_mut().map(SubqueryEnv::reborrow),
                        )?;
                        let sep = if call.args.len() == 2 {
                            Some(eval_bound_expr_with_sq(
                                &call.args[1],
                                row_columns,
                                &input.row,
                                &[],
                                &bindings,
                                params,
                                sq.as_mut().map(SubqueryEnv::reborrow),
                            )?)
                        } else {
                            None
                        };
                        acc.step_group_concat(
                            val.as_ref(),
                            sep.as_ref().map(Value::as_ref),
                            &mut stats.owned_values_allocated,
                        );
                    } else {
                        let val = eval_bound_expr_with_sq(
                            &call.args[0],
                            row_columns,
                            &input.row,
                            &[],
                            &bindings,
                            params,
                            sq.as_mut().map(SubqueryEnv::reborrow),
                        )?;
                        acc.step_borrowed(val.as_ref(), &mut stats.owned_values_allocated);
                    }
                }
            }
            acc.finalize()
        }
    }
}

enum BoundOffset {
    UnboundedPreceding,
    UnboundedFollowing,
    CurrentRow,
    Preceding(i64),
    Following(i64),
}

enum RangeOffset {
    UnboundedPreceding,
    UnboundedFollowing,
    CurrentRow,
    Preceding(Value),
    Following(Value),
}

fn eval_non_negative_int_bound(
    bound: &WindowFrameBound,
    row_columns: &[BoundColumn],
    row: &[Value],
    bindings: &[AggregateBinding<'_>],
    params: &[Value],
    sq: Option<SubqueryEnv<'_, '_>>,
    err_msg: &str,
) -> Result<BoundOffset, EngineError> {
    match bound {
        WindowFrameBound::UnboundedPreceding => Ok(BoundOffset::UnboundedPreceding),
        WindowFrameBound::UnboundedFollowing => Ok(BoundOffset::UnboundedFollowing),
        WindowFrameBound::CurrentRow => Ok(BoundOffset::CurrentRow),
        WindowFrameBound::Preceding(e) => {
            let v = eval_bound_expr_with_sq(e, row_columns, row, &[], bindings, params, sq)?;
            let k = parse_non_negative_int(&v, err_msg)?;
            Ok(BoundOffset::Preceding(k))
        }
        WindowFrameBound::Following(e) => {
            let v = eval_bound_expr_with_sq(e, row_columns, row, &[], bindings, params, sq)?;
            let k = parse_non_negative_int(&v, err_msg)?;
            Ok(BoundOffset::Following(k))
        }
    }
}

fn eval_non_negative_num_bound(
    bound: &WindowFrameBound,
    row_columns: &[BoundColumn],
    row: &[Value],
    bindings: &[AggregateBinding<'_>],
    params: &[Value],
    sq: Option<SubqueryEnv<'_, '_>>,
    err_msg: &str,
) -> Result<RangeOffset, EngineError> {
    match bound {
        WindowFrameBound::UnboundedPreceding => Ok(RangeOffset::UnboundedPreceding),
        WindowFrameBound::UnboundedFollowing => Ok(RangeOffset::UnboundedFollowing),
        WindowFrameBound::CurrentRow => Ok(RangeOffset::CurrentRow),
        WindowFrameBound::Preceding(e) => {
            let v = eval_bound_expr_with_sq(e, row_columns, row, &[], bindings, params, sq)?;
            validate_non_negative_num(&v, err_msg)?;
            Ok(RangeOffset::Preceding(v))
        }
        WindowFrameBound::Following(e) => {
            let v = eval_bound_expr_with_sq(e, row_columns, row, &[], bindings, params, sq)?;
            validate_non_negative_num(&v, err_msg)?;
            Ok(RangeOffset::Following(v))
        }
    }
}

fn parse_positive_int(val: &Value, err_msg: &str) -> Result<i64, EngineError> {
    let k = coerce_strict_int(val).ok_or_else(|| EngineError::Execution(err_msg.to_owned()))?;
    if k <= 0 {
        return Err(EngineError::Execution(err_msg.to_owned()));
    }
    Ok(k)
}

fn parse_non_negative_int(val: &Value, err_msg: &str) -> Result<i64, EngineError> {
    let k = coerce_strict_int(val).ok_or_else(|| EngineError::Execution(err_msg.to_owned()))?;
    if k < 0 {
        return Err(EngineError::Execution(err_msg.to_owned()));
    }
    Ok(k)
}

fn coerce_strict_int(val: &Value) -> Option<i64> {
    match val {
        Value::Integer(k) => Some(*k),
        #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
        Value::Real(f) if f.is_finite() && *f >= i64::MIN as f64 && *f <= i64::MAX as f64 => {
            Some(*f as i64)
        }
        Value::Text(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn coerce_to_i64(val: &Value) -> Result<i64, EngineError> {
    match val {
        Value::Integer(k) => Ok(*k),
        #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
        Value::Real(f) if f.is_finite() => Ok(*f as i64),
        Value::Text(s) => s
            .trim()
            .parse::<i64>()
            .or_else(|_| {
                s.trim().parse::<f64>().map(|f| {
                    #[allow(clippy::cast_possible_truncation)]
                    let k = f as i64;
                    k
                })
            })
            .map_err(|_| EngineError::Execution(format!("invalid integer offset: {s}"))),
        _ => Err(EngineError::Execution(format!(
            "invalid integer offset: {val:?}"
        ))),
    }
}

fn validate_non_negative_num(val: &Value, err_msg: &str) -> Result<(), EngineError> {
    match val {
        Value::Integer(k) if *k >= 0 => Ok(()),
        Value::Real(f) if f.is_finite() && *f >= 0.0 => Ok(()),
        _ => Err(EngineError::Execution(err_msg.to_owned())),
    }
}

fn range_in_bounds(
    cur: &Value,
    cand: &Value,
    start: &RangeOffset,
    end: &RangeOffset,
    dir: SortDirection,
    nulls_order: NullsOrder,
    collation: Collation,
) -> bool {
    if matches!(cand, Value::Null) {
        return matches!(
            (start, end, nulls_order),
            (
                RangeOffset::UnboundedPreceding,
                RangeOffset::UnboundedFollowing,
                _
            ) | (RangeOffset::UnboundedPreceding, _, NullsOrder::First)
                | (_, RangeOffset::UnboundedFollowing, NullsOrder::Last)
        );
    }

    // Non-numeric candidate vs numeric current value: in SQLite, Text/Blob sort after numeric.
    if !matches!(cand, Value::Integer(_) | Value::Real(_)) {
        return match dir {
            SortDirection::Asc => matches!(end, RangeOffset::UnboundedFollowing),
            SortDirection::Desc => matches!(start, RangeOffset::UnboundedPreceding),
        };
    }

    let ok_start = match start {
        RangeOffset::UnboundedPreceding => true,
        RangeOffset::UnboundedFollowing => false,
        RangeOffset::CurrentRow => match dir {
            SortDirection::Asc => cand.sqlite_cmp_collation(cur, collation) != Ordering::Less,
            SortDirection::Desc => cand.sqlite_cmp_collation(cur, collation) != Ordering::Greater,
        },
        RangeOffset::Preceding(off) => match dir {
            SortDirection::Asc => cmp_val_offset_ge(cand, cur, off, false),
            SortDirection::Desc => cmp_val_offset_le(cand, cur, off, true),
        },
        RangeOffset::Following(off) => match dir {
            SortDirection::Asc => cmp_val_offset_ge(cand, cur, off, true),
            SortDirection::Desc => cmp_val_offset_le(cand, cur, off, false),
        },
    };
    if !ok_start {
        return false;
    }

    match end {
        RangeOffset::UnboundedPreceding => false,
        RangeOffset::UnboundedFollowing => true,
        RangeOffset::CurrentRow => match dir {
            SortDirection::Asc => cand.sqlite_cmp_collation(cur, collation) != Ordering::Greater,
            SortDirection::Desc => cand.sqlite_cmp_collation(cur, collation) != Ordering::Less,
        },
        RangeOffset::Preceding(off) => match dir {
            SortDirection::Asc => cmp_val_offset_le(cand, cur, off, false),
            SortDirection::Desc => cmp_val_offset_ge(cand, cur, off, true),
        },
        RangeOffset::Following(off) => match dir {
            SortDirection::Asc => cmp_val_offset_le(cand, cur, off, true),
            SortDirection::Desc => cmp_val_offset_ge(cand, cur, off, false),
        },
    }
}

/// Checks `cand >= (cur + off)` if `add` else `cand >= (cur - off)`.
fn cmp_val_offset_ge(cand: &Value, cur: &Value, off: &Value, add: bool) -> bool {
    if let (Value::Integer(a), Value::Integer(b), Value::Integer(k)) = (cand, cur, off) {
        let bound = if add {
            i128::from(*b) + i128::from(*k)
        } else {
            i128::from(*b) - i128::from(*k)
        };
        i128::from(*a) >= bound
    } else {
        let a = num_as_f64(cand);
        let b = num_as_f64(cur);
        let k = num_as_f64(off);
        let bound = if add { b + k } else { b - k };
        a >= bound
    }
}

/// Checks `cand <= (cur + off)` if `add` else `cand <= (cur - off)`.
fn cmp_val_offset_le(cand: &Value, cur: &Value, off: &Value, add: bool) -> bool {
    if let (Value::Integer(a), Value::Integer(b), Value::Integer(k)) = (cand, cur, off) {
        let bound = if add {
            i128::from(*b) + i128::from(*k)
        } else {
            i128::from(*b) - i128::from(*k)
        };
        i128::from(*a) <= bound
    } else {
        let a = num_as_f64(cand);
        let b = num_as_f64(cur);
        let k = num_as_f64(off);
        let bound = if add { b + k } else { b - k };
        a <= bound
    }
}

#[allow(clippy::cast_precision_loss)]
const fn num_as_f64(val: &Value) -> f64 {
    match val {
        Value::Integer(k) => *k as f64,
        Value::Real(f) => *f,
        _ => 0.0,
    }
}
