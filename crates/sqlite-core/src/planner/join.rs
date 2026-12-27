//! Cost-aware join ordering and indexed nested-loop join planning.

use std::collections::HashSet;

use sqlite_types::{Affinity, Collation};

use crate::execution::expression::{binary_compare_collation_in_bound, expr_affinity_in_bound};
use crate::planner::physical::{
    HashJoinKey, PhysicalOperator, col_is_index_compatible, combine_conjuncts, flatten_and,
    plan_table_source_costed,
};
use crate::planner::{CostModel, SelectPlan, TableBinding, TableSource};
use crate::schema::{BoundColumn, DatabaseStats, IndexSchema, TableSchema};
use crate::sql::{BinaryOp, Expr, JoinType, try_visit_expr, visit_expr};

struct JoinStepResult {
    op: PhysicalOperator,
    columns: Vec<BoundColumn>,
    est_rows: f64,
    est_cost: f64,
    left_order_by_satisfied: bool,
}

#[allow(clippy::too_many_lines)]
pub(crate) fn plan_join_pipeline(
    select: &SelectPlan,
    stats: &DatabaseStats,
) -> (PhysicalOperator, Vec<BoundColumn>, bool) {
    let first_table = TableBinding {
        schema: select.schema.clone(),
        indexes: select.indexes.clone(),
        qualifier: select.from_qualifier.clone(),
        source: select.from_source.clone(),
    };

    let mut all_where = Vec::new();
    if let Some(ref filter) = select.filter {
        flatten_and(filter, &mut all_where);
    }

    // Only a leading group of unrestricted inner joins can be reordered.
    // A later RIGHT/FULL can null-extend the entire prefix. Keep WHERE above
    // that barrier, including predicates that only reference the first table.
    let preserve_right = select.joins.iter().any(|j| j.join_type.preserves_right());
    let inner_prefix_joins = select
        .joins
        .iter()
        .take_while(|j| {
            !preserve_right
                && !matches!(j.table.source, TableSource::Rows(_))
                && !j.ordered
                && j.join_type == JoinType::Inner
        })
        .count();

    let mut inner_tables = Vec::with_capacity(1 + inner_prefix_joins);
    inner_tables.push(first_table);
    for j in &select.joins[..inner_prefix_joins] {
        inner_tables.push(j.table.clone());
    }

    let inner_qualifiers: HashSet<String> = inner_tables
        .iter()
        .map(|t| t.qualifier.to_ascii_lowercase())
        .collect();

    // Partition WHERE conjuncts: single-table filters inside the INNER prefix can be pushed
    // into those table scans; INNER equijoin / cross-table INNER filters join the inner pool;
    // any predicate touching post-LEFT-JOIN tables stays in `residual_where` above all joins.
    let mut pushed_single: Vec<Vec<Expr>> = vec![Vec::new(); inner_tables.len()];
    let mut inner_predicates = Vec::new();
    let mut residual_where = Vec::new();

    for j in &select.joins[..inner_prefix_joins] {
        if let Some(ref on_expr) = j.on {
            flatten_and(on_expr, &mut inner_predicates);
        }
    }

    let full_schema_cols = &select.output_columns;
    for conj in all_where {
        if preserve_right {
            residual_where.push(conj);
            continue;
        }
        if let QualifierRefs::Resolved(refs) = referenced_qualifiers(&conj, full_schema_cols) {
            if refs.len() == 1 {
                let only_qual = &refs[0];
                if let Some(pos) = inner_tables
                    .iter()
                    .position(|t| t.qualifier.eq_ignore_ascii_case(only_qual))
                {
                    pushed_single[pos].push(conj);
                    continue;
                }
            } else if !refs.is_empty()
                && inner_prefix_joins > 0
                && refs
                    .iter()
                    .all(|q| inner_qualifiers.contains(&q.to_ascii_lowercase()))
            {
                inner_predicates.push(conj);
                continue;
            }
        } else if select.joins.is_empty() && inner_tables.len() == 1 {
            pushed_single[0].push(conj);
            continue;
        }
        residual_where.push(conj);
    }

    let mut current = if inner_tables.len() == 1 {
        let tbl = &inner_tables[0];
        let (op, est_rows, est_cost, left_order_by_satisfied) =
            plan_table_source_costed(tbl, &pushed_single[0], select, stats);
        JoinStepResult {
            op,
            columns: BoundColumn::from_table(&tbl.qualifier, &tbl.schema),
            est_rows,
            est_cost,
            left_order_by_satisfied,
        }
    } else {
        plan_reordered_inner_group(
            &inner_tables,
            &pushed_single,
            &inner_predicates,
            select,
            stats,
        )
    };

    // Apply joins at and beyond the first barrier in syntactic order.
    for join in &select.joins[inner_prefix_joins..] {
        let mut on_conjuncts = Vec::new();
        if let Some(ref on_expr) = join.on {
            flatten_and(on_expr, &mut on_conjuncts);
        }
        current = build_join_step_from_ref(
            &current,
            &join.table,
            join.join_type,
            &on_conjuncts,
            &[],
            select,
            &residual_where,
            stats,
        );
    }

    if let Some(predicate) = combine_conjuncts(&residual_where) {
        let cols = current.columns.clone();
        current.op = PhysicalOperator::Filter {
            input: Box::new(current.op),
            row_columns: cols,
            predicate,
        };
    }

    (
        current.op,
        current.columns,
        !preserve_right && current.left_order_by_satisfied,
    )
}

fn plan_reordered_inner_group(
    tables: &[TableBinding],
    pushed_single: &[Vec<Expr>],
    inner_predicates: &[Expr],
    select: &SelectPlan,
    stats: &DatabaseStats,
) -> JoinStepResult {
    let n = tables.len();
    if n <= 8 {
        return plan_dp_inner_group(tables, pushed_single, inner_predicates, select, stats);
    }
    plan_greedy_inner_group(tables, pushed_single, inner_predicates, select, stats)
}

#[allow(clippy::too_many_lines)]
fn plan_dp_inner_group(
    tables: &[TableBinding],
    pushed_single: &[Vec<Expr>],
    inner_predicates: &[Expr],
    select: &SelectPlan,
    stats: &DatabaseStats,
) -> JoinStepResult {
    struct DpState {
        result: JoinStepResult,
        pred_used: Vec<bool>,
        effective_cost: f64,
    }

    let n = tables.len();
    let total_masks = 1usize << n;
    let mut dp: Vec<Option<DpState>> = Vec::with_capacity(total_masks);
    dp.resize_with(total_masks, || None);

    for i in 0..n {
        let tbl = &tables[i];
        let (op, est_rows, est_cost, left_order_by_satisfied) =
            plan_table_source_costed(tbl, &pushed_single[i], select, stats);
        let result = JoinStepResult {
            op,
            columns: BoundColumn::from_table(&tbl.qualifier, &tbl.schema),
            est_rows,
            est_cost,
            left_order_by_satisfied,
        };
        dp[1usize << i] = Some(DpState {
            effective_cost: result.est_cost,
            result,
            pred_used: vec![false; inner_predicates.len()],
        });
    }

    for size in 2..=n {
        for mask in 1..total_masks {
            if mask.count_ones() as usize != size {
                continue;
            }
            // Check whether any transition into `mask` has a connecting join predicate.
            let mut has_connected = false;
            for (cand_idx, cand_tbl) in tables.iter().enumerate().take(n) {
                if (mask & (1usize << cand_idx)) == 0 {
                    continue;
                }
                let prev_mask = mask ^ (1usize << cand_idx);
                if let Some(ref prev) = dp[prev_mask] {
                    let (preds, _) = collect_applicable_predicates(
                        inner_predicates,
                        &prev.pred_used,
                        &prev.result.columns,
                        &cand_tbl.qualifier,
                        select,
                    );
                    if !preds.is_empty() {
                        has_connected = true;
                        break;
                    }
                }
            }

            let mut best_for_mask: Option<DpState> = None;
            for cand_idx in 0..n {
                if (mask & (1usize << cand_idx)) == 0 {
                    continue;
                }
                let prev_mask = mask ^ (1usize << cand_idx);
                let Some(ref prev) = dp[prev_mask] else {
                    continue;
                };
                let cand_tbl = &tables[cand_idx];
                let (step_preds, step_pred_indices) = collect_applicable_predicates(
                    inner_predicates,
                    &prev.pred_used,
                    &prev.result.columns,
                    &cand_tbl.qualifier,
                    select,
                );
                if has_connected && step_preds.is_empty() {
                    continue;
                }
                let step = build_join_step_from_ref(
                    &prev.result,
                    cand_tbl,
                    JoinType::Inner,
                    &step_preds,
                    &pushed_single[cand_idx],
                    select,
                    inner_predicates,
                    stats,
                );
                let mut next_pred_used = prev.pred_used.clone();
                for idx in step_pred_indices {
                    next_pred_used[idx] = true;
                }
                let mut eff = step.est_cost;
                if size == n && !select.order_by.is_empty() && !step.left_order_by_satisfied {
                    let r = step.est_rows.max(1.0);
                    eff += r * r.max(2.0).log2() * 0.08;
                }
                if best_for_mask
                    .as_ref()
                    .is_none_or(|b| eff < b.effective_cost)
                {
                    best_for_mask = Some(DpState {
                        result: step,
                        pred_used: next_pred_used,
                        effective_cost: eff,
                    });
                }
            }
            dp[mask] = best_for_mask;
        }
    }

    let mut final_state = dp[total_masks - 1]
        .take()
        .expect("at least one table in inner join group");
    let leftover: Vec<Expr> = inner_predicates
        .iter()
        .enumerate()
        .filter(|(i, _)| !final_state.pred_used[*i])
        .map(|(_, e)| e.clone())
        .collect();
    if let Some(extra) = combine_conjuncts(&leftover) {
        final_state.result.op = PhysicalOperator::Filter {
            input: Box::new(final_state.result.op),
            row_columns: final_state.result.columns.clone(),
            predicate: extra,
        };
    }
    final_state.result
}

fn plan_greedy_inner_group(
    tables: &[TableBinding],
    pushed_single: &[Vec<Expr>],
    inner_predicates: &[Expr],
    select: &SelectPlan,
    stats: &DatabaseStats,
) -> JoinStepResult {
    let n = tables.len();
    let mut best_overall: Option<(JoinStepResult, f64)> = None;

    for start_idx in 0..n {
        let start_tbl = &tables[start_idx];
        let (start_op, start_rows, start_cost, left_order_by_satisfied) =
            plan_table_source_costed(start_tbl, &pushed_single[start_idx], select, stats);
        let mut chain = JoinStepResult {
            op: start_op,
            columns: BoundColumn::from_table(&start_tbl.qualifier, &start_tbl.schema),
            est_rows: start_rows,
            est_cost: start_cost,
            left_order_by_satisfied,
        };

        let mut joined = vec![false; n];
        joined[start_idx] = true;
        let mut pred_used = vec![false; inner_predicates.len()];

        for _ in 1..n {
            let mut best_next_idx = None;
            let mut best_step: Option<(JoinStepResult, Vec<usize>)> = None;

            for cand_idx in 0..n {
                if joined[cand_idx] {
                    continue;
                }
                let cand_tbl = &tables[cand_idx];
                let (step_preds, step_pred_indices) = collect_applicable_predicates(
                    inner_predicates,
                    &pred_used,
                    &chain.columns,
                    &cand_tbl.qualifier,
                    select,
                );
                let step = build_join_step_from_ref(
                    &chain,
                    cand_tbl,
                    JoinType::Inner,
                    &step_preds,
                    &pushed_single[cand_idx],
                    select,
                    inner_predicates,
                    stats,
                );
                if best_step
                    .as_ref()
                    .is_none_or(|(b, _)| step.est_cost < b.est_cost)
                {
                    best_next_idx = Some(cand_idx);
                    best_step = Some((step, step_pred_indices));
                }
            }

            let next_idx = best_next_idx.expect("unjoined table exists");
            let (chosen_step, used_indices) = best_step.expect("step candidate exists");
            joined[next_idx] = true;
            for idx in used_indices {
                pred_used[idx] = true;
            }
            chain = chosen_step;
        }

        // Attach any predicates that didn't bind at intermediate steps (e.g., constant predicates).
        let leftover: Vec<Expr> = inner_predicates
            .iter()
            .enumerate()
            .filter(|(i, _)| !pred_used[*i])
            .map(|(_, e)| e.clone())
            .collect();
        if let Some(extra) = combine_conjuncts(&leftover) {
            chain.op = PhysicalOperator::Filter {
                input: Box::new(chain.op),
                row_columns: chain.columns.clone(),
                predicate: extra,
            };
        }

        let effective_cost = if !select.order_by.is_empty() && !chain.left_order_by_satisfied {
            let r = chain.est_rows.max(1.0);
            chain.est_cost + r * r.max(2.0).log2() * 0.08
        } else {
            chain.est_cost
        };

        if best_overall
            .as_ref()
            .is_none_or(|(_, best_cost)| effective_cost < *best_cost)
        {
            best_overall = Some((chain, effective_cost));
        }
    }

    best_overall
        .map(|(res, _)| res)
        .expect("at least one table in inner join group")
}

#[allow(clippy::too_many_arguments)]
fn build_join_step_from_ref(
    left: &JoinStepResult,
    right: &TableBinding,
    join_type: JoinType,
    on_conjuncts: &[Expr],
    right_pushed_where: &[Expr],
    select: &SelectPlan,
    external_exprs: &[Expr],
    stats: &DatabaseStats,
) -> JoinStepResult {
    let right_cols = BoundColumn::from_table(&right.qualifier, &right.schema);
    let mut combined_cols = left.columns.clone();
    combined_cols.extend(right_cols.iter().cloned());

    // A lookup-only join cannot enumerate unmatched right rows.
    let indexed = if join_type.preserves_right() {
        None
    } else {
        try_best_index_join(
            left,
            right,
            &right_cols,
            join_type,
            on_conjuncts,
            right_pushed_where,
            select,
            external_exprs,
            stats,
        )
    };
    // A lateral source must be opened after binding each preceding row.
    let hashed = if matches!(right.source, TableSource::Rows(_)) {
        None
    } else {
        try_hash_join(
            left,
            right,
            &right_cols,
            &combined_cols,
            join_type,
            on_conjuncts,
            right_pushed_where,
            select,
            stats,
        )
    };

    match (indexed, hashed) {
        (Some(idx), Some(hsh)) => {
            let has_stats = stats.table(&right.schema.name).is_some();
            if !has_stats || idx.est_cost <= hsh.est_cost {
                return idx;
            }
            return hsh;
        }
        (Some(idx), None) => return idx,
        (None, Some(hsh)) => return hsh,
        (None, None) => {}
    }

    // Fallback: materialized NestedLoopJoin (with index scan possible on `right` for its own pushed filter).
    let (right_op, _right_rows, _right_cost, _) =
        plan_table_source_costed(right, right_pushed_where, select, stats);
    let step_cost =
        CostModel::estimate_join_step_cost(left.est_rows, &right.schema, stats, None, false);

    JoinStepResult {
        op: PhysicalOperator::NestedLoopJoin {
            left: Box::new(left.op.clone()),
            right: Box::new(right_op),
            join_type,
            left_columns: left.columns.clone(),
            right_columns: right_cols,
            on: combine_conjuncts(on_conjuncts),
        },
        columns: combined_cols,
        est_rows: step_cost.scan_rows,
        est_cost: left.est_cost + step_cost.total_cost,
        left_order_by_satisfied: left.left_order_by_satisfied,
    }
}

#[allow(clippy::too_many_arguments)]
fn try_best_index_join(
    left: &JoinStepResult,
    right: &TableBinding,
    right_cols: &[BoundColumn],
    join_type: JoinType,
    on_conjuncts: &[Expr],
    right_pushed_where: &[Expr],
    select: &SelectPlan,
    external_exprs: &[Expr],
    stats: &DatabaseStats,
) -> Option<JoinStepResult> {
    if !matches!(right.source, TableSource::BaseTable) {
        return None;
    }
    let mut combined_cols = left.columns.clone();
    combined_cols.extend(right_cols.iter().cloned());

    let mut best: Option<(JoinStepResult, f64)> = None;

    for index in &right.indexes {
        if let Some(ref pred) = index.where_clause {
            let mut available = on_conjuncts.to_vec();
            if join_type != JoinType::Left {
                available.extend(right_pushed_where.iter().cloned());
            }
            if !super::physical::expr_implies_partial_predicate(&available, pred) {
                continue;
            }
        }
        if !right.schema.without_rowid
            && let Some(cand) = try_secondary_index_join(
                left,
                right,
                index,
                right_cols,
                &combined_cols,
                join_type,
                on_conjuncts,
                right_pushed_where,
                select,
                external_exprs,
                stats,
            )
            && best.as_ref().is_none_or(|(_, c)| cand.est_cost < *c)
        {
            let cost = cand.est_cost;
            best = Some((cand, cost));
        }
    }

    if let Some(pk_cand) = try_rowid_lookup_join(
        left,
        right,
        right_cols,
        &combined_cols,
        join_type,
        on_conjuncts,
        right_pushed_where,
        stats,
    ) && best.as_ref().is_none_or(|(_, c)| pk_cand.est_cost < *c)
    {
        let cost = pk_cand.est_cost;
        best = Some((pk_cand, cost));
    }

    best.map(|(res, _)| res)
}

#[allow(clippy::too_many_arguments)]
fn try_hash_join(
    left: &JoinStepResult,
    right: &TableBinding,
    right_cols: &[BoundColumn],
    combined_cols: &[BoundColumn],
    join_type: JoinType,
    on_conjuncts: &[Expr],
    right_pushed_where: &[Expr],
    select: &SelectPlan,
    stats: &DatabaseStats,
) -> Option<JoinStepResult> {
    let mut used = vec![false; on_conjuncts.len()];
    let mut hash_keys = Vec::new();

    for (idx, expr) in on_conjuncts.iter().enumerate() {
        let Expr::Binary {
            left: lhs,
            op: BinaryOp::Eq,
            right: rhs,
        } = expr
        else {
            continue;
        };
        let (left_expr, right_expr) = if is_side_join_expr(lhs, &left.columns, right_cols)
            && is_side_join_expr(rhs, right_cols, &left.columns)
        {
            (lhs.as_ref().clone(), rhs.as_ref().clone())
        } else if is_side_join_expr(rhs, &left.columns, right_cols)
            && is_side_join_expr(lhs, right_cols, &left.columns)
        {
            (rhs.as_ref().clone(), lhs.as_ref().clone())
        } else {
            continue;
        };

        let left_affinity = expr_affinity_in_bound(&left_expr, &left.columns);
        let right_affinity = expr_affinity_in_bound(&right_expr, right_cols);
        let collation =
            binary_compare_collation_in_bound(lhs, rhs, combined_cols).unwrap_or(Collation::Binary);
        used[idx] = true;
        hash_keys.push(HashJoinKey {
            left_expr,
            right_expr,
            left_affinity,
            right_affinity,
            collation,
        });
    }

    if hash_keys.is_empty() {
        return None;
    }

    let residual: Vec<Expr> = on_conjuncts
        .iter()
        .enumerate()
        .filter(|(i, _)| !used[*i])
        .map(|(_, e)| e.clone())
        .collect();
    let (right_op, right_rows, _right_cost, _) =
        plan_table_source_costed(right, right_pushed_where, select, stats);
    let step_cost =
        CostModel::estimate_hash_join_cost(left.est_rows, &right.schema, stats, right_rows);

    let build_on_left =
        join_type == JoinType::Inner && !left.left_order_by_satisfied && left.est_rows < right_rows;

    Some(JoinStepResult {
        op: PhysicalOperator::HashJoin {
            left: Box::new(left.op.clone()),
            right: Box::new(right_op),
            join_type,
            left_columns: left.columns.clone(),
            right_columns: right_cols.to_vec(),
            hash_keys,
            residual_on: combine_conjuncts(&residual),
            build_on_left,
        },
        columns: combined_cols.to_vec(),
        est_rows: step_cost.scan_rows,
        est_cost: left.est_cost + step_cost.total_cost,
        left_order_by_satisfied: left.left_order_by_satisfied && !build_on_left,
    })
}

fn is_side_join_expr(expr: &Expr, side: &[BoundColumn], other: &[BoundColumn]) -> bool {
    let mut saw_col = false;
    try_visit_expr(expr, &mut |e| match e {
        Expr::Column { table, name } => {
            saw_col = true;
            let ok = if let Some(q) = table {
                side.iter().any(|c| {
                    c.qualifier.eq_ignore_ascii_case(q) && c.column.name.eq_ignore_ascii_case(name)
                })
            } else {
                let in_side = side
                    .iter()
                    .filter(|c| c.column.name.eq_ignore_ascii_case(name))
                    .count();
                let in_other = other
                    .iter()
                    .any(|c| c.column.name.eq_ignore_ascii_case(name));
                in_side == 1 && !in_other
            };
            if ok { Ok(true) } else { Err(()) }
        }
        Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::ScalarSubquery(_) => Err(()),
        _ => Ok(true),
    })
    .is_ok()
        && saw_col
}

#[allow(clippy::too_many_arguments)]
fn try_secondary_index_join(
    left: &JoinStepResult,
    right: &TableBinding,
    index: &IndexSchema,
    right_cols: &[BoundColumn],
    combined_cols: &[BoundColumn],
    join_type: JoinType,
    on_conjuncts: &[Expr],
    right_pushed_where: &[Expr],
    select: &SelectPlan,
    external_exprs: &[Expr],
    stats: &DatabaseStats,
) -> Option<JoinStepResult> {
    let mut used = vec![false; on_conjuncts.len()];
    let mut lookup_keys = Vec::new();

    for idx_col in &index.columns {
        let Some(col_idx) = idx_col.column_index else {
            break;
        };
        if !col_is_index_compatible(&right.schema, col_idx, idx_col.collation) {
            break;
        }
        let right_col_name = &right.schema.columns[col_idx].name;
        if let Some((c_idx, outer_expr)) = find_join_eq_for_col(
            on_conjuncts,
            &used,
            &left.columns,
            &right.qualifier,
            &right.schema,
            col_idx,
            right_col_name,
        ) {
            used[c_idx] = true;
            if let Expr::Binary { left, right, .. } = &on_conjuncts[c_idx]
                && binary_compare_collation_in_bound(left, right, combined_cols).ok()
                    != Some(idx_col.collation)
            {
                break;
            }
            lookup_keys.push((outer_expr, col_idx));
        } else {
            break;
        }
    }

    if lookup_keys.is_empty() {
        return None;
    }

    let mut residual: Vec<Expr> = on_conjuncts
        .iter()
        .enumerate()
        .filter(|(i, _)| !used[*i])
        .map(|(_, e)| e.clone())
        .collect();
    if join_type == JoinType::Inner {
        residual.extend(right_pushed_where.iter().cloned());
    } else if !right_pushed_where.is_empty() {
        return None;
    }

    let covering = is_covering_for_join(right, index, select, &residual, external_exprs);
    let prefix_len = lookup_keys.len();
    let step_cost = CostModel::estimate_join_step_cost(
        left.est_rows,
        &right.schema,
        stats,
        Some((index, prefix_len)),
        false,
    );
    let op = PhysicalOperator::IndexNestedLoopJoin {
        left: Box::new(left.op.clone()),
        left_columns: left.columns.clone(),
        right_schema: right.schema.clone(),
        right_qualifier: right.qualifier.clone(),
        right_index: Some(index.clone()),
        right_columns: right_cols.to_vec(),
        join_type,
        lookup_keys,
        covering,
        residual_on: combine_conjuncts(&residual),
    };
    Some(JoinStepResult {
        op,
        columns: combined_cols.to_vec(),
        est_rows: step_cost.scan_rows,
        est_cost: left.est_cost + step_cost.total_cost,
        left_order_by_satisfied: left.left_order_by_satisfied,
    })
}

#[allow(clippy::too_many_arguments)]
fn try_rowid_lookup_join(
    left: &JoinStepResult,
    right: &TableBinding,
    right_cols: &[BoundColumn],
    combined_cols: &[BoundColumn],
    join_type: JoinType,
    on_conjuncts: &[Expr],
    right_pushed_where: &[Expr],
    stats: &DatabaseStats,
) -> Option<JoinStepResult> {
    let pk_idx = right.schema.rowid_alias_index()?;
    let mut used = vec![false; on_conjuncts.len()];
    let pk_name = &right.schema.columns[pk_idx].name;
    let (c_idx, outer_expr) = find_join_eq_for_col(
        on_conjuncts,
        &used,
        &left.columns,
        &right.qualifier,
        &right.schema,
        pk_idx,
        pk_name,
    )?;
    used[c_idx] = true;
    let mut residual: Vec<Expr> = on_conjuncts
        .iter()
        .enumerate()
        .filter(|(i, _)| !used[*i])
        .map(|(_, e)| e.clone())
        .collect();
    if join_type == JoinType::Inner {
        residual.extend(right_pushed_where.iter().cloned());
    } else if !right_pushed_where.is_empty() {
        return None;
    }

    let step_cost =
        CostModel::estimate_join_step_cost(left.est_rows, &right.schema, stats, None, true);
    let op = PhysicalOperator::IndexNestedLoopJoin {
        left: Box::new(left.op.clone()),
        left_columns: left.columns.clone(),
        right_schema: right.schema.clone(),
        right_qualifier: right.qualifier.clone(),
        right_index: None,
        right_columns: right_cols.to_vec(),
        join_type,
        lookup_keys: vec![(outer_expr, pk_idx)],
        covering: false,
        residual_on: combine_conjuncts(&residual),
    };
    Some(JoinStepResult {
        op,
        columns: combined_cols.to_vec(),
        est_rows: step_cost.scan_rows,
        est_cost: left.est_cost + step_cost.total_cost,
        left_order_by_satisfied: left.left_order_by_satisfied,
    })
}

fn find_join_eq_for_col(
    on_conjuncts: &[Expr],
    used: &[bool],
    left_columns: &[BoundColumn],
    right_qualifier: &str,
    right_schema: &TableSchema,
    right_col_idx: usize,
    right_col_name: &str,
) -> Option<(usize, Expr)> {
    for (idx, expr) in on_conjuncts.iter().enumerate() {
        if used[idx] {
            continue;
        }
        let Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = expr
        else {
            continue;
        };

        let outer_candidate = if is_target_col(left, left_columns, right_qualifier, right_col_name)
        {
            Some(right.as_ref())
        } else if is_target_col(right, left_columns, right_qualifier, right_col_name) {
            Some(left.as_ref())
        } else {
            None
        };

        if let Some(outer_expr) = outer_candidate
            && expr_uses_only_columns(outer_expr, left_columns)
            && join_key_affinity_compatible(left_columns, outer_expr, right_schema, right_col_idx)
        {
            return Some((idx, outer_expr.clone()));
        }
    }
    None
}

fn is_target_col(
    expr: &Expr,
    left_columns: &[BoundColumn],
    right_qualifier: &str,
    right_col_name: &str,
) -> bool {
    let Expr::Column { table, name } = expr else {
        return false;
    };
    if !name.eq_ignore_ascii_case(right_col_name) {
        return false;
    }
    match table {
        Some(q) => q.eq_ignore_ascii_case(right_qualifier),
        None => !left_columns
            .iter()
            .any(|c| c.column.name.eq_ignore_ascii_case(name)),
    }
}

fn expr_uses_only_columns(expr: &Expr, allowed: &[BoundColumn]) -> bool {
    try_visit_expr(expr, &mut |e| match e {
        Expr::Column { table, name } => {
            let ok = match table {
                Some(q) => allowed.iter().any(|c| {
                    c.qualifier.eq_ignore_ascii_case(q) && c.column.name.eq_ignore_ascii_case(name)
                }),
                None => {
                    allowed
                        .iter()
                        .filter(|c| c.column.name.eq_ignore_ascii_case(name))
                        .count()
                        == 1
                }
            };
            if ok { Ok(true) } else { Err(()) }
        }
        Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::ScalarSubquery(_) => Err(()),
        _ => Ok(true),
    })
    .is_ok()
}

fn join_key_affinity_compatible(
    left_columns: &[BoundColumn],
    outer_expr: &Expr,
    right_schema: &TableSchema,
    right_col_idx: usize,
) -> bool {
    let right_aff = right_schema.columns[right_col_idx].affinity;
    let outer_aff = match outer_expr {
        Expr::Column { table, name } => left_columns
            .iter()
            .find(|c| {
                c.column.name.eq_ignore_ascii_case(name)
                    && table
                        .as_ref()
                        .is_none_or(|q| c.qualifier.eq_ignore_ascii_case(q))
            })
            .map(|c| c.column.affinity),
        _ => None,
    };
    match right_aff {
        Affinity::Integer | Affinity::Numeric | Affinity::Real => true,
        Affinity::Text => matches!(outer_aff, None | Some(Affinity::Text | Affinity::Blob)),
        Affinity::Blob => outer_aff.is_none() || outer_aff == Some(Affinity::Blob),
    }
}

fn is_covering_for_join(
    right: &TableBinding,
    index: &IndexSchema,
    select: &SelectPlan,
    residual_on: &[Expr],
    external_exprs: &[Expr],
) -> bool {
    let mut needed_cols = Vec::new();
    for proj in &select.projections {
        collect_table_col_indices(&proj.expr, right, &select.output_columns, &mut needed_cols);
    }
    for gb in &select.group_by {
        collect_table_col_indices(gb, right, &select.output_columns, &mut needed_cols);
    }
    if let Some(ref having) = select.having {
        collect_table_col_indices(having, right, &select.output_columns, &mut needed_cols);
    }
    for item in &select.order_by {
        collect_table_col_indices(&item.expr, right, &select.output_columns, &mut needed_cols);
    }
    if let Some(ref filter) = select.filter {
        collect_table_col_indices(filter, right, &select.output_columns, &mut needed_cols);
    }
    for join in &select.joins {
        if let Some(ref on) = join.on {
            collect_table_col_indices(on, right, &select.output_columns, &mut needed_cols);
        }
    }
    for expr in residual_on {
        collect_table_col_indices(expr, right, &select.output_columns, &mut needed_cols);
    }
    for expr in external_exprs {
        collect_table_col_indices(expr, right, &select.output_columns, &mut needed_cols);
    }
    for sq in &select.subqueries {
        if sq.is_correlated {
            collect_subquery_plan_table_col_indices(&sq.plan, right, &mut needed_cols);
        }
    }

    let rowid_alias = right.schema.rowid_alias_index();
    needed_cols.into_iter().all(|col_idx| {
        Some(col_idx) == rowid_alias
            || index
                .columns
                .iter()
                .any(|ic| ic.column_index == Some(col_idx))
    })
}

fn collect_subquery_plan_table_col_indices(
    plan: &crate::planner::LogicalPlan,
    table: &TableBinding,
    out: &mut Vec<usize>,
) {
    match plan {
        crate::planner::LogicalPlan::Select(sel) => {
            for proj in &sel.projections {
                collect_subquery_expr_table_col_indices(&proj.expr, table, out);
            }
            if let Some(ref f) = sel.filter {
                collect_subquery_expr_table_col_indices(f, table, out);
            }
            for join in &sel.joins {
                if let Some(ref on) = join.on {
                    collect_subquery_expr_table_col_indices(on, table, out);
                }
            }
            for gb in &sel.group_by {
                collect_subquery_expr_table_col_indices(gb, table, out);
            }
            if let Some(ref h) = sel.having {
                collect_subquery_expr_table_col_indices(h, table, out);
            }
            for item in &sel.order_by {
                collect_subquery_expr_table_col_indices(&item.expr, table, out);
            }
            for sq in &sel.subqueries {
                collect_subquery_plan_table_col_indices(&sq.plan, table, out);
            }
        }
        crate::planner::LogicalPlan::ConstantSelect(sel) => {
            for proj in &sel.projections {
                collect_subquery_expr_table_col_indices(&proj.expr, table, out);
            }
            for sq in &sel.subqueries {
                collect_subquery_plan_table_col_indices(&sq.plan, table, out);
            }
        }
        crate::planner::LogicalPlan::CompoundSelect(comp) => {
            collect_subquery_plan_table_col_indices(&comp.left, table, out);
            collect_subquery_plan_table_col_indices(&comp.right, table, out);
            for item in &comp.order_by {
                collect_subquery_expr_table_col_indices(&item.expr, table, out);
            }
        }
        crate::planner::LogicalPlan::WithQuery(wq) => {
            for cte in &wq.ctes {
                collect_subquery_plan_table_col_indices(&cte.query, table, out);
            }
            collect_subquery_plan_table_col_indices(&wq.body, table, out);
        }
        _ => {}
    }
}

fn collect_subquery_expr_table_col_indices(
    expr: &Expr,
    table: &TableBinding,
    out: &mut Vec<usize>,
) {
    visit_expr(expr, &mut |e| {
        if let Expr::Column { table: qual, name } = e {
            let belongs = match qual.as_deref() {
                Some(q) => {
                    q.eq_ignore_ascii_case(&table.qualifier)
                        || q.eq_ignore_ascii_case(&table.schema.name)
                }
                None => true,
            };
            if belongs
                && let Some(idx) = table.schema.column_index(name)
                && !out.contains(&idx)
            {
                out.push(idx);
            }
        }
    });
}

fn collect_table_col_indices(
    expr: &Expr,
    table: &TableBinding,
    all_columns: &[BoundColumn],
    out: &mut Vec<usize>,
) {
    visit_expr(expr, &mut |e| {
        if let Expr::Column { table: qual, name } = e {
            let belongs = if let Some(q) = qual {
                q.eq_ignore_ascii_case(&table.qualifier)
            } else {
                let count = all_columns
                    .iter()
                    .filter(|c| c.column.name.eq_ignore_ascii_case(name))
                    .count();
                count == 1 && table.schema.column_index(name).is_some()
            };
            if belongs
                && let Some(idx) = table.schema.column_index(name)
                && !out.contains(&idx)
            {
                out.push(idx);
            }
        }
    });
}

fn collect_applicable_predicates(
    predicates: &[Expr],
    used: &[bool],
    left_columns: &[BoundColumn],
    right_qualifier: &str,
    select: &SelectPlan,
) -> (Vec<Expr>, Vec<usize>) {
    let mut allowed: HashSet<String> = left_columns
        .iter()
        .map(|c| c.qualifier.to_ascii_lowercase())
        .collect();
    allowed.insert(right_qualifier.to_ascii_lowercase());

    let mut matched = Vec::new();
    let mut indices = Vec::new();
    for (idx, expr) in predicates.iter().enumerate() {
        if used[idx] {
            continue;
        }
        if let QualifierRefs::Resolved(refs) = referenced_qualifiers(expr, &select.output_columns)
            && !refs.is_empty()
            && refs.iter().any(|q| q.eq_ignore_ascii_case(right_qualifier))
            && refs
                .iter()
                .all(|q| allowed.contains(&q.to_ascii_lowercase()))
        {
            matched.push(expr.clone());
            indices.push(idx);
        }
    }
    (matched, indices)
}

/// Three-state column qualifier resolution for predicate pushdown.
pub(crate) enum QualifierRefs {
    Resolved(Vec<String>),
    Ambiguous,
    Unresolved,
}

pub(crate) fn referenced_qualifiers(expr: &Expr, all_columns: &[BoundColumn]) -> QualifierRefs {
    enum State {
        Ambiguous,
        Unresolved,
    }

    let mut out = Vec::new();
    match try_visit_expr(expr, &mut |e| {
        if let Expr::Column { table, name } = e {
            let qual = if let Some(q) = table {
                let exists = all_columns.iter().any(|c| {
                    c.qualifier.eq_ignore_ascii_case(q) && c.column.name.eq_ignore_ascii_case(name)
                });
                if !exists {
                    return Err(State::Unresolved);
                }
                q.clone()
            } else {
                let mut found: Option<&str> = None;
                for c in all_columns {
                    if c.column.name.eq_ignore_ascii_case(name) {
                        if found.is_some() {
                            return Err(State::Ambiguous);
                        }
                        found = Some(&c.qualifier);
                    }
                }
                let Some(q) = found else {
                    return Err(State::Unresolved);
                };
                q.to_owned()
            };
            if !out
                .iter()
                .any(|existing: &String| existing.eq_ignore_ascii_case(&qual))
            {
                out.push(qual);
            }
        }
        Ok(true)
    }) {
        Ok(()) => QualifierRefs::Resolved(out),
        Err(State::Ambiguous) => QualifierRefs::Ambiguous,
        Err(State::Unresolved) => QualifierRefs::Unresolved,
    }
}
