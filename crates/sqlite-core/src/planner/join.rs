//! Cost-aware join ordering and indexed nested-loop join planning.

use std::collections::HashSet;

use sqlite_types::Affinity;

use crate::planner::physical::{
    PhysicalOperator, col_is_index_compatible, combine_conjuncts, flatten_and,
    plan_table_source_costed,
};
use crate::planner::{CostModel, SelectPlan, TableBinding};
use crate::schema::{BoundColumn, DatabaseStats, IndexSchema, TableSchema};
use crate::sql::{BinaryOp, Expr, JoinType};

struct JoinStepResult {
    op: PhysicalOperator,
    columns: Vec<BoundColumn>,
    est_rows: f64,
    est_cost: f64,
}

pub(crate) fn plan_join_pipeline(
    select: &SelectPlan,
    stats: &DatabaseStats,
) -> (PhysicalOperator, Vec<BoundColumn>) {
    let first_table = TableBinding {
        schema: select.schema.clone(),
        indexes: select.indexes.clone(),
        qualifier: select.from_qualifier.clone(),
    };

    let mut all_where = Vec::new();
    if let Some(ref filter) = select.filter {
        flatten_and(filter, &mut all_where);
    }

    // Count contiguous leading INNER JOINs; everything up to `inner_prefix_len` can be reordered.
    let inner_prefix_joins = select
        .joins
        .iter()
        .take_while(|j| j.join_type == JoinType::Inner)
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
        let refs = referenced_qualifiers(&conj, full_schema_cols);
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
        residual_where.push(conj);
    }

    let mut current = if inner_tables.len() == 1 {
        let tbl = &inner_tables[0];
        let (op, est_rows, est_cost) =
            plan_table_source_costed(tbl, &pushed_single[0], select, stats);
        JoinStepResult {
            op,
            columns: BoundColumn::from_table(&tbl.qualifier, &tbl.schema),
            est_rows,
            est_cost,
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

    // Apply remaining LEFT (or post-LEFT) joins in exact syntactic order.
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

    (current.op, current.columns)
}

fn plan_reordered_inner_group(
    tables: &[TableBinding],
    pushed_single: &[Vec<Expr>],
    inner_predicates: &[Expr],
    select: &SelectPlan,
    stats: &DatabaseStats,
) -> JoinStepResult {
    let n = tables.len();
    let mut best_overall: Option<JoinStepResult> = None;

    for start_idx in 0..n {
        let start_tbl = &tables[start_idx];
        let (start_op, start_rows, start_cost) =
            plan_table_source_costed(start_tbl, &pushed_single[start_idx], select, stats);
        let mut chain = JoinStepResult {
            op: start_op,
            columns: BoundColumn::from_table(&start_tbl.qualifier, &start_tbl.schema),
            est_rows: start_rows,
            est_cost: start_cost,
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

        if best_overall
            .as_ref()
            .is_none_or(|b| chain.est_cost < b.est_cost)
        {
            best_overall = Some(chain);
        }
    }

    best_overall.expect("at least one table in inner join group")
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

    // Only attempt IndexNestedLoopJoin when `right` has no pushed non-join single-table filter
    // (or include pushed filter in `residual_on` for INNER JOIN).
    if let Some(indexed) = try_best_index_join(
        left,
        right,
        &right_cols,
        join_type,
        on_conjuncts,
        right_pushed_where,
        select,
        external_exprs,
        stats,
    ) {
        return indexed;
    }

    // Fallback: materialized NestedLoopJoin (with index scan possible on `right` for its own pushed filter).
    let (right_op, _right_rows, _right_cost) =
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
    let mut combined_cols = left.columns.clone();
    combined_cols.extend(right_cols.iter().cloned());

    let mut best: Option<(JoinStepResult, f64)> = None;

    for index in &right.indexes {
        if let Some(cand) = try_secondary_index_join(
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
        ) && best.as_ref().is_none_or(|(_, c)| cand.est_cost < *c)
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
        if !col_is_index_compatible(&right.schema, idx_col.column_index, idx_col.collation) {
            break;
        }
        let right_col_name = &right.schema.columns[idx_col.column_index].name;
        if let Some((c_idx, outer_expr)) = find_join_eq_for_col(
            on_conjuncts,
            &used,
            &left.columns,
            &right.qualifier,
            &right.schema,
            idx_col.column_index,
            right_col_name,
        ) {
            used[c_idx] = true;
            lookup_keys.push((outer_expr, idx_col.column_index));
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
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } => true,
        Expr::Column { table, name } => match table {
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
        },
        Expr::Function { args, .. } => args.iter().all(|a| expr_uses_only_columns(a, allowed)),
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } => {
            expr_uses_only_columns(expr, allowed)
        }
        Expr::Binary { left, right, .. } => {
            expr_uses_only_columns(left, allowed) && expr_uses_only_columns(right, allowed)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_uses_only_columns(expr, allowed)
                && expr_uses_only_columns(low, allowed)
                && expr_uses_only_columns(high, allowed)
        }
        Expr::InList { expr, list, .. } => {
            expr_uses_only_columns(expr, allowed)
                && list
                    .iter()
                    .all(|item| expr_uses_only_columns(item, allowed))
        }
    }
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

    let rowid_alias = right.schema.rowid_alias_index();
    needed_cols.into_iter().all(|col_idx| {
        Some(col_idx) == rowid_alias || index.columns.iter().any(|ic| ic.column_index == col_idx)
    })
}

fn collect_table_col_indices(
    expr: &Expr,
    table: &TableBinding,
    all_columns: &[BoundColumn],
    out: &mut Vec<usize>,
) {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } => {}
        Expr::Column { table: qual, name } => {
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
        Expr::Function { args, .. } => {
            for arg in args {
                collect_table_col_indices(arg, table, all_columns, out);
            }
        }
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } => {
            collect_table_col_indices(expr, table, all_columns, out);
        }
        Expr::Binary { left, right, .. } => {
            collect_table_col_indices(left, table, all_columns, out);
            collect_table_col_indices(right, table, all_columns, out);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_table_col_indices(expr, table, all_columns, out);
            collect_table_col_indices(low, table, all_columns, out);
            collect_table_col_indices(high, table, all_columns, out);
        }
        Expr::InList { expr, list, .. } => {
            collect_table_col_indices(expr, table, all_columns, out);
            for item in list {
                collect_table_col_indices(item, table, all_columns, out);
            }
        }
    }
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
        let refs = referenced_qualifiers(expr, &select.output_columns);
        if !refs.is_empty()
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

pub(crate) fn referenced_qualifiers(expr: &Expr, all_columns: &[BoundColumn]) -> Vec<String> {
    fn visit(expr: &Expr, all_columns: &[BoundColumn], out: &mut Vec<String>) {
        match expr {
            Expr::Literal(_) | Expr::Parameter { .. } => {}
            Expr::Column { table, name } => {
                let qual = match table {
                    Some(q) => Some(q.clone()),
                    None => all_columns
                        .iter()
                        .find(|c| c.column.name.eq_ignore_ascii_case(name))
                        .map(|c| c.qualifier.clone()),
                };
                if let Some(q) = qual
                    && !out.iter().any(|existing| existing.eq_ignore_ascii_case(&q))
                {
                    out.push(q);
                }
            }
            Expr::Function { args, .. } => {
                for arg in args {
                    visit(arg, all_columns, out);
                }
            }
            Expr::Unary { expr, .. } | Expr::Collate { expr, .. } => visit(expr, all_columns, out),
            Expr::Binary { left, right, .. } => {
                visit(left, all_columns, out);
                visit(right, all_columns, out);
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                visit(expr, all_columns, out);
                visit(low, all_columns, out);
                visit(high, all_columns, out);
            }
            Expr::InList { expr, list, .. } => {
                visit(expr, all_columns, out);
                for item in list {
                    visit(item, all_columns, out);
                }
            }
        }
    }
    let mut out = Vec::new();
    visit(expr, all_columns, &mut out);
    out
}
