use super::{
    Affinity, BoundColumn, BtreeMutation, Catalog, Cell, DeletePlan, DmlAccessPlan, EngineError,
    ExecutionStats, ExecutorSubqueryContext, Expr, HashSet, IndexColumnSpec, IndexRangeBound,
    IndexSchema, InsertPlanCache, JournalStore, LazyTableRow, LockableStore, PagerStreamError,
    PhysicalInsertPlan, PhysicalInsertSource, PhysicalOperator, RangeBoundExpr, RecordScratch,
    ResolvedInsertTarget, ScanControl, SchemaError, TableLeafCell, TableSchema, UpdatePlan, Value,
    WritablePageStore, WriteTransaction, apply_value_affinity, check_constraint_passes,
    collect_expr_required_cols, decode_record, eval_bound_expr_ref, eval_expr_with_params,
    execute_upsert_rows, is_truthy, is_truthy_ref, materialize_row_owned, max_record_cols_needed,
    run_query_with_metrics, validate_insert_values,
};

pub(super) fn try_execute_cached_insert<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    insert_cache: &mut InsertPlanCache,
    insert_ops: &mut Vec<BtreeMutation>,
    table: &str,
    columns: Option<&[String]>,
    values: &[Vec<Expr>],
) -> Result<(usize, Option<i64>), EngineError> {
    #[cfg(feature = "write-profile")]
    let plan_started = std::time::Instant::now();
    let target = insert_cache.get_or_resolve(table, columns, catalog)?;
    validate_insert_values(&target, values)?;
    #[cfg(feature = "write-profile")]
    {
        let plan_ns = plan_started.elapsed().as_nanos();
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.plan_ns += plan_ns;
            p.plan_calls += 1;
        });
    }
    execute_insert_direct(tx, &target, values, insert_ops)
}

fn coerce_values_row(
    schema: &TableSchema,
    row_exprs: &[Option<Expr>],
    params: &[Value],
) -> Result<Vec<Value>, EngineError> {
    let mut coerced = Vec::with_capacity(schema.columns.len());
    for (col, maybe_expr) in schema.columns.iter().zip(row_exprs) {
        let raw_val = match maybe_expr {
            Some(expr) => eval_expr_with_params(expr, &schema.columns, &[], &[], params)?,
            None => col.default_value.clone(),
        };
        coerced.push(col.apply_affinity(raw_val));
    }
    Ok(coerced)
}

fn coerce_select_row(target: &ResolvedInsertTarget, src_row: Vec<Value>) -> Vec<Value> {
    let schema = &target.schema;
    let mut coerced: Vec<Value> = schema
        .columns
        .iter()
        .map(|col| col.default_value.clone())
        .collect();
    for (&col_idx, raw_val) in target.column_mapping.iter().zip(src_row) {
        coerced[col_idx] = schema.columns[col_idx].apply_affinity(raw_val);
    }
    coerced
}

fn execute_insert_select_streaming<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    target: &ResolvedInsertTarget,
    sel_op: &PhysicalOperator,
    ops: &mut Vec<BtreeMutation>,
    params: &[Value],
) -> Result<(usize, Option<i64>), EngineError> {
    tx.begin_statement_undo()?;
    let res = (|| -> Result<(usize, Option<i64>), EngineError> {
        ops.clear();
        let highest_existing = tx.max_table_rowid(target.schema.root_page)?;
        let mut next_auto_rowid = highest_existing.unwrap_or(0).checked_add(1);
        let mut batch_rowids = HashSet::new();
        let mut fallback_rng_state = if next_auto_rowid.is_none() {
            tx.next_fallback_rowid_seed(target.schema.root_page)
        } else {
            0
        };
        let mut row_count = 0usize;
        let mut last_inserted_rowid = None;

        {
            let reader_ref: &WriteTransaction<'_, S, J> = &*tx;
            let mut reader = reader_ref;
            let mut stats = ExecutionStats::default();
            let mut ctx = ExecutorSubqueryContext {
                reader: &mut reader,
                params,
                stats: &mut stats,
                subqueries: Vec::new(),
                cache: Vec::new(),
                ctes: Vec::new(),
            };
            let mut stream = super::super::stream::build_row_stream(sel_op, &mut ctx, &[], 64)?;
            while let Some(src_row) = stream.next_row(&mut ctx)? {
                let mut coerced = coerce_select_row(target, src_row);
                let (rowid, checked_non_duplicate) = resolve_insert_rowid(
                    &target.schema,
                    target.rowid_alias_idx,
                    &mut coerced,
                    &mut next_auto_rowid,
                    &mut fallback_rng_state,
                    |candidate| {
                        if batch_rowids.contains(&candidate) {
                            return Ok(true);
                        }
                        Ok(reader_ref
                            .lookup_table_row(target.schema.root_page, candidate)?
                            .is_some())
                    },
                )?;
                if !batch_rowids.insert(rowid) {
                    return Err(EngineError::Constraint {
                        kind: super::ConstraintKind::PrimaryKey,
                        message: format!(
                            "UNIQUE constraint failed: duplicate primary key rowid {rowid}"
                        ),
                    });
                }
                if !checked_non_duplicate
                    && highest_existing.is_some_and(|m| rowid <= m)
                    && reader_ref
                        .lookup_table_row(target.schema.root_page, rowid)?
                        .is_some()
                {
                    return Err(EngineError::Constraint {
                        kind: super::ConstraintKind::PrimaryKey,
                        message: format!(
                            "UNIQUE constraint failed: duplicate primary key rowid {rowid}"
                        ),
                    });
                }

                validate_not_null(&target.schema, target.rowid_alias_idx, &coerced)?;
                validate_check_constraints(
                    &target.schema,
                    target.rowid_alias_idx,
                    rowid,
                    &coerced,
                )?;
                last_inserted_rowid = Some(rowid);
                row_count += 1;
                push_insert_row_ops(target, rowid, coerced, ops);
            }
        }

        tx.execute_mutations(ops)?;
        ops.clear();
        Ok((row_count, last_inserted_rowid))
    })();
    match res {
        Ok(out) => {
            tx.commit_statement_undo();
            Ok(out)
        }
        Err(err) => {
            ops.clear();
            tx.rollback_statement_undo();
            Err(err)
        }
    }
}

pub(super) fn execute_insert_with_ops<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    plan: &PhysicalInsertPlan,
    ops: &mut Vec<BtreeMutation>,
    params: &[Value],
) -> Result<(usize, Option<i64>), EngineError> {
    let schema = &plan.target.schema;
    if plan.on_conflict.is_empty() {
        match &plan.source {
            PhysicalInsertSource::Values(rows) => {
                return execute_insert_rows(tx, &plan.target, rows.len(), ops, |row_idx| {
                    coerce_values_row(schema, &rows[row_idx], params)
                });
            }
            PhysicalInsertSource::Select(sel_op) if !plan.source_overlaps_target => {
                return execute_insert_select_streaming(tx, &plan.target, sel_op, ops, params);
            }
            PhysicalInsertSource::Select(sel_op) => {
                let query_res = {
                    let mut reader = &*tx;
                    let (q, _) = run_query_with_metrics(sel_op, &mut reader, params)?;
                    q
                };
                let mut iter = query_res.rows.into_iter();
                return execute_insert_rows(tx, &plan.target, iter.len(), ops, |_| {
                    let src_row = iter
                        .next()
                        .ok_or_else(|| EngineError::Execution("missing source row".to_owned()))?;
                    Ok(coerce_select_row(&plan.target, src_row))
                });
            }
        }
    }

    let materialized_rows: Vec<Vec<Value>> = match &plan.source {
        PhysicalInsertSource::Values(rows) => {
            let mut out = Vec::with_capacity(rows.len());
            for row_exprs in rows {
                out.push(coerce_values_row(schema, row_exprs, params)?);
            }
            out
        }
        PhysicalInsertSource::Select(sel_op) => {
            let query_res = {
                let mut reader = &*tx;
                let (q, _) = run_query_with_metrics(sel_op, &mut reader, params)?;
                q
            };
            let mut out = Vec::with_capacity(query_res.rows.len());
            for src_row in query_res.rows {
                out.push(coerce_select_row(&plan.target, src_row));
            }
            out
        }
    };

    execute_upsert_rows(tx, plan, materialized_rows, ops, params)
}

pub(super) fn execute_insert_direct<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    target: &ResolvedInsertTarget,
    rows: &[Vec<Expr>],
    ops: &mut Vec<BtreeMutation>,
) -> Result<(usize, Option<i64>), EngineError> {
    let schema = &target.schema;
    execute_insert_rows(tx, target, rows.len(), ops, |row_idx| {
        let row_exprs = &rows[row_idx];
        let mut coerced: Vec<Value> = schema
            .columns
            .iter()
            .map(|col| col.default_value.clone())
            .collect();
        for (&col_idx, expr) in target.column_mapping.iter().zip(row_exprs) {
            let raw_val = eval_expr_with_params(expr, &schema.columns, &[], &[], &[])?;
            coerced[col_idx] = schema.columns[col_idx].apply_affinity(raw_val);
        }
        Ok(coerced)
    })
}

pub(super) fn execute_insert_rows<S, J, F>(
    tx: &mut WriteTransaction<'_, S, J>,
    target: &ResolvedInsertTarget,
    row_count: usize,
    ops: &mut Vec<BtreeMutation>,
    mut eval_row: F,
) -> Result<(usize, Option<i64>), EngineError>
where
    S: LockableStore + WritablePageStore,
    J: JournalStore,
    F: FnMut(usize) -> Result<Vec<Value>, EngineError>,
{
    #[cfg(feature = "write-profile")]
    let prep_started = std::time::Instant::now();
    ops.clear();
    let needed_ops = row_count * (1 + target.indexes.len());
    if ops.capacity() < needed_ops {
        ops.reserve(needed_ops - ops.capacity());
    }

    let highest_existing = tx.max_table_rowid(target.schema.root_page)?;
    let mut next_auto_rowid = highest_existing.unwrap_or(0).checked_add(1);
    let mut batch_rowids = if row_count > 1 {
        Some(HashSet::with_capacity(row_count))
    } else {
        None
    };
    let mut fallback_rng_state = if next_auto_rowid.is_none() {
        tx.next_fallback_rowid_seed(target.schema.root_page)
    } else {
        0
    };
    let mut last_inserted_rowid = None;

    for row_idx in 0..row_count {
        let mut coerced = eval_row(row_idx)?;
        if next_auto_rowid.is_none() && fallback_rng_state == 0 {
            fallback_rng_state = tx.next_fallback_rowid_seed(target.schema.root_page);
        }
        let (rowid, checked_non_duplicate) = resolve_insert_rowid(
            &target.schema,
            target.rowid_alias_idx,
            &mut coerced,
            &mut next_auto_rowid,
            &mut fallback_rng_state,
            |candidate| {
                if batch_rowids
                    .as_ref()
                    .is_some_and(|seen| seen.contains(&candidate))
                {
                    return Ok(true);
                }
                Ok(tx
                    .lookup_table_row(target.schema.root_page, candidate)?
                    .is_some())
            },
        )?;
        if let Some(ref mut seen) = batch_rowids
            && !seen.insert(rowid)
        {
            return Err(EngineError::Constraint {
                kind: super::ConstraintKind::PrimaryKey,
                message: format!("UNIQUE constraint failed: duplicate primary key rowid {rowid}"),
            });
        }
        if !checked_non_duplicate
            && highest_existing.is_some_and(|m| rowid <= m)
            && tx
                .lookup_table_row(target.schema.root_page, rowid)?
                .is_some()
        {
            return Err(EngineError::Constraint {
                kind: super::ConstraintKind::PrimaryKey,
                message: format!("UNIQUE constraint failed: duplicate primary key rowid {rowid}"),
            });
        }

        validate_not_null(&target.schema, target.rowid_alias_idx, &coerced)?;
        validate_check_constraints(&target.schema, target.rowid_alias_idx, rowid, &coerced)?;
        last_inserted_rowid = Some(rowid);
        push_insert_row_ops(target, rowid, coerced, ops);
    }

    #[cfg(feature = "write-profile")]
    {
        let prep_ns = prep_started.elapsed().as_nanos();
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.row_prep_ns += prep_ns;
        });
    }
    tx.execute_mutations(ops)?;
    ops.clear();
    Ok((row_count, last_inserted_rowid))
}

pub(super) fn validate_check_constraints(
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    rowid: i64,
    row: &[Value],
) -> Result<(), EngineError> {
    if schema.checks.is_empty() {
        return Ok(());
    }
    let full_row: Option<Vec<Value>>;
    let eval_slice: &[Value] = if let Some(alias_idx) = rowid_alias_idx {
        let mut owned = row.to_vec();
        owned[alias_idx] = Value::Integer(rowid);
        full_row = Some(owned);
        full_row.as_deref().expect("just set")
    } else {
        row
    };
    for expr in &schema.checks {
        let val = eval_expr_with_params(expr, &schema.columns, eval_slice, &[], &[])?;
        if !check_constraint_passes(val.as_ref()) {
            return Err(EngineError::Constraint {
                kind: super::ConstraintKind::Check,
                message: "CHECK constraint failed".to_owned(),
            });
        }
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
pub(super) fn push_insert_row_ops(
    target: &ResolvedInsertTarget,
    rowid: i64,
    coerced: Vec<Value>,
    ops: &mut Vec<BtreeMutation>,
) {
    if target.indexes.is_empty() {
        ops.push(BtreeMutation::TableInsert {
            root_page: target.schema.root_page,
            rowid,
            values: coerced,
        });
        return;
    }
    let table_op_idx = ops.len();
    ops.push(BtreeMutation::TableInsert {
        root_page: target.schema.root_page,
        rowid,
        values: Vec::new(),
    });
    for index in &target.indexes {
        ops.push(BtreeMutation::IndexInsert {
            root_page: index.schema.root_page,
            specs: index.specs.clone(),
            unique: index.schema.unique,
            entry: build_index_entry_without_row_clone(
                &index.schema,
                &coerced,
                target.rowid_alias_idx,
                rowid,
            ),
        });
    }
    if let BtreeMutation::TableInsert { values, .. } = &mut ops[table_op_idx] {
        *values = coerced;
    }
}

pub(super) fn build_index_entry_without_row_clone(
    index: &IndexSchema,
    table_values: &[Value],
    rowid_alias_idx: Option<usize>,
    rowid: i64,
) -> Vec<Value> {
    let mut entry = Vec::with_capacity(index.columns.len() + 1);
    for col in &index.columns {
        if Some(col.column_index) == rowid_alias_idx {
            entry.push(Value::Integer(rowid));
        } else {
            entry.push(
                table_values
                    .get(col.column_index)
                    .cloned()
                    .unwrap_or(Value::Null),
            );
        }
    }
    entry.push(Value::Integer(rowid));
    entry
}

pub(super) struct PendingUpdate {
    pub(super) old_rowid: i64,
    pub(super) new_rowid: i64,
    pub(super) old_full_row: Vec<Value>,
    pub(super) new_full_row: Vec<Value>,
    pub(super) table_values: Vec<Value>,
}

pub(super) fn execute_update<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    plan: &UpdatePlan,
    access: &DmlAccessPlan,
    params: &[Value],
) -> Result<usize, EngineError> {
    #[cfg(feature = "write-profile")]
    let prep_started = std::time::Instant::now();
    let target_rows =
        collect_dml_target_rows(tx, &plan.schema, plan.filter.as_ref(), access, params)?;
    let rowid_alias_idx = plan.schema.rowid_alias_index();
    let touches_rowid_alias = rowid_alias_idx.is_some_and(|alias| {
        plan.assignments
            .iter()
            .any(|(col_idx, _)| *col_idx == alias)
    });

    let mut staged = Vec::with_capacity(target_rows.len());
    for (old_rowid, old_row) in target_rows {
        let mut updated = old_row.clone();
        for (col_idx, expr) in &plan.assignments {
            let raw = eval_expr_with_params(expr, &plan.schema.columns, &old_row, &[], params)?;
            updated[*col_idx] = plan.schema.columns[*col_idx].apply_affinity(raw);
        }

        let new_full_row = updated.clone();
        let new_rowid = if let Some(alias_idx) = rowid_alias_idx {
            match updated[alias_idx] {
                Value::Integer(id) => {
                    updated[alias_idx] = Value::Null;
                    id
                }
                Value::Null => {
                    return Err(SchemaError::NotNullViolation {
                        table: plan.schema.name.clone(),
                        column: plan.schema.columns[alias_idx].name.clone(),
                    }
                    .into());
                }
                _ => {
                    return Err(EngineError::Execution(format!(
                        "datatype mismatch for INTEGER PRIMARY KEY column '{}'",
                        plan.schema.columns[alias_idx].name
                    )));
                }
            }
        } else {
            old_rowid
        };

        validate_not_null(&plan.schema, rowid_alias_idx, &updated)?;
        validate_check_constraints(&plan.schema, rowid_alias_idx, new_rowid, &updated)?;
        staged.push(PendingUpdate {
            old_rowid,
            new_rowid,
            old_full_row: old_row,
            new_full_row,
            table_values: updated,
        });
    }

    if touches_rowid_alias && !staged.is_empty() {
        let removed_rowids: HashSet<i64> = staged.iter().map(|item| item.old_rowid).collect();
        let mut seen_new_rowids = HashSet::with_capacity(staged.len());
        for item in &staged {
            if !seen_new_rowids.insert(item.new_rowid)
                || (!removed_rowids.contains(&item.new_rowid)
                    && tx
                        .lookup_table_row(plan.schema.root_page, item.new_rowid)?
                        .is_some())
            {
                return Err(EngineError::Constraint {
                    kind: super::ConstraintKind::PrimaryKey,
                    message: format!(
                        "UNIQUE constraint failed: duplicate primary key rowid {}",
                        item.new_rowid
                    ),
                });
            }
        }
    }

    let updated_count = staged.len();
    let ops = build_update_ops(plan, &staged, touches_rowid_alias);
    #[cfg(feature = "write-profile")]
    {
        let prep_ns = prep_started.elapsed().as_nanos();
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.row_prep_ns += prep_ns;
        });
    }
    tx.execute_mutations(&ops)?;
    Ok(updated_count)
}

pub(super) fn values_structurally_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Integer(x), Value::Integer(y)) => x == y,
        (Value::Real(x), Value::Real(y)) => x.to_bits() == y.to_bits(),
        (Value::Text(x), Value::Text(y)) => x.as_bytes() == y.as_bytes(),
        (Value::Blob(x), Value::Blob(y)) => x == y,
        _ => false,
    }
}

pub(super) fn build_update_ops(
    plan: &UpdatePlan,
    staged: &[PendingUpdate],
    touches_rowid_alias: bool,
) -> Vec<BtreeMutation> {
    if staged.is_empty() {
        return Vec::new();
    }

    let index_count = plan.indexes.len();
    let mut assigned_cols = vec![false; plan.schema.columns.len()];
    for (col_idx, _) in &plan.assignments {
        assigned_cols[*col_idx] = true;
    }

    let mut index_touched = Vec::with_capacity(index_count);
    for index in &plan.indexes {
        let col_assigned = index
            .columns
            .iter()
            .any(|ic| assigned_cols[ic.column_index]);
        index_touched.push(touches_rowid_alias || col_assigned);
    }

    let mut skip_index = vec![false; staged.len() * index_count];
    #[cfg(feature = "write-profile")]
    let mut skipped_index_ops = 0_u64;
    for (row_i, item) in staged.iter().enumerate() {
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            let is_unchanged = !index_touched[idx_i]
                || (item.old_rowid == item.new_rowid
                    && index.columns.iter().all(|ic| {
                        values_structurally_equal(
                            &item.old_full_row[ic.column_index],
                            &item.new_full_row[ic.column_index],
                        )
                    }));
            if is_unchanged {
                skip_index[row_i * index_count + idx_i] = true;
                #[cfg(feature = "write-profile")]
                {
                    skipped_index_ops += 1;
                }
            }
        }
    }
    #[cfg(feature = "write-profile")]
    if skipped_index_ops > 0 {
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.update_skipped_indexes += skipped_index_ops;
        });
    }

    let specs_by_index: Vec<Vec<IndexColumnSpec>> =
        plan.indexes.iter().map(IndexSchema::specs).collect();
    let mut ops = Vec::with_capacity(staged.len() * (1 + 2 * index_count));

    // Remove obsolete index entries first so unique-key swaps across rows execute cleanly.
    for (row_i, item) in staged.iter().enumerate() {
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            if skip_index[row_i * index_count + idx_i] {
                continue;
            }
            ops.push(BtreeMutation::IndexDelete {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                entry: index.build_entry(&item.old_full_row, item.old_rowid),
            });
        }
    }

    for item in staged {
        if item.old_rowid != item.new_rowid {
            ops.push(BtreeMutation::TableDelete {
                root_page: plan.schema.root_page,
                rowid: item.old_rowid,
            });
        }
    }
    for item in staged {
        if item.old_rowid == item.new_rowid {
            ops.push(BtreeMutation::TableUpdate {
                root_page: plan.schema.root_page,
                old_rowid: item.old_rowid,
                new_rowid: item.new_rowid,
                values: item.table_values.clone(),
            });
        } else {
            ops.push(BtreeMutation::TableInsert {
                root_page: plan.schema.root_page,
                rowid: item.new_rowid,
                values: item.table_values.clone(),
            });
        }
    }

    for (row_i, item) in staged.iter().enumerate() {
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            if skip_index[row_i * index_count + idx_i] {
                continue;
            }
            ops.push(BtreeMutation::IndexInsert {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                unique: index.unique,
                entry: index.build_entry(&item.new_full_row, item.new_rowid),
            });
        }
    }

    ops
}

pub(super) fn execute_delete<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    plan: &DeletePlan,
    access: &DmlAccessPlan,
    params: &[Value],
) -> Result<usize, EngineError> {
    #[cfg(feature = "write-profile")]
    let prep_started = std::time::Instant::now();
    let target_rows =
        collect_dml_target_rows(tx, &plan.schema, plan.filter.as_ref(), access, params)?;
    let deleted = target_rows.len();
    let specs_by_index: Vec<Vec<IndexColumnSpec>> =
        plan.indexes.iter().map(IndexSchema::specs).collect();
    let mut ops = Vec::with_capacity(deleted * (1 + plan.indexes.len()));

    for (rowid, row) in target_rows {
        ops.push(BtreeMutation::TableDelete {
            root_page: plan.schema.root_page,
            rowid,
        });
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            ops.push(BtreeMutation::IndexDelete {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                entry: index.build_entry(&row, rowid),
            });
        }
    }

    #[cfg(feature = "write-profile")]
    {
        let prep_ns = prep_started.elapsed().as_nanos();
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.row_prep_ns += prep_ns;
        });
    }
    tx.execute_mutations(&ops)?;
    Ok(deleted)
}

pub(super) enum RowidBoundEval {
    Empty,
    Unbounded,
    Inclusive(i64),
}

#[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
pub(super) fn eval_rowid_bound(
    expr: &Expr,
    affinity: Affinity,
    is_lower: bool,
    inclusive: bool,
    params: &[Value],
) -> Result<RowidBoundEval, EngineError> {
    let raw = eval_expr_with_params(expr, &[], &[], &[], params)?;
    let coerced = apply_value_affinity(affinity, raw);
    Ok(match coerced {
        Value::Null => RowidBoundEval::Empty,
        Value::Integer(k) => {
            if inclusive {
                RowidBoundEval::Inclusive(k)
            } else if is_lower {
                if k == i64::MAX {
                    RowidBoundEval::Empty
                } else {
                    RowidBoundEval::Inclusive(k + 1)
                }
            } else if k == i64::MIN {
                RowidBoundEval::Empty
            } else {
                RowidBoundEval::Inclusive(k - 1)
            }
        }
        Value::Text(_) | Value::Blob(_) => {
            if is_lower {
                RowidBoundEval::Empty
            } else {
                RowidBoundEval::Unbounded
            }
        }
        Value::Real(r) => {
            const MIN_F64: f64 = -9_223_372_036_854_775_808.0;
            const MAX_F64: f64 = 9_223_372_036_854_775_808.0;
            const EXACT_INT_LIMIT: f64 = 4_503_599_627_370_496.0;
            if r.is_nan() {
                RowidBoundEval::Empty
            } else if r <= MIN_F64 {
                if is_lower {
                    if r < MIN_F64 || inclusive {
                        RowidBoundEval::Unbounded
                    } else {
                        RowidBoundEval::Inclusive(i64::MIN + 1)
                    }
                } else if (r - MIN_F64).abs() == 0.0 && inclusive {
                    RowidBoundEval::Inclusive(i64::MIN)
                } else {
                    RowidBoundEval::Empty
                }
            } else if r >= MAX_F64 {
                if is_lower {
                    RowidBoundEval::Empty
                } else {
                    RowidBoundEval::Unbounded
                }
            } else if r.abs() >= EXACT_INT_LIMIT {
                // Beyond 52-bit exact integer float range: scan unbounded and let `plan.filter` decide.
                RowidBoundEval::Unbounded
            } else if is_lower {
                let ceil = r.ceil() as i64;
                if inclusive || r.fract() != 0.0 {
                    RowidBoundEval::Inclusive(ceil)
                } else if ceil == i64::MAX {
                    RowidBoundEval::Empty
                } else {
                    RowidBoundEval::Inclusive(ceil + 1)
                }
            } else {
                let floor = r.floor() as i64;
                if inclusive || r.fract() != 0.0 {
                    RowidBoundEval::Inclusive(floor)
                } else if floor == i64::MIN {
                    RowidBoundEval::Empty
                } else {
                    RowidBoundEval::Inclusive(floor - 1)
                }
            }
        }
    })
}

pub(in crate::execution) struct EvalIndexSeekBounds {
    pub(in crate::execution) eq_vals: Vec<Value>,
    pub(in crate::execution) lower_bound: Option<IndexRangeBound>,
    pub(in crate::execution) upper_bound: Option<IndexRangeBound>,
}

pub(in crate::execution) fn eval_index_seek_bounds(
    schema: &TableSchema,
    index: &crate::schema::IndexSchema,
    eq_prefix: &[Expr],
    range_lower: Option<&RangeBoundExpr>,
    range_upper: Option<&RangeBoundExpr>,
    params: &[Value],
) -> Result<Option<EvalIndexSeekBounds>, EngineError> {
    let mut eq_vals = Vec::with_capacity(eq_prefix.len());
    for (idx, expr) in eq_prefix.iter().enumerate() {
        if matches!(
            expr,
            Expr::Unary {
                op: crate::sql::UnaryOp::IsNull,
                ..
            }
        ) {
            eq_vals.push(Value::Null);
            continue;
        }
        let raw = eval_expr_with_params(expr, &[], &[], &[], params)?;
        if matches!(raw, Value::Null) {
            return Ok(None);
        }
        let col = &schema.columns[index.columns[idx].column_index];
        eq_vals.push(apply_value_affinity(col.affinity, raw));
    }

    let range_col_affinity = if eq_prefix.len() < index.columns.len() {
        Some(schema.columns[index.columns[eq_prefix.len()].column_index].affinity)
    } else {
        None
    };

    let lower_bound = if let Some(bound) = range_lower {
        let raw = eval_expr_with_params(&bound.expr, &[], &[], &[], params)?;
        if matches!(raw, Value::Null) {
            return Ok(None);
        }
        let coerced = range_col_affinity.map_or(raw.clone(), |aff| apply_value_affinity(aff, raw));
        Some(IndexRangeBound {
            value: coerced,
            inclusive: bound.inclusive,
        })
    } else {
        None
    };

    let upper_bound = if let Some(bound) = range_upper {
        let raw = eval_expr_with_params(&bound.expr, &[], &[], &[], params)?;
        if matches!(raw, Value::Null) {
            return Ok(None);
        }
        let coerced = range_col_affinity.map_or(raw.clone(), |aff| apply_value_affinity(aff, raw));
        Some(IndexRangeBound {
            value: coerced,
            inclusive: bound.inclusive,
        })
    } else {
        None
    };

    Ok(Some(EvalIndexSeekBounds {
        eq_vals,
        lower_bound,
        upper_bound,
    }))
}

pub(super) fn collect_dml_target_rows<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    schema: &TableSchema,
    filter: Option<&Expr>,
    access: &DmlAccessPlan,
    params: &[Value],
) -> Result<Vec<(i64, Vec<Value>)>, EngineError> {
    match access {
        DmlAccessPlan::RowidEq { expr } => {
            let Some(pk_idx) = schema.rowid_alias_index() else {
                return collect_dml_range_rows(tx, schema, filter, None, None, params);
            };
            let raw = eval_expr_with_params(expr, &[], &[], &[], params)?;
            let coerced = schema.columns[pk_idx].apply_affinity(raw);
            let Value::Integer(rowid) = coerced else {
                return Ok(Vec::new());
            };
            let Some(cell) = tx.lookup_table_row(schema.root_page, rowid)? else {
                return Ok(Vec::new());
            };
            let row = materialize_row_owned(schema, cell);
            if let Some(pred) = filter {
                let cond = eval_expr_with_params(pred, &schema.columns, &row, &[], params)?;
                if !is_truthy(&cond) {
                    return Ok(Vec::new());
                }
            }
            Ok(vec![(rowid, row)])
        }
        DmlAccessPlan::RowidRange { lower, upper } => {
            let Some(pk_idx) = schema.rowid_alias_index() else {
                return collect_dml_range_rows(tx, schema, filter, None, None, params);
            };
            let aff = schema.columns[pk_idx].affinity;
            let lower_bound = if let Some(b) = lower {
                match eval_rowid_bound(&b.expr, aff, true, b.inclusive, params)? {
                    RowidBoundEval::Empty => return Ok(Vec::new()),
                    RowidBoundEval::Unbounded => None,
                    RowidBoundEval::Inclusive(k) => Some(k),
                }
            } else {
                None
            };
            let upper_bound = if let Some(b) = upper {
                match eval_rowid_bound(&b.expr, aff, false, b.inclusive, params)? {
                    RowidBoundEval::Empty => return Ok(Vec::new()),
                    RowidBoundEval::Unbounded => None,
                    RowidBoundEval::Inclusive(k) => Some(k),
                }
            } else {
                None
            };
            if let (Some(lo), Some(hi)) = (lower_bound, upper_bound)
                && lo > hi
            {
                return Ok(Vec::new());
            }
            collect_dml_range_rows(tx, schema, filter, lower_bound, upper_bound, params)
        }
        DmlAccessPlan::IndexSeek {
            index,
            eq_prefix,
            range_lower,
            range_upper,
        } => collect_dml_index_seek_rows(
            tx,
            schema,
            index,
            eq_prefix,
            range_lower.as_ref(),
            range_upper.as_ref(),
            filter,
            params,
        ),
        DmlAccessPlan::TableScan => collect_dml_range_rows(tx, schema, filter, None, None, params),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn collect_dml_index_seek_rows<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    schema: &TableSchema,
    index: &IndexSchema,
    eq_prefix: &[Expr],
    range_lower: Option<&RangeBoundExpr>,
    range_upper: Option<&RangeBoundExpr>,
    filter: Option<&Expr>,
    params: &[Value],
) -> Result<Vec<(i64, Vec<Value>)>, EngineError> {
    let Some(bounds) =
        eval_index_seek_bounds(schema, index, eq_prefix, range_lower, range_upper, params)?
    else {
        return Ok(Vec::new());
    };
    let specs = index.specs();
    let entries = tx.seek_index_range(
        index.root_page,
        &specs,
        &bounds.eq_vals,
        bounds.lower_bound.as_ref(),
        bounds.upper_bound.as_ref(),
        false,
    )?;
    let mut rows = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some(&Value::Integer(rowid)) = entry.last() else {
            return Err(EngineError::Execution(format!(
                "corrupt index entry in '{}': missing trailing integer rowid",
                index.name
            )));
        };
        let Some(cell) = tx.lookup_table_row(schema.root_page, rowid)? else {
            continue;
        };
        let row = materialize_row_owned(schema, cell);
        if let Some(pred) = filter {
            let cond = eval_expr_with_params(pred, &schema.columns, &row, &[], params)?;
            if !is_truthy(&cond) {
                continue;
            }
        }
        rows.push((rowid, row));
    }
    Ok(rows)
}

pub(super) fn collect_dml_range_rows<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    schema: &TableSchema,
    filter: Option<&Expr>,
    lower_inclusive: Option<i64>,
    upper_inclusive: Option<i64>,
    params: &[Value],
) -> Result<Vec<(i64, Vec<Value>)>, EngineError> {
    let mut rows = Vec::new();
    let rowid_alias = schema.rowid_alias_index();
    let row_columns = BoundColumn::from_table(&schema.name, schema);
    let filter_max_cols = if let Some(pred) = filter {
        let mut needed = vec![false; row_columns.len()];
        collect_expr_required_cols(pred, &row_columns, &mut needed)?;
        max_record_cols_needed(&needed, rowid_alias)
    } else {
        0
    };
    let mut scratch = RecordScratch::new();
    let decoded_cell = Cell::new(0_u64);

    let on_row = |rowid: i64, payload: &[u8]| -> Result<ScanControl, EngineError> {
        if let Some(pred) = filter {
            let rec = scratch
                .parse(payload, Some(filter_max_cols))
                .map_err(|e| EngineError::Execution(format!("corrupt record header: {e}")))?;
            let lazy = LazyTableRow::new(rowid, rowid_alias, rec, &row_columns, &decoded_cell);
            let cond = eval_bound_expr_ref(pred, &row_columns, &lazy, &[], &[], params)?;
            if !is_truthy_ref(cond.as_ref()) {
                return Ok(ScanControl::Continue);
            }
        }
        let values = decode_record(payload)
            .map_err(|e| EngineError::Execution(format!("corrupt record payload: {e}")))?;
        let row = materialize_row_owned(schema, TableLeafCell { rowid, values });
        rows.push((rowid, row));
        Ok(ScanControl::Continue)
    };

    tx.visit_table_range_stream_with_metrics(
        schema.root_page,
        lower_inclusive,
        upper_inclusive,
        on_row,
    )
    .map_err(|err| match err {
        PagerStreamError::Pager(e) => EngineError::Transaction(e.into()),
        PagerStreamError::Callback(e) => e,
    })?;
    Ok(rows)
}

pub(super) fn validate_not_null(
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    values: &[Value],
) -> Result<(), EngineError> {
    for (idx, (col, val)) in schema.columns.iter().zip(values).enumerate() {
        if col.not_null && Some(idx) != rowid_alias_idx && matches!(val, Value::Null) {
            return Err(SchemaError::NotNullViolation {
                table: schema.name.clone(),
                column: col.name.clone(),
            }
            .into());
        }
    }
    Ok(())
}

const MAX_RANDOM_ROWID_ATTEMPTS: usize = 100;

pub(super) fn next_splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

pub(super) fn next_positive_candidate_rowid(rng_state: &mut u64) -> i64 {
    loop {
        let raw = next_splitmix64(rng_state) & (i64::MAX as u64);
        if raw != 0 {
            return i64::try_from(raw).expect("63-bit candidate fits in positive i64");
        }
    }
}

pub(super) fn allocate_auto_rowid<F>(
    next_auto_rowid: &mut Option<i64>,
    fallback_rng_state: &mut u64,
    mut rowid_exists: F,
) -> Result<(i64, bool), EngineError>
where
    F: FnMut(i64) -> Result<bool, EngineError>,
{
    if let Some(rowid) = *next_auto_rowid {
        *next_auto_rowid = rowid.checked_add(1);
        return Ok((rowid, false));
    }
    for _ in 0..MAX_RANDOM_ROWID_ATTEMPTS {
        let candidate = next_positive_candidate_rowid(fallback_rng_state);
        if !rowid_exists(candidate)? {
            return Ok((candidate, true));
        }
    }
    Err(EngineError::Execution(
        "table rowid space exhausted".to_owned(),
    ))
}

pub(super) fn resolve_insert_rowid<F>(
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    record_values: &mut [Value],
    next_auto_rowid: &mut Option<i64>,
    fallback_rng_state: &mut u64,
    rowid_exists: F,
) -> Result<(i64, bool), EngineError>
where
    F: FnMut(i64) -> Result<bool, EngineError>,
{
    if let Some(alias_idx) = rowid_alias_idx {
        match &record_values[alias_idx] {
            Value::Null => allocate_auto_rowid(next_auto_rowid, fallback_rng_state, rowid_exists),
            Value::Integer(explicit) => {
                let rowid = *explicit;
                if next_auto_rowid.is_some_and(|next| rowid >= next) {
                    *next_auto_rowid = rowid.checked_add(1);
                }
                // SQLite stores NULL in the record slot of an INTEGER PRIMARY KEY column.
                record_values[alias_idx] = Value::Null;
                Ok((rowid, false))
            }
            _ => Err(EngineError::Execution(format!(
                "datatype mismatch for INTEGER PRIMARY KEY column '{}'",
                schema.columns[alias_idx].name
            ))),
        }
    } else {
        allocate_auto_rowid(next_auto_rowid, fallback_rng_state, rowid_exists)
    }
}
