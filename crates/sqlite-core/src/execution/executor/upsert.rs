use super::{
    BoundColumn, BtreeMutation, ConflictAction, EngineError, ExecutionStats, Expr,
    IndexSeekRequest, JournalStore, LockableStore, PendingUpdate, PhysicalInsertPlan,
    PlannedUpsertAction, QueryReader, QueryResult, ScanControl, UpdatePlan, UpsertConflictTarget,
    Value, WritablePageStore, WriteTransaction, build_index_entry_for_row, build_update_ops,
    coerce_column_value, decode_record, eval_bound_expr_with_params, eval_returning_row,
    finalize_and_validate_insert_row, finalize_generated_for_row, is_truthy, push_insert_row_ops,
    resolve_insert_rowid, row_matches_partial_index, strip_virtual_columns,
    validate_check_constraints, validate_not_null,
};

#[allow(clippy::too_many_lines)]
pub(super) fn execute_upsert_rows<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &super::Catalog,
    foreign_keys_enabled: bool,
    plan: &PhysicalInsertPlan,
    rows: Vec<Vec<Value>>,
    ops: &mut Vec<BtreeMutation>,
    params: &[Value],
) -> Result<(usize, Option<i64>, Option<QueryResult>), EngineError> {
    let target = &plan.target;
    let schema = &target.schema;
    let target_qual = plan.alias.as_deref().unwrap_or(&schema.name);
    let mut upsert_cols = BoundColumn::from_table(target_qual, schema);
    upsert_cols.extend(BoundColumn::from_table("excluded", schema));
    let target_only_cols = BoundColumn::from_table(target_qual, schema);

    let owns_stmt_undo = !tx.is_statement_undo_active();
    if owns_stmt_undo {
        tx.begin_statement_undo()?;
    }
    let res = (|| -> Result<(usize, Option<i64>, Option<QueryResult>), EngineError> {
        let mut changed = 0usize;
        let mut last_inserted_rowid = None;
        let mut fallback_rng_state = 0u64;
        let mut returning_rows = if plan.returning.is_empty() {
            None
        } else {
            Some(Vec::with_capacity(rows.len()))
        };

        for mut coerced in rows {
            let (rowid, existing_wr_row, explicit_rowid_conflict) =
                if let Some(layout) = schema.without_rowid_layout() {
                    let pk: Vec<Value> = layout
                        .pk_col_indices
                        .iter()
                        .map(|&idx| coerced.get(idx).cloned().unwrap_or(Value::Null))
                        .collect();
                    let found = if pk.iter().any(|v| matches!(v, Value::Null)) {
                        None
                    } else {
                        let specs = layout.index_specs();
                        tx.seek_index_range(schema.root_page, &specs, &pk, None, None, false)?
                            .pop()
                    };
                    (0_i64, found, None)
                } else {
                    let highest_existing = tx.max_table_rowid(schema.root_page)?;
                    let mut next_auto_rowid = highest_existing.unwrap_or(0).checked_add(1);
                    if next_auto_rowid.is_none() && fallback_rng_state == 0 {
                        fallback_rng_state = tx.next_fallback_rowid_seed(schema.root_page);
                    }
                    let explicit_rowid_conflict =
                        target.rowid_alias_idx.and_then(|idx| match &coerced[idx] {
                            Value::Integer(rid) => Some(*rid),
                            _ => None,
                        });
                    let (rowid, _) = resolve_insert_rowid(
                        schema,
                        target.rowid_alias_idx,
                        &mut coerced,
                        &mut next_auto_rowid,
                        &mut fallback_rng_state,
                        |candidate| Ok(tx.lookup_table_row(schema.root_page, candidate)?.is_some()),
                    )?;
                    (rowid, None, explicit_rowid_conflict)
                };

            let mut conflicts: Vec<(UpsertConflictTarget, i64)> = Vec::new();
            if schema.without_rowid && existing_wr_row.is_some() {
                conflicts.push((UpsertConflictTarget::RowidAlias, 0));
            } else if let Some(explicit_rid) = explicit_rowid_conflict
                && tx
                    .lookup_table_row(schema.root_page, explicit_rid)?
                    .is_some()
            {
                conflicts.push((UpsertConflictTarget::RowidAlias, explicit_rid));
            }
            for (idx_pos, idx_target) in target.indexes.iter().enumerate() {
                if !idx_target.schema.unique {
                    continue;
                }
                if !row_matches_partial_index(
                    &idx_target.schema,
                    schema,
                    target.rowid_alias_idx,
                    rowid,
                    &coerced,
                )? {
                    continue;
                }
                let entry = build_index_entry_for_row(
                    &idx_target.schema,
                    schema,
                    &coerced,
                    target.rowid_alias_idx,
                    rowid,
                )?;
                let key_len = idx_target.schema.columns.len();
                let key_vals = &entry[..key_len];
                if key_vals.iter().any(|v| matches!(v, Value::Null)) {
                    continue;
                }
                let mut found_rid = None;
                let mut dummy_stats = ExecutionStats::default();
                let mut reader = &*tx;
                let mut on_entry = |payload: &[u8]| {
                    let vals = decode_record(payload)
                        .map_err(|e| EngineError::Execution(e.to_string()))?;
                    if let Some(Value::Integer(rid)) = vals.last() {
                        found_rid = Some(*rid);
                    }
                    Ok(ScanControl::Stop)
                };
                QueryReader::visit_index_range_stream_with_metrics(
                    &mut reader,
                    IndexSeekRequest {
                        root_page: idx_target.schema.root_page,
                        specs: &idx_target.specs,
                        eq_prefix: key_vals,
                        range_lower: None,
                        range_upper: None,
                        reverse: false,
                    },
                    &mut dummy_stats,
                    &mut on_entry,
                )?;
                if let Some(existing_rid) = found_rid {
                    conflicts.push((UpsertConflictTarget::Index(idx_pos), existing_rid));
                }
            }

            if conflicts.is_empty() {
                finalize_and_validate_insert_row(
                    schema,
                    target.rowid_alias_idx,
                    rowid,
                    &mut coerced,
                )?;
                if let Some(ref mut ret_rows) = returning_rows {
                    ret_rows.push(eval_returning_row(
                        &plan.returning,
                        schema,
                        target.rowid_alias_idx,
                        rowid,
                        &coerced,
                        params,
                    )?);
                }
                ops.clear();
                let fk_row = (foreign_keys_enabled && !schema.foreign_keys.is_empty())
                    .then(|| coerced.clone());
                push_insert_row_ops(target, rowid, coerced, ops)?;
                tx.execute_mutations(ops)?;
                ops.clear();
                if let Some(ref r) = fk_row {
                    super::fk::check_child_fks_for_row(tx, catalog, schema, rowid, r, false)?;
                }
                changed += 1;
                if !schema.without_rowid {
                    last_inserted_rowid = Some(rowid);
                }
            } else {
                let matched = plan.on_conflict.iter().find_map(|c| {
                    conflicts
                        .iter()
                        .find(|(ct, _)| c.target.is_none() || c.target == Some(*ct))
                        .map(|(_, rid)| (c, *rid))
                });
                let Some((clause, existing_rid)) = matched else {
                    return Err(EngineError::Constraint {
                        kind: super::ConstraintKind::Unique,
                        message: "UNIQUE constraint failed".to_owned(),
                    });
                };
                match &clause.action {
                    PlannedUpsertAction::DoNothing => {}
                    PlannedUpsertAction::DoUpdate {
                        assignments,
                        where_clause,
                    } => {
                        let existing_row: Vec<Value> = if schema.without_rowid {
                            let raw = existing_wr_row.as_ref().ok_or_else(|| {
                                EngineError::Execution(
                                    "conflicting WITHOUT ROWID row disappeared".to_owned(),
                                )
                            })?;
                            crate::schema::without_rowid::decode_without_rowid_record(schema, raw)?
                        } else {
                            let existing_cell = tx
                                .lookup_table_row(schema.root_page, existing_rid)?
                                .ok_or_else(|| {
                                    EngineError::Execution(format!(
                                        "conflicting row {existing_rid} disappeared"
                                    ))
                                })?;
                            super::materialize_row_owned(schema, existing_cell)
                        };
                        if let Some(alias_idx) = target.rowid_alias_idx
                            && alias_idx < coerced.len()
                        {
                            coerced[alias_idx] = Value::Integer(rowid);
                        }
                        let mut combined_row =
                            Vec::with_capacity(existing_row.len() + coerced.len());
                        combined_row.extend_from_slice(&existing_row);
                        combined_row.extend_from_slice(&coerced);

                        if let Some(pred) = where_clause {
                            let cond = eval_upsert_bound_expr(
                                pred,
                                &target_only_cols,
                                &upsert_cols,
                                &existing_row,
                                &combined_row,
                                params,
                            )?;
                            if !is_truthy(&cond) {
                                continue;
                            }
                        }

                        let mut updated = existing_row.clone();
                        for (col_idx, expr) in assignments {
                            let val = eval_upsert_bound_expr(
                                expr,
                                &target_only_cols,
                                &upsert_cols,
                                &existing_row,
                                &combined_row,
                                params,
                            )?;
                            updated[*col_idx] = coerce_column_value(schema, *col_idx, val)?;
                        }

                        let new_rowid = if let Some(alias_idx) = target.rowid_alias_idx {
                            match updated[alias_idx] {
                                Value::Integer(rid) => rid,
                                Value::Null => {
                                    return Err(EngineError::Constraint {
                                        kind: super::ConstraintKind::NotNull,
                                        message: format!(
                                            "NOT NULL constraint failed: {}.{}",
                                            schema.name, schema.columns[alias_idx].name
                                        ),
                                    });
                                }
                                _ => {
                                    return Err(EngineError::Execution(format!(
                                        "datatype mismatch for INTEGER PRIMARY KEY column '{}'",
                                        schema.columns[alias_idx].name
                                    )));
                                }
                            }
                        } else {
                            existing_rid
                        };
                        if !schema.without_rowid
                            && new_rowid != existing_rid
                            && tx.lookup_table_row(schema.root_page, new_rowid)?.is_some()
                        {
                            return Err(EngineError::Constraint {
                                kind: super::ConstraintKind::PrimaryKey,
                                message: format!(
                                    "UNIQUE constraint failed: duplicate primary key rowid {new_rowid}"
                                ),
                            });
                        }

                        finalize_generated_for_row(
                            schema,
                            target.rowid_alias_idx,
                            new_rowid,
                            &mut updated,
                        )?;
                        validate_not_null(schema, target.rowid_alias_idx, &updated)?;
                        validate_check_constraints(
                            schema,
                            target.rowid_alias_idx,
                            new_rowid,
                            &updated,
                        )?;

                        let mut new_full_row = updated.clone();
                        if let Some(alias_idx) = target.rowid_alias_idx {
                            new_full_row[alias_idx] = Value::Integer(new_rowid);
                            updated[alias_idx] = Value::Null;
                        }
                        let has_triggers = catalog.has_triggers_on_table(&schema.name);
                        let modified_cols: Vec<usize> =
                            assignments.iter().map(|(c, _)| *c).collect();
                        if has_triggers {
                            let outcome = super::trigger::fire_triggers(
                                tx,
                                catalog,
                                foreign_keys_enabled,
                                schema,
                                crate::sql::TriggerTiming::Before,
                                super::trigger::TriggerFireEvent::Update(&modified_cols),
                                Some((existing_rid, &existing_row)),
                                Some((new_rowid, &new_full_row)),
                            )?;
                            if outcome == super::trigger::TriggerOutcome::IgnoreRow {
                                continue;
                            }
                        }

                        let dummy_update_plan = UpdatePlan {
                            conflict_action: ConflictAction::Abort,
                            schema: schema.clone(),
                            alias: None,
                            indexes: target.indexes.iter().map(|i| i.schema.clone()).collect(),
                            assignments: assignments.clone(),
                            from: None,
                            filter: None,
                            subqueries: Vec::new(),
                            returning: Vec::new(),
                        };
                        let touches_rowid_alias = target
                            .rowid_alias_idx
                            .is_some_and(|a| assignments.iter().any(|(idx, _)| *idx == a));
                        if let Some(ref mut ret_rows) = returning_rows {
                            ret_rows.push(eval_returning_row(
                                &plan.returning,
                                schema,
                                target.rowid_alias_idx,
                                new_rowid,
                                &new_full_row,
                                params,
                            )?);
                        }
                        let fk_tuple = foreign_keys_enabled.then(|| {
                            (
                                existing_rid,
                                existing_row.clone(),
                                new_rowid,
                                new_full_row.clone(),
                            )
                        });
                        let after_old_opt =
                            has_triggers.then(|| (existing_rid, existing_row.clone()));
                        let after_new_opt = has_triggers.then(|| (new_rowid, new_full_row.clone()));
                        let update_ops = build_update_ops(
                            tx,
                            &dummy_update_plan,
                            &mut [PendingUpdate {
                                old_rowid: existing_rid,
                                new_rowid,
                                old_full_row: existing_row,
                                new_full_row,
                                table_values: strip_virtual_columns(schema, &updated),
                            }],
                            touches_rowid_alias,
                        )?;
                        tx.mutate_rows(&update_ops, Some(crate::UpdateAction::Update))?;
                        if let Some((old_r, old_row, new_r, new_row)) = fk_tuple {
                            if !schema.foreign_keys.is_empty() {
                                super::fk::check_child_fks_for_row(
                                    tx, catalog, schema, new_r, &new_row, false,
                                )?;
                            }
                            let mut deferred_fk = Vec::new();
                            let mut visited_updates = std::collections::HashSet::new();
                            super::fk::enforce_parent_updates(
                                tx,
                                catalog,
                                schema,
                                &[(old_r, old_row, new_r, new_row)],
                                &mut deferred_fk,
                                &mut visited_updates,
                            )?;
                            super::fk::verify_deferred_parent_checks(tx, catalog, &deferred_fk)?;
                        }
                        if let (Some((o_rid, o_row)), Some((n_rid, n_row))) =
                            (after_old_opt, after_new_opt)
                        {
                            let _ = super::trigger::fire_triggers(
                                tx,
                                catalog,
                                foreign_keys_enabled,
                                schema,
                                crate::sql::TriggerTiming::After,
                                super::trigger::TriggerFireEvent::Update(&modified_cols),
                                Some((o_rid, &o_row)),
                                Some((n_rid, &n_row)),
                            )?;
                        }
                        changed += 1;
                    }
                }
            }
        }
        let returning_res = returning_rows.map(|rows| QueryResult {
            columns: plan.returning.iter().map(|p| p.name.clone()).collect(),
            rows,
        });
        Ok((changed, last_inserted_rowid, returning_res))
    })();

    match res {
        Ok(outcome) => {
            if owns_stmt_undo {
                tx.commit_statement_undo();
            }
            Ok(outcome)
        }
        Err(err) => {
            if owns_stmt_undo {
                tx.rollback_statement_undo();
            }
            Err(err)
        }
    }
}

pub(super) fn eval_upsert_bound_expr(
    expr: &Expr,
    target_only_cols: &[BoundColumn],
    upsert_cols: &[BoundColumn],
    target_row: &[Value],
    combined_row: &[Value],
    params: &[Value],
) -> Result<Value, EngineError> {
    let qualified = qualify_unqualified_columns(expr, &target_only_cols[0].qualifier);
    eval_bound_expr_with_params(&qualified, upsert_cols, combined_row, &[], &[], params).or_else(
        |_| eval_bound_expr_with_params(expr, target_only_cols, target_row, &[], &[], params),
    )
}

#[allow(clippy::too_many_lines)]
pub(super) fn qualify_unqualified_columns(expr: &Expr, target_qual: &str) -> Expr {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Column { table: Some(_), .. } => {
            expr.clone()
        }
        Expr::Column { table: None, name } => Expr::Column {
            table: Some(target_qual.to_owned()),
            name: name.clone(),
        },
        Expr::Function {
            name,
            args,
            wildcard,
            distinct,
            filter,
        } => Expr::Function {
            name: name.clone(),
            args: args
                .iter()
                .map(|a| qualify_unqualified_columns(a, target_qual))
                .collect(),
            wildcard: *wildcard,
            distinct: *distinct,
            filter: filter
                .as_deref()
                .map(|f| Box::new(qualify_unqualified_columns(f, target_qual))),
        },
        Expr::Unary { op, expr } => Expr::Unary {
            op: *op,
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
        },
        Expr::Collate { expr, collation } => Expr::Collate {
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
            collation: collation.clone(),
        },
        Expr::Binary { left, op, right } => Expr::Binary {
            left: Box::new(qualify_unqualified_columns(left, target_qual)),
            op: *op,
            right: Box::new(qualify_unqualified_columns(right, target_qual)),
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
            low: Box::new(qualify_unqualified_columns(low, target_qual)),
            high: Box::new(qualify_unqualified_columns(high, target_qual)),
            negated: *negated,
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
            list: list
                .iter()
                .map(|i| qualify_unqualified_columns(i, target_qual))
                .collect(),
            negated: *negated,
        },
        Expr::InSubquery { .. }
        | Expr::Exists { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Window(_)
        | Expr::Raise(_) => expr.clone(),
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => Expr::Case {
            operand: operand
                .as_deref()
                .map(|o| Box::new(qualify_unqualified_columns(o, target_qual))),
            when_clauses: when_clauses
                .iter()
                .map(|(w, t)| {
                    (
                        qualify_unqualified_columns(w, target_qual),
                        qualify_unqualified_columns(t, target_qual),
                    )
                })
                .collect(),
            else_clause: else_clause
                .as_deref()
                .map(|e| Box::new(qualify_unqualified_columns(e, target_qual))),
        },
        Expr::Cast { expr, type_name } => Expr::Cast {
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
            type_name: type_name.clone(),
        },
        Expr::Like {
            expr,
            pattern,
            escape,
            negated,
            is_glob,
        } => Expr::Like {
            expr: Box::new(qualify_unqualified_columns(expr, target_qual)),
            pattern: Box::new(qualify_unqualified_columns(pattern, target_qual)),
            escape: escape
                .as_deref()
                .map(|e| Box::new(qualify_unqualified_columns(e, target_qual))),
            negated: *negated,
            is_glob: *is_glob,
        },
        Expr::RowValue(items) => Expr::RowValue(
            items
                .iter()
                .map(|e| qualify_unqualified_columns(e, target_qual))
                .collect(),
        ),
    }
}
