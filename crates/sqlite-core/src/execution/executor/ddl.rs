use super::{
    BtreeMutation, Database, EngineError, ExecutionResult, ExecutionStats, JournalStore,
    LockableStore, PhysicalPlan, QueryResult, SchemaState, Value, WritablePageStore,
    WriteTransaction, check_constraint_passes, eval_expr_with_params, execute_delete,
    execute_insert_with_ops, execute_update, execute_write_pragma, explain_physical_plan,
    materialize_row, run_query_with_metrics, with_session_counters,
};

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) fn execute_in_tx_ref<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    schema: &mut SchemaState,
    exec_stats: &mut ExecutionStats,
    session_counters: &mut (i64, usize),
    plan: &PhysicalPlan,
    insert_ops: &mut Vec<BtreeMutation>,
    params: &[Value],
    foreign_keys_enabled: bool,
) -> Result<ExecutionResult, EngineError> {
    match plan {
        PhysicalPlan::CreateTable {
            name,
            columns,
            constraints,
            strict,
            without_rowid,
            raw_sql,
        } => {
            schema.catalog.create_table_with_options(
                tx,
                name.clone(),
                columns.clone(),
                constraints.clone(),
                *strict,
                *without_rowid,
                raw_sql.clone(),
            )?;
            schema.bump_generation();
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::CreateIndex {
            name,
            table,
            unique,
            columns,
            where_clause,
            raw_sql,
        } => {
            schema.catalog.create_index(
                tx,
                name.clone(),
                table,
                *unique,
                columns.clone(),
                where_clause.clone(),
                raw_sql.clone(),
            )?;
            schema.bump_generation();
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::Analyze { target } => {
            schema.stats = schema.catalog.analyze(tx, target.as_deref())?;
            schema.bump_generation();
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::TableInsert(insert) => {
            let mut last_rowid_out = None;
            let res = with_session_counters(session_counters.0, session_counters.1, || {
                execute_insert_with_ops(
                    tx,
                    &schema.catalog,
                    foreign_keys_enabled,
                    insert,
                    insert_ops,
                    params,
                    &mut last_rowid_out,
                )
            });
            match res {
                Ok((changed, last_rid, returning)) => {
                    session_counters.1 = changed;
                    if let Some(rid) = last_rid {
                        session_counters.0 = rid;
                    }
                    Ok(match returning {
                        Some(q) => ExecutionResult::Query(q),
                        None => ExecutionResult::RowsAffected(changed),
                    })
                }
                Err(err) => {
                    session_counters.1 = 0;
                    if let Some(rid) = last_rowid_out {
                        session_counters.0 = rid;
                    }
                    Err(err)
                }
            }
        }
        PhysicalPlan::TableUpdate {
            plan,
            access,
            from_op,
        } => {
            let res = with_session_counters(session_counters.0, session_counters.1, || {
                execute_update(
                    tx,
                    &schema.catalog,
                    foreign_keys_enabled,
                    plan,
                    access,
                    from_op.as_deref(),
                    params,
                )
            });
            match res {
                Ok((updated, returning)) => {
                    session_counters.1 = updated;
                    Ok(match returning {
                        Some(q) => ExecutionResult::Query(q),
                        None => ExecutionResult::RowsAffected(updated),
                    })
                }
                Err(err) => {
                    session_counters.1 = 0;
                    Err(err)
                }
            }
        }
        PhysicalPlan::TableDelete { plan, access } => {
            let res = with_session_counters(session_counters.0, session_counters.1, || {
                execute_delete(
                    tx,
                    &schema.catalog,
                    foreign_keys_enabled,
                    plan,
                    access,
                    params,
                )
            });
            match res {
                Ok((deleted, returning)) => {
                    session_counters.1 = deleted;
                    Ok(match returning {
                        Some(q) => ExecutionResult::Query(q),
                        None => ExecutionResult::RowsAffected(deleted),
                    })
                }
                Err(err) => {
                    session_counters.1 = 0;
                    Err(err)
                }
            }
        }
        PhysicalPlan::Query(op) => {
            let mut reader = &*tx;
            let (query, run_stats) =
                with_session_counters(session_counters.0, session_counters.1, || {
                    run_query_with_metrics(op, &mut reader, params)
                })?;
            *exec_stats = run_stats;
            Ok(ExecutionResult::Query(query))
        }
        PhysicalPlan::ExplainQueryPlan(inner) => Ok(ExecutionResult::Query(QueryResult {
            columns: vec!["detail".to_owned()],
            rows: explain_physical_plan(inner),
        })),
        PhysicalPlan::TransactionControl(_) => {
            unreachable!("transaction control statements are handled by session runner")
        }
        PhysicalPlan::CreateView {
            if_not_exists,
            name,
            columns,
            query,
            raw_sql,
        } => {
            let prev_version = schema.catalog.version();
            schema.catalog.create_view(
                tx,
                *if_not_exists,
                name.clone(),
                columns.clone(),
                (**query).clone(),
                raw_sql.clone(),
            )?;
            if schema.catalog.version() != prev_version {
                schema.bump_generation();
            }
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::CreateTrigger(def) => {
            schema.catalog.create_trigger(tx, (**def).clone())?;
            schema.bump_generation();
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::DropTrigger { name, if_exists } => {
            schema.catalog.drop_trigger(tx, name, *if_exists)?;
            schema.bump_generation();
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::DropTable { name, if_exists } => {
            let fk_deleted = if foreign_keys_enabled {
                super::fk::enforce_drop_table_fk(tx, &schema.catalog, name)?
            } else {
                0
            };
            let prev_version = schema.catalog.version();
            schema.catalog.drop_table(tx, name, *if_exists)?;
            if schema.catalog.version() != prev_version {
                if fk_deleted > 0 {
                    session_counters.1 = fk_deleted;
                }
                schema.stats = schema.catalog.load_stats_in_tx(tx)?;
                schema.bump_generation();
            }
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::DropIndex { name, if_exists } => {
            let prev_version = schema.catalog.version();
            schema.catalog.drop_index(tx, name, *if_exists)?;
            if schema.catalog.version() != prev_version {
                schema.stats = schema.catalog.load_stats_in_tx(tx)?;
                schema.bump_generation();
            }
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::DropView { name, if_exists } => {
            let prev_version = schema.catalog.version();
            schema.catalog.drop_view(tx, name, *if_exists)?;
            if schema.catalog.version() != prev_version {
                schema.bump_generation();
            }
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::AlterTable { table, action } => {
            if let crate::sql::AlterTableAction::AddColumn { column, .. } = action
                && !column.checks.is_empty()
                && let Some(tbl) = schema
                    .catalog
                    .tables()
                    .iter()
                    .find(|t| t.name.eq_ignore_ascii_case(table))
                && !column.primary_key
                && !column.unique
                && tbl.column_index(&column.name).is_none()
            {
                let new_col = crate::schema::ColumnSchema::from_def(column.clone());
                if !(new_col.not_null && matches!(new_col.default_value, Value::Null)) {
                    let mut cols = tbl.columns.clone();
                    cols.push(new_col.clone());
                    let rowid_alias_idx = tbl.rowid_alias_index();
                    let mut rows_to_check: Vec<Vec<Value>> = Vec::new();
                    if tbl.without_rowid {
                        for entry in tx.read_index(tbl.root_page)? {
                            rows_to_check.push(
                                crate::schema::without_rowid::decode_without_rowid_record(
                                    tbl, &entry,
                                )?,
                            );
                        }
                    } else {
                        for cell in &tx.read_table(tbl.root_page)? {
                            let mut row_vals = materialize_row(tbl, cell);
                            if let Some(alias_idx) = rowid_alias_idx {
                                row_vals[alias_idx] = Value::Integer(cell.rowid);
                            }
                            rows_to_check.push(row_vals);
                        }
                    }
                    for mut row_vals in rows_to_check {
                        row_vals.push(new_col.default_value.clone());
                        for check_expr in &column.checks {
                            let val =
                                eval_expr_with_params(check_expr, &cols, &row_vals, &[], &[])?;
                            if !check_constraint_passes(val.as_ref()) {
                                return Err(EngineError::Constraint {
                                    kind: super::ConstraintKind::Check,
                                    message: "CHECK constraint failed".to_owned(),
                                });
                            }
                        }
                    }
                }
            }
            schema.catalog.alter_table(tx, table, action.clone())?;
            schema.stats = schema.catalog.load_stats_in_tx(tx)?;
            schema.bump_generation();
            Ok(ExecutionResult::Ok)
        }
        PhysicalPlan::Pragma {
            schema: db_schema,
            name,
            arg,
        } => execute_write_pragma(
            tx,
            &schema.catalog,
            db_schema.as_deref(),
            name,
            arg.as_ref(),
            foreign_keys_enabled,
        ),
        PhysicalPlan::Vacuum { .. } => Err(EngineError::Execution(
            "cannot VACUUM from within a transaction".to_owned(),
        )),
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    pub(super) fn execute_vacuum(
        &mut self,
        schema_name: Option<&str>,
    ) -> Result<ExecutionResult, EngineError> {
        if let Some(name) = schema_name
            && !name.eq_ignore_ascii_case("main")
        {
            return Err(EngineError::Execution(format!("unknown database {name}")));
        }

        let pending_mode = self.pending_auto_vacuum;
        let schema = &mut self.schema;
        let result = self.tx_manager.run_vacuum(|pager, validation_cookie| {
            schema.loaded_schema_cookie = None;
            schema.refresh_from_pager(pager, validation_cookie)?;
            crate::execution::vacuum::build_vacuum_shadow_pages_with_mode(
                pager,
                &schema.catalog,
                pending_mode,
            )
        });
        if result.is_ok() {
            self.pending_auto_vacuum = None;
        }
        match result {
            Ok(()) => {
                self.schema.reload(&mut self.tx_manager)?;
                Ok(ExecutionResult::Ok)
            }
            Err(err) => {
                self.schema.loaded_schema_cookie = None;
                self.schema.bump_generation();
                Err(err)
            }
        }
    }
}
