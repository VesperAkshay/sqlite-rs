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
        PhysicalPlan::CreateTableAs { name, ddl, query } => {
            let Some(op) = query else {
                return Ok(ExecutionResult::Ok);
            };
            let crate::sql::Statement::CreateTable { columns, .. } =
                crate::sql::parse_statement(ddl)?
            else {
                unreachable!()
            };
            let (result, stats) =
                with_session_counters(session_counters.0, session_counters.1, || {
                    run_query_with_metrics(op, &mut &*tx, params)
                })?;
            *exec_stats = stats;
            let prev = schema.catalog.clone();
            let sp = tx.begin_savepoint_undo();
            let outcome = (|| -> Result<(), EngineError> {
                schema.catalog.create_table_with_options(
                    tx,
                    name.clone(),
                    columns,
                    vec![],
                    false,
                    false,
                    ddl.clone(),
                )?;
                let root_page = schema.catalog.get_table(name).expect("new table").root_page;
                let ops = result
                    .rows
                    .into_iter()
                    .zip(1_i64..)
                    .map(|(values, rowid)| BtreeMutation::TableInsert {
                        root_page,
                        rowid,
                        values,
                    })
                    .collect::<Vec<_>>();
                tx.execute_mutations(&ops)?;
                Ok(())
            })();
            if outcome.is_err() {
                tx.rollback_to_savepoint_undo(sp);
                schema.catalog = prev;
            }
            tx.release_savepoint_undo(sp);
            schema.bump_generation();
            outcome.map(|()| ExecutionResult::Ok)
        }
        PhysicalPlan::CreateTable {
            if_not_exists,
            name,
            columns,
            constraints,
            strict,
            without_rowid,
            raw_sql,
        } => {
            if *if_not_exists
                && (schema.catalog.get_table(name).is_some()
                    || schema.catalog.get_view(name).is_some())
            {
                return Ok(ExecutionResult::Ok);
            }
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
            if_not_exists,
            name,
            table,
            unique,
            columns,
            where_clause,
            raw_sql,
        } => {
            if *if_not_exists && schema.catalog.get_index(name).is_some() {
                return Ok(ExecutionResult::Ok);
            }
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
        PhysicalPlan::Reindex { target } => execute_reindex(tx, schema, target.as_deref()),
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
                            let val = crate::execution::datetime::schema_eval(|| {
                                eval_expr_with_params(check_expr, &cols, &row_vals, &[], &[])
                            })?;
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

fn parse_collation_name(name: &str) -> Option<sqlite_types::Collation> {
    if name.eq_ignore_ascii_case("BINARY") {
        Some(sqlite_types::Collation::Binary)
    } else if name.eq_ignore_ascii_case("NOCASE") {
        Some(sqlite_types::Collation::NoCase)
    } else if name.eq_ignore_ascii_case("RTRIM") {
        Some(sqlite_types::Collation::Rtrim)
    } else {
        crate::udf::collation(name)
    }
}

fn execute_reindex<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    schema: &mut SchemaState,
    target: Option<&str>,
) -> Result<ExecutionResult, EngineError> {
    let indexes_to_rebuild: Vec<crate::schema::IndexSchema> = match target {
        None => schema.catalog.indexes().to_vec(),
        Some(name) => {
            if let Some(coll) = parse_collation_name(name) {
                schema
                    .catalog
                    .indexes()
                    .iter()
                    .filter(|idx| idx.columns.iter().any(|c| c.collation == coll))
                    .cloned()
                    .collect()
            } else if name.eq_ignore_ascii_case("expressions") {
                schema
                    .catalog
                    .indexes()
                    .iter()
                    .filter(|idx| idx.columns.iter().any(|c| c.expr.is_some()))
                    .cloned()
                    .collect()
            } else if schema.catalog.get_table(name).is_some() {
                schema.catalog.indexes_for_table(name)
            } else if let Some(idx) = schema.catalog.get_index(name) {
                vec![idx.clone()]
            } else {
                return Err(EngineError::Execution(format!(
                    "no such collation/index/table: {name}"
                )));
            }
        }
    };

    for index in &indexes_to_rebuild {
        rebuild_index(tx, &schema.catalog, index)?;
    }
    schema.bump_generation();
    Ok(ExecutionResult::Ok)
}

fn rebuild_index<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &crate::schema::Catalog,
    index: &crate::schema::IndexSchema,
) -> Result<(), EngineError> {
    let table = catalog.get_table(&index.table_name).ok_or_else(|| {
        EngineError::Execution(format!(
            "missing table '{}' for index '{}'",
            index.table_name, index.name
        ))
    })?;
    let specs = index.specs();
    let existing_entries = tx.read_index(index.root_page)?;
    let plain_cols: Vec<Option<usize>> = index.columns.iter().map(|c| c.column_index).collect();
    let wr_suffix = if table.without_rowid {
        crate::schema::without_rowid::without_rowid_secondary_index_suffix(table, &plain_cols)
    } else {
        Vec::new()
    };

    let build_entry_for_row =
        |full_row: Vec<Value>, rowid_opt: Option<i64>| -> Result<Option<Vec<Value>>, EngineError> {
            if let Some(ref pred) = index.where_clause {
                let val = crate::execution::datetime::schema_eval(|| {
                    eval_expr_with_params(pred, &table.columns, &full_row, &[], &[])
                })?;
                if !crate::execution::expression::is_truthy(&val) {
                    return Ok(None);
                }
            }
            let mut entry = Vec::with_capacity(
                index.columns.len()
                    + if table.without_rowid {
                        wr_suffix.len()
                    } else {
                        1
                    },
            );
            for col_schema in &index.columns {
                if let Some(col_idx) = col_schema.column_index {
                    entry.push(full_row.get(col_idx).cloned().unwrap_or(Value::Null));
                } else if let Some(ref expr) = col_schema.expr {
                    let val = crate::execution::datetime::schema_eval(|| {
                        eval_expr_with_params(expr, &table.columns, &full_row, &[], &[])
                    })?;
                    entry.push(val);
                } else {
                    entry.push(Value::Null);
                }
            }
            if table.without_rowid {
                for &pk_col in &wr_suffix {
                    entry.push(full_row.get(pk_col).cloned().unwrap_or(Value::Null));
                }
            } else if let Some(rowid) = rowid_opt {
                entry.push(Value::Integer(rowid));
            }
            Ok(Some(entry))
        };

    let mut new_entries = Vec::new();
    if table.without_rowid {
        let raw_entries = tx.read_index(table.root_page)?;
        new_entries.reserve(raw_entries.len());
        for raw_entry in raw_entries {
            let full_row =
                crate::schema::without_rowid::decode_without_rowid_record(table, &raw_entry)
                    .map_err(|e| EngineError::Execution(e.to_string()))?;
            if let Some(entry) = build_entry_for_row(full_row, None)? {
                new_entries.push(entry);
            }
        }
    } else {
        let existing_rows = tx.read_table(table.root_page)?;
        new_entries.reserve(existing_rows.len());
        for cell in existing_rows {
            let full_row = materialize_row(table, &cell);
            if let Some(entry) = build_entry_for_row(full_row, Some(cell.rowid))? {
                new_entries.push(entry);
            }
        }
    }

    let mut ops = Vec::with_capacity(existing_entries.len() + new_entries.len());
    for entry in existing_entries {
        ops.push(BtreeMutation::IndexDelete {
            root_page: index.root_page,
            specs: specs.clone(),
            entry,
        });
    }
    for entry in new_entries {
        ops.push(BtreeMutation::IndexInsert {
            root_page: index.root_page,
            specs: specs.clone(),
            unique: index.unique,
            entry,
        });
    }
    tx.execute_mutations(&ops)?;
    Ok(())
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    pub(super) fn apply_cache_setting(&self) {
        let pager = self.tx_manager.pager();
        let n = self.cache_setting;
        let budget = if n < 0 {
            u64::from(n.unsigned_abs()) * 1024 / u64::from(pager.page_size().get())
        } else {
            u64::from(n.unsigned_abs())
        };
        let budget = usize::try_from(budget).unwrap_or(usize::MAX).max(1);
        // A mutation can pin several b-tree and metadata budget at once.
        pager.resize_cache(budget.max(16));
        self.tx_manager.set_max_dirty_pages(budget);
    }
    pub(super) fn vacuum_into(
        &mut self,
        schema: Option<&str>,
        expr: &crate::sql::Expr,
        params: &[super::Value],
    ) -> Result<ExecutionResult, EngineError> {
        crate::execution::pragma::validate_pragma_schema(schema)?;
        let super::Value::Text(path) =
            crate::execution::expression::eval_expr_with_params(expr, &[], &[], &[], params)?
        else {
            return Err(EngineError::Execution("non-text filename".into()));
        };
        if path.contains('\0') {
            return Err(EngineError::Execution("invalid filename".into()));
        }
        let fs = self.attached.vfs.clone();
        #[cfg(not(target_arch = "wasm32"))]
        let fs = fs.or_else(|| {
            Some(std::sync::Arc::new(sqlite_storage::StdFsVfs)
                as std::sync::Arc<dyn sqlite_storage::Vfs>)
        });
        let fs = fs.ok_or_else(|| EngineError::Execution("requires VFS".into()))?;
        let size = if self.tx_manager.is_wal_mode() {
            None
        } else {
            self.pending_size
        };
        let tx = self.tx_manager.begin_read()?;
        let pager = tx.pager();
        let catalog = super::Catalog::load_from_pager(pager)?;
        let mut image = crate::execution::vacuum::build_vacuum_shadow_pages_with_mode(
            pager,
            &catalog,
            size,
            self.pending_auto_vacuum,
        )?
        .ok_or_else(|| EngineError::Execution("missing database header".into()))?;
        image[0][18..20].fill(1);
        crate::execution::vacuum::export(fs.as_ref(), std::path::Path::new(&path), &image)
            .map_err(|err| EngineError::Execution(err.to_string()))?;
        Ok(ExecutionResult::Ok)
    }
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
        let size = if self.tx_manager.is_wal_mode()
            || self.tx_manager.pager().is_in_memory() && !self.schema.catalog.tables().is_empty()
        {
            None
        } else {
            self.pending_size
        };
        let schema = &mut self.schema;
        let result = self.tx_manager.run_vacuum(|pager, validation_cookie| {
            schema.loaded_schema_cookie = None;
            schema.refresh_from_pager(pager, validation_cookie)?;
            crate::execution::vacuum::build_vacuum_shadow_pages_with_mode(
                pager,
                &schema.catalog,
                size,
                pending_mode,
            )
        });
        if result.is_ok() {
            self.pending_auto_vacuum = None;
            if self.pending_size.take().is_some() {
                self.apply_cache_setting();
            }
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
