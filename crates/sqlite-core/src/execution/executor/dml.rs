use super::{
    Affinity, BoundColumn, BtreeMutation, Catalog, Cell, Collation, ConflictAction, DatabaseStats,
    DeletePlan, DmlAccessPlan, EngineError, ExecutionStats, ExecutorSubqueryContext, Expr, HashSet,
    IndexColumnSpec, IndexRangeBound, IndexSchema, InsertPlanCache, JournalStore, LazyTableRow,
    LockableStore, PagerStreamError, PhysicalInsertPlan, PhysicalInsertSource, PhysicalOperator,
    PhysicalPlanner, PhysicalSubquery, ProjectedColumn, QueryResult, RangeBoundExpr, RecordScratch,
    ResolvedInsertTarget, ScanControl, SchemaError, SubqueryEnv, TableLeafCell, TableSchema,
    UpdatePlan, Value, WritablePageStore, WriteTransaction, apply_value_affinity,
    check_constraint_passes, collect_expr_required_cols, decode_record, eval_bound_expr_ref,
    eval_bound_expr_with_params, eval_bound_expr_with_sq, eval_expr_with_params,
    execute_upsert_rows, is_truthy, is_truthy_ref, materialize_row_owned, max_record_cols_needed,
    populate_generated_columns, run_query_with_metrics, strip_virtual_columns,
    validate_insert_values,
};
use crate::schema::ColumnSchema;
use crate::sql::Literal;
use sqlite_storage::PageId;

struct AutoincState {
    seq_root_page: Option<PageId>,
    seq_row: Option<(i64, i64)>,
    max_seq: i64,
    dirty: bool,
}

impl AutoincState {
    fn find_sqlite_sequence_root<S: LockableStore + WritablePageStore, J: JournalStore>(
        tx: &WriteTransaction<'_, S, J>,
        catalog: Option<&Catalog>,
    ) -> Result<Option<PageId>, EngineError> {
        if let Some(root) = catalog
            .and_then(|c| c.get_table("sqlite_sequence"))
            .map(|t| t.root_page)
        {
            return Ok(Some(root));
        }
        let schema_page = PageId::new(1)?;
        for cell in tx.read_table(schema_page)? {
            if cell.values.len() < 4 {
                continue;
            }
            let is_table =
                matches!(&cell.values[0], Value::Text(t) if t.eq_ignore_ascii_case("table"));
            let is_seq = matches!(&cell.values[1], Value::Text(n) if n.eq_ignore_ascii_case("sqlite_sequence"));
            if is_table
                && is_seq
                && let Value::Integer(pg) = cell.values[3]
                && let Ok(pg_u32) = u32::try_from(pg)
                && let Ok(pid) = PageId::new(pg_u32)
            {
                return Ok(Some(pid));
            }
        }
        Ok(None)
    }

    fn prepare<S: LockableStore + WritablePageStore, J: JournalStore>(
        tx: &WriteTransaction<'_, S, J>,
        catalog: Option<&Catalog>,
        schema: &TableSchema,
        highest_existing: Option<i64>,
    ) -> Result<Option<Self>, EngineError> {
        if !schema.has_autoincrement() {
            return Ok(None);
        }
        let seq_root_page = Self::find_sqlite_sequence_root(tx, catalog)?;
        let mut seq_row = None;
        let mut current_seq = 0_i64;
        if let Some(root) = seq_root_page {
            for cell in tx.read_table(root)? {
                if let Some(Value::Text(name)) = cell.values.first()
                    && name.eq_ignore_ascii_case(&schema.name)
                {
                    let val = match cell.values.get(1) {
                        Some(Value::Integer(v)) => *v,
                        _ => 0,
                    };
                    seq_row = Some((cell.rowid, val));
                    current_seq = val;
                    break;
                }
            }
        }
        let max_seq = highest_existing.unwrap_or(0).max(current_seq);
        Ok(Some(Self {
            seq_root_page,
            seq_row,
            max_seq,
            dirty: false,
        }))
    }

    const fn next_auto_rowid(&self) -> Option<i64> {
        self.max_seq.checked_add(1)
    }

    const fn record_rowid(&mut self, rowid: i64) {
        if rowid > self.max_seq {
            self.max_seq = rowid;
            self.dirty = true;
        }
        if self.seq_row.is_none() {
            self.dirty = true;
        }
    }

    fn flush<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        table_name: &str,
    ) -> Result<(), EngineError> {
        if !self.dirty {
            return Ok(());
        }
        let root = if let Some(root) = self.seq_root_page {
            root
        } else if let Some(existing_root) = Self::find_sqlite_sequence_root(tx, None)? {
            self.seq_root_page = Some(existing_root);
            existing_root
        } else {
            let root = tx.allocate_table_leaf_page()?;
            let schema_page = PageId::new(1)?;
            let next_schema_rid = tx
                .max_table_rowid(schema_page)?
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| EngineError::Execution("sqlite_schema rowid overflow".to_owned()))?;
            tx.insert_table_row(
                schema_page,
                next_schema_rid,
                &[
                    Value::Text("table".to_owned()),
                    Value::Text("sqlite_sequence".to_owned()),
                    Value::Text("sqlite_sequence".to_owned()),
                    Value::Integer(i64::from(root.get())),
                    Value::Text("CREATE TABLE sqlite_sequence(name,seq)".to_owned()),
                ],
            )?;
            tx.mark_schema_modified();
            self.seq_root_page = Some(root);
            root
        };
        if self.seq_row.is_none() {
            for cell in tx.read_table(root)? {
                if let Some(Value::Text(name)) = cell.values.first()
                    && name.eq_ignore_ascii_case(table_name)
                {
                    let val = match cell.values.get(1) {
                        Some(Value::Integer(v)) => *v,
                        _ => 0,
                    };
                    self.seq_row = Some((cell.rowid, val));
                    self.max_seq = self.max_seq.max(val);
                    break;
                }
            }
        }
        if let Some((seq_rid, _)) = self.seq_row {
            tx.update_table_row(
                root,
                seq_rid,
                seq_rid,
                &[
                    Value::Text(table_name.to_owned()),
                    Value::Integer(self.max_seq),
                ],
            )?;
        } else {
            let next_rid = tx
                .max_table_rowid(root)?
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| {
                    EngineError::Execution("sqlite_sequence rowid overflow".to_owned())
                })?;
            tx.insert_table_row(
                root,
                next_rid,
                &[
                    Value::Text(table_name.to_owned()),
                    Value::Integer(self.max_seq),
                ],
            )?;
            self.seq_row = Some((next_rid, self.max_seq));
        }
        self.dirty = false;
        Ok(())
    }
}

fn is_pseudo_rowid_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("rowid")
        || name.eq_ignore_ascii_case("_rowid_")
        || name.eq_ignore_ascii_case("oid")
}

pub(super) fn expr_references_pseudo_rowid(expr: &Expr, schema: &TableSchema) -> bool {
    if schema.without_rowid {
        return false;
    }
    let mut found = false;
    crate::sql::visit_expr(expr, &mut |e| {
        if let Expr::Column { name, .. } = e
            && is_pseudo_rowid_name(name)
            && schema.column_index(name).is_none()
        {
            found = true;
        }
    });
    found
}

#[allow(clippy::too_many_lines)]
pub(super) fn substitute_pseudo_rowid_expr(expr: &Expr, schema: &TableSchema, rowid: i64) -> Expr {
    #[allow(clippy::too_many_lines)]
    fn rewrite(expr: &Expr, schema: &TableSchema, rowid: i64) -> Expr {
        match expr {
            Expr::Column { name, .. }
                if is_pseudo_rowid_name(name) && schema.column_index(name).is_none() =>
            {
                Expr::Literal(Literal::Integer(rowid))
            }
            Expr::Unary { op, expr } => Expr::Unary {
                op: *op,
                expr: Box::new(rewrite(expr, schema, rowid)),
            },
            Expr::Binary { left, op, right } => Expr::Binary {
                left: Box::new(rewrite(left, schema, rowid)),
                op: *op,
                right: Box::new(rewrite(right, schema, rowid)),
            },
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => Expr::Between {
                expr: Box::new(rewrite(expr, schema, rowid)),
                negated: *negated,
                low: Box::new(rewrite(low, schema, rowid)),
                high: Box::new(rewrite(high, schema, rowid)),
            },
            Expr::InList {
                expr,
                negated,
                list,
            } => Expr::InList {
                expr: Box::new(rewrite(expr, schema, rowid)),
                negated: *negated,
                list: list.iter().map(|e| rewrite(e, schema, rowid)).collect(),
            },
            Expr::InSubquery {
                expr,
                negated,
                query,
            } => Expr::InSubquery {
                expr: Box::new(rewrite(expr, schema, rowid)),
                negated: *negated,
                query: query.clone(),
            },
            Expr::Function {
                name,
                args,
                distinct,
                wildcard,
                filter,
            } => Expr::Function {
                name: name.clone(),
                args: args.iter().map(|a| rewrite(a, schema, rowid)).collect(),
                distinct: *distinct,
                wildcard: *wildcard,
                filter: filter.as_ref().map(|f| Box::new(rewrite(f, schema, rowid))),
            },
            Expr::Case {
                operand,
                when_clauses,
                else_clause,
            } => Expr::Case {
                operand: operand
                    .as_ref()
                    .map(|o| Box::new(rewrite(o, schema, rowid))),
                when_clauses: when_clauses
                    .iter()
                    .map(|(w, t)| (rewrite(w, schema, rowid), rewrite(t, schema, rowid)))
                    .collect(),
                else_clause: else_clause
                    .as_ref()
                    .map(|e| Box::new(rewrite(e, schema, rowid))),
            },
            Expr::Cast { expr, type_name } => Expr::Cast {
                expr: Box::new(rewrite(expr, schema, rowid)),
                type_name: type_name.clone(),
            },
            Expr::Collate { expr, collation } => Expr::Collate {
                expr: Box::new(rewrite(expr, schema, rowid)),
                collation: collation.clone(),
            },
            Expr::Like {
                expr,
                negated,
                pattern,
                escape,
                is_glob,
            } => Expr::Like {
                expr: Box::new(rewrite(expr, schema, rowid)),
                negated: *negated,
                pattern: Box::new(rewrite(pattern, schema, rowid)),
                escape: escape.as_ref().map(|e| Box::new(rewrite(e, schema, rowid))),
                is_glob: *is_glob,
            },
            Expr::RowValue(items) => {
                Expr::RowValue(items.iter().map(|i| rewrite(i, schema, rowid)).collect())
            }
            other => other.clone(),
        }
    }
    rewrite(expr, schema, rowid)
}

fn append_pseudo_rowid_bound_cols(
    qualifier: &str,
    schema: &TableSchema,
    cols: &mut Vec<BoundColumn>,
) {
    if schema.without_rowid {
        return;
    }
    for rname in ["rowid", "_rowid_", "oid"] {
        if schema.column_index(rname).is_none() {
            cols.push(BoundColumn {
                json_value: false,
                qualifier: qualifier.to_owned(),
                column: ColumnSchema {
                    name: rname.to_owned(),
                    data_type: "INTEGER".to_owned(),
                    affinity: Affinity::Integer,
                    collation: Collation::Binary,
                    primary_key: false,
                    pk_ordinal: 0,
                    is_rowid_alias: false,
                    not_null: false,
                    unique: false,
                    default_value: Value::Null,
                    default_expr: None,
                    default_sql: None,
                    generated: None,
                },
            });
        }
    }
}

fn append_pseudo_rowid_values(schema: &TableSchema, rowid: i64, values: &mut Vec<Value>) {
    if schema.without_rowid {
        return;
    }
    for rname in ["rowid", "_rowid_", "oid"] {
        if schema.column_index(rname).is_none() {
            values.push(Value::Integer(rowid));
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn try_execute_cached_insert<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    insert_cache: &mut InsertPlanCache,
    insert_ops: &mut Vec<BtreeMutation>,
    table: &str,
    columns: Option<&[String]>,
    values: &[Vec<Expr>],
    last_rowid_out: &mut Option<i64>,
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
    execute_insert_direct(tx, &target, values, insert_ops, Some(last_rowid_out))
}

fn value_type_name(val: &Value) -> &'static str {
    match val {
        Value::Null => "NULL",
        Value::Integer(_) => "INT",
        Value::Real(_) => "REAL",
        Value::Text(_) => "TEXT",
        Value::Blob(_) => "BLOB",
    }
}

pub(super) fn coerce_column_value(
    schema: &TableSchema,
    col_idx: usize,
    raw_val: Value,
) -> Result<Value, EngineError> {
    let col = &schema.columns[col_idx];
    if schema.strict && col.data_type.trim().eq_ignore_ascii_case("ANY") {
        return Ok(raw_val);
    }
    let coerced = col.apply_affinity(raw_val);
    if schema.strict && !matches!(coerced, Value::Null) {
        let upper = col.data_type.trim().to_ascii_uppercase();
        let ok = match upper.as_str() {
            "INT" | "INTEGER" => matches!(coerced, Value::Integer(_)),
            "REAL" => matches!(coerced, Value::Real(_)),
            "TEXT" => matches!(coerced, Value::Text(_)),
            "BLOB" => matches!(coerced, Value::Blob(_)),
            _ => false,
        };
        if !ok {
            return Err(EngineError::Constraint {
                kind: super::ConstraintKind::Datatype,
                message: format!(
                    "cannot store {} value in {} column {}.{}",
                    value_type_name(&coerced),
                    col.data_type,
                    schema.name,
                    col.name
                ),
            });
        }
    }
    Ok(coerced)
}

pub(super) fn finalize_generated_for_row(
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    rowid: i64,
    row: &mut [Value],
) -> Result<(), EngineError> {
    if schema.gen_eval_order.is_empty() {
        return Ok(());
    }
    let saved_alias = rowid_alias_idx.map(|idx| {
        let prev = row[idx].clone();
        row[idx] = Value::Integer(rowid);
        (idx, prev)
    });
    populate_generated_columns(schema, row, false)?;
    for &idx in &schema.gen_eval_order {
        let checked = coerce_column_value(schema, idx, row[idx].clone())?;
        row[idx] = checked;
    }
    if let Some((idx, prev)) = saved_alias {
        row[idx] = prev;
    }
    Ok(())
}

pub(super) fn validate_insert_row_constraints(
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    rowid: i64,
    coerced: &[Value],
) -> Result<(), EngineError> {
    crate::runtime::tick()?;
    validate_not_null(schema, rowid_alias_idx, coerced)?;
    validate_check_constraints(schema, rowid_alias_idx, rowid, coerced)
}

pub(super) fn finalize_and_validate_insert_row(
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    rowid: i64,
    coerced: &mut [Value],
) -> Result<(), EngineError> {
    finalize_generated_for_row(schema, rowid_alias_idx, rowid, coerced)?;
    validate_insert_row_constraints(schema, rowid_alias_idx, rowid, coerced)
}

pub(super) fn insert_default(col: &ColumnSchema) -> Result<Value, EngineError> {
    if let Some(expr) = &col.default_expr {
        let value = eval_expr_with_params(expr, &[], &[], &[], &[])?;
        Ok(apply_value_affinity(col.affinity, value))
    } else {
        Ok(col.default_value.clone())
    }
}

fn insert_defaults(target: &ResolvedInsertTarget) -> Result<Vec<Value>, EngineError> {
    target
        .schema
        .columns
        .iter()
        .enumerate()
        .map(|(idx, col)| {
            if col.default_expr.is_some() && target.column_mapping.contains(&idx) {
                Ok(Value::Null)
            } else {
                insert_default(col)
            }
        })
        .collect()
}

fn coerce_values_row(
    schema: &TableSchema,
    row_exprs: &[Option<Expr>],
    params: &[Value],
) -> Result<Vec<Value>, EngineError> {
    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::with_write_profile_mut(|p| p.row_buffers += 1);
    let mut coerced = Vec::with_capacity(schema.columns.len());
    for (col_idx, (col, maybe_expr)) in schema.columns.iter().zip(row_exprs).enumerate() {
        let raw_val = match maybe_expr {
            Some(expr) => eval_expr_with_params(expr, &schema.columns, &[], &[], params)?,
            None => insert_default(col)?,
        };
        coerced.push(coerce_column_value(schema, col_idx, raw_val)?);
    }
    if let Some(Some(rid_expr)) = row_exprs.get(schema.columns.len()) {
        let raw_rid = eval_expr_with_params(rid_expr, &schema.columns, &[], &[], params)?;
        coerced.push(apply_value_affinity(Affinity::Integer, raw_rid));
    }
    Ok(coerced)
}

fn coerce_select_row(
    target: &ResolvedInsertTarget,
    src_row: Vec<Value>,
) -> Result<Vec<Value>, EngineError> {
    let schema = &target.schema;
    let mut coerced = insert_defaults(target)?;
    let mut explicit_rowid: Option<Value> = None;
    for (&col_idx, raw_val) in target.column_mapping.iter().zip(src_row) {
        if col_idx == usize::MAX {
            explicit_rowid = Some(apply_value_affinity(Affinity::Integer, raw_val));
        } else {
            coerced[col_idx] = coerce_column_value(schema, col_idx, raw_val)?;
        }
    }
    if let Some(rid_val) = explicit_rowid {
        coerced.push(rid_val);
    }
    Ok(coerced)
}

#[allow(clippy::too_many_lines)]
fn execute_insert_select_streaming<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    target: &ResolvedInsertTarget,
    sel_op: &PhysicalOperator,
    ops: &mut Vec<BtreeMutation>,
    params: &[Value],
) -> Result<(usize, Option<i64>), EngineError> {
    let owns_stmt_undo = !tx.is_statement_undo_active();
    if owns_stmt_undo {
        tx.begin_statement_undo()?;
    }
    let res = (|| -> Result<(usize, Option<i64>), EngineError> {
        ops.clear();
        let highest_existing = if target.schema.without_rowid {
            None
        } else {
            tx.max_table_rowid(target.schema.root_page)?
        };
        let mut autoinc = AutoincState::prepare(tx, None, &target.schema, highest_existing)?;
        let mut next_auto_rowid = if let Some(ref ai) = autoinc {
            ai.next_auto_rowid()
        } else {
            highest_existing.unwrap_or(0).checked_add(1)
        };
        let mut batch_rowids = HashSet::new();
        let mut fallback_rng_state =
            if !target.schema.without_rowid && next_auto_rowid.is_none() && autoinc.is_none() {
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
                let mut coerced = coerce_select_row(target, src_row)?;
                let rowid = if target.schema.without_rowid {
                    0
                } else {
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
                    rowid
                };

                finalize_and_validate_insert_row(
                    &target.schema,
                    target.rowid_alias_idx,
                    rowid,
                    &mut coerced,
                )?;
                if !target.schema.without_rowid {
                    last_inserted_rowid = Some(rowid);
                    if let Some(ref mut ai) = autoinc {
                        ai.record_rowid(rowid);
                    }
                }
                row_count += 1;
                push_insert_row_ops(target, rowid, coerced, ops)?;
            }
        }

        tx.execute_mutations(ops)?;
        ops.clear();
        if let Some(ref mut ai) = autoinc {
            ai.flush(tx, &target.schema.name)?;
        }
        if let Some(ref mut ai) = autoinc {
            ai.flush(tx, &target.schema.name)?;
        }
        Ok((row_count, last_inserted_rowid))
    })();
    match res {
        Ok(out) => {
            if owns_stmt_undo {
                tx.commit_statement_undo();
            }
            Ok(out)
        }
        Err(err) => {
            ops.clear();
            if owns_stmt_undo {
                tx.rollback_statement_undo();
            }
            Err(err)
        }
    }
}

fn is_ignorable_constraint_err(err: &EngineError) -> bool {
    matches!(
        err,
        EngineError::Constraint { kind, .. }
            if !matches!(
                kind,
                super::ConstraintKind::ForeignKey | super::ConstraintKind::Datatype
            )
    ) || matches!(
        err,
        EngineError::Schema(SchemaError::NotNullViolation { .. })
    ) || is_unique_btree_err(err)
}

fn is_unique_btree_err(err: &EngineError) -> bool {
    matches!(
        err,
        EngineError::Transaction(crate::TransactionError::Pager(crate::PagerError::Btree(
            sqlite_types::BtreeError::UniqueConstraintFailed
        )))
    )
}

pub(super) fn map_unique_btree_err(err: EngineError) -> EngineError {
    if is_unique_btree_err(&err) {
        EngineError::Constraint {
            kind: super::ConstraintKind::Unique,
            message: "UNIQUE constraint failed".to_owned(),
        }
    } else {
        err
    }
}

fn substitute_not_null_defaults(
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    row: &mut [Value],
) -> Result<(), EngineError> {
    for (idx, col) in schema.columns.iter().enumerate() {
        if Some(idx) != rowid_alias_idx
            && col.not_null
            && matches!(row[idx], Value::Null)
            && col.default_sql.is_some()
        {
            row[idx] = insert_default(col)?;
        }
    }
    Ok(())
}

pub(super) fn eval_returning_row(
    returning: &[ProjectedColumn],
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    rowid: i64,
    row: &[Value],
    params: &[Value],
) -> Result<Vec<Value>, EngineError> {
    let mut eval_cols = schema.columns.clone();
    let mut eval_row = row.to_vec();
    if let Some(alias_idx) = rowid_alias_idx
        && alias_idx < eval_row.len()
        && matches!(eval_row[alias_idx], Value::Null)
    {
        eval_row[alias_idx] = Value::Integer(rowid);
    }
    for rname in ["rowid", "_rowid_", "oid"] {
        if schema.column_index(rname).is_none() {
            eval_cols.push(ColumnSchema {
                name: rname.to_owned(),
                data_type: "INTEGER".to_owned(),
                affinity: Affinity::Integer,
                collation: Collation::Binary,
                primary_key: false,
                pk_ordinal: 0,
                is_rowid_alias: false,
                not_null: false,
                unique: false,
                default_value: Value::Null,
                default_expr: None,
                default_sql: None,
                generated: None,
            });
            eval_row.push(Value::Integer(rowid));
        }
    }
    let mut out = Vec::with_capacity(returning.len());
    for proj in returning {
        out.push(eval_expr_with_params(
            &proj.expr,
            &eval_cols,
            &eval_row,
            &[],
            params,
        )?);
    }
    Ok(out)
}

fn without_rowid_row_exists<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    schema: &TableSchema,
    row: &[Value],
) -> Result<Option<Vec<Value>>, EngineError> {
    let Some(layout) = schema.without_rowid_layout() else {
        return Ok(None);
    };
    let pk: Vec<Value> = layout
        .pk_col_indices
        .iter()
        .map(|&idx| row.get(idx).cloned().unwrap_or(Value::Null))
        .collect();
    if pk.iter().any(|v| matches!(v, Value::Null)) {
        return Ok(None);
    }
    let specs = layout.index_specs();
    let mut matched = tx.seek_index_range(schema.root_page, &specs, &pk, None, None, false)?;
    Ok(matched.pop())
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn push_replace_conflict_deletes<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    schema: &TableSchema,
    indexes: &[IndexSchema],
    specs_by_index: &[Vec<IndexColumnSpec>],
    rowid_alias_idx: Option<usize>,
    candidate_rowid: i64,
    row: &[Value],
    skip_rowid: Option<i64>,
    skip_wr_old_row: Option<&[Value]>,
    ops: &mut Vec<BtreeMutation>,
) -> Result<Vec<(i64, Vec<Value>)>, EngineError> {
    if let Some(layout) = schema.without_rowid_layout() {
        let mut conflict_entries: Vec<Vec<Value>> = Vec::new();
        let mut deleted_rows: Vec<(i64, Vec<Value>)> = Vec::new();
        let skip_pk: Option<Vec<Value>> = skip_wr_old_row.map(|old_r| {
            layout
                .pk_col_indices
                .iter()
                .map(|&idx| old_r.get(idx).cloned().unwrap_or(Value::Null))
                .collect()
        });
        let same_wr_pk = |entry: &[Value]| -> bool {
            let Some(ref spk) = skip_pk else {
                return false;
            };
            layout
                .pk_col_indices
                .iter()
                .enumerate()
                .all(|(i, &col_idx)| {
                    layout.table_to_record_slot[col_idx]
                        .and_then(|slot| entry.get(slot))
                        .is_some_and(|v| values_structurally_equal(v, &spk[i]))
                })
        };
        if let Some(existing_entry) = without_rowid_row_exists(tx, schema, row)?
            && !same_wr_pk(&existing_entry)
        {
            conflict_entries.push(existing_entry);
        }
        for (idx_i, index) in indexes.iter().enumerate() {
            if !index.unique {
                continue;
            }
            let entry = build_index_entry_for_row(index, schema, row, None, 0)?;
            let key_prefix = &entry[..index.columns.len()];
            if key_prefix.iter().any(|v| matches!(v, Value::Null)) {
                continue;
            }
            let matched = tx.seek_index_range(
                index.root_page,
                &specs_by_index[idx_i],
                key_prefix,
                None,
                None,
                false,
            )?;
            for idx_entry in matched {
                let pk = crate::schema::without_rowid::extract_pk_from_secondary_index_entry(
                    schema, index, &idx_entry,
                )?;
                let specs = layout.index_specs();
                for row_entry in
                    tx.seek_index_range(schema.root_page, &specs, &pk, None, None, false)?
                {
                    if !same_wr_pk(&row_entry) && !conflict_entries.contains(&row_entry) {
                        conflict_entries.push(row_entry);
                    }
                }
            }
        }
        let wr_specs = layout.index_specs();
        for raw_entry in conflict_entries {
            let full_existing =
                crate::schema::without_rowid::decode_without_rowid_record(schema, &raw_entry)?;
            ops.push(BtreeMutation::IndexDelete {
                root_page: schema.root_page,
                specs: wr_specs.clone(),
                entry: raw_entry,
            });
            for (idx_i, index) in indexes.iter().enumerate() {
                if !row_matches_partial_index(index, schema, None, 0, &full_existing)? {
                    continue;
                }
                ops.push(BtreeMutation::IndexDelete {
                    root_page: index.root_page,
                    specs: specs_by_index[idx_i].clone(),
                    entry: build_index_entry_for_row(index, schema, &full_existing, None, 0)?,
                });
            }
            deleted_rows.push((0_i64, full_existing));
        }
        return Ok(deleted_rows);
    }
    let mut conflict_rids: Vec<i64> = Vec::new();
    let mut deleted_rows: Vec<(i64, Vec<Value>)> = Vec::new();
    if skip_rowid != Some(candidate_rowid)
        && tx
            .lookup_table_row(schema.root_page, candidate_rowid)?
            .is_some()
    {
        conflict_rids.push(candidate_rowid);
    }
    for (idx_i, index) in indexes.iter().enumerate() {
        if !index.unique {
            continue;
        }
        let entry =
            build_index_entry_for_row(index, schema, row, rowid_alias_idx, candidate_rowid)?;
        let key_prefix = &entry[..index.columns.len()];
        if key_prefix.iter().any(|v| matches!(v, Value::Null)) {
            continue;
        }
        for rid in tx.seek_index_eq(index.root_page, &specs_by_index[idx_i], key_prefix)? {
            if skip_rowid != Some(rid) && !conflict_rids.contains(&rid) {
                conflict_rids.push(rid);
            }
        }
    }
    for rid in conflict_rids {
        let Some(cell) = tx.lookup_table_row(schema.root_page, rid)? else {
            continue;
        };
        let full_existing = super::materialize_row_owned(schema, cell);
        ops.push(BtreeMutation::TableDelete {
            root_page: schema.root_page,
            rowid: rid,
        });
        for (idx_i, index) in indexes.iter().enumerate() {
            if !row_matches_partial_index(index, schema, rowid_alias_idx, rid, &full_existing)? {
                continue;
            }
            ops.push(BtreeMutation::IndexDelete {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                entry: build_index_entry_for_row(
                    index,
                    schema,
                    &full_existing,
                    rowid_alias_idx,
                    rid,
                )?,
            });
        }
        deleted_rows.push((rid, full_existing));
    }
    Ok(deleted_rows)
}

#[allow(clippy::too_many_lines)]
pub(super) fn execute_insert_with_ops<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &super::Catalog,
    foreign_keys_enabled: bool,
    plan: &PhysicalInsertPlan,
    ops: &mut Vec<BtreeMutation>,
    params: &[Value],
    last_rowid_out: &mut Option<i64>,
) -> Result<(usize, Option<i64>, Option<QueryResult>), EngineError> {
    let schema = &plan.target.schema;
    if foreign_keys_enabled && !schema.foreign_keys.is_empty() {
        super::fk::validate_child_fk_parents(catalog, schema)?;
    }
    if plan.on_conflict.is_empty()
        && plan.conflict_action == ConflictAction::Abort
        && plan.returning.is_empty()
        && (!foreign_keys_enabled || schema.foreign_keys.is_empty())
        && !catalog.has_triggers_on_table(&schema.name)
    {
        match &plan.source {
            PhysicalInsertSource::Values(rows) => {
                let (n, rid) = execute_insert_rows(
                    tx,
                    &plan.target,
                    rows.len(),
                    ops,
                    Some(last_rowid_out),
                    |row_idx| coerce_values_row(schema, &rows[row_idx], params),
                )?;
                return Ok((n, rid, None));
            }
            PhysicalInsertSource::Select(sel_op) if !plan.source_overlaps_target => {
                let (n, rid) =
                    execute_insert_select_streaming(tx, &plan.target, sel_op, ops, params)?;
                return Ok((n, rid, None));
            }
            PhysicalInsertSource::Select(sel_op) => {
                let query_res = {
                    let mut reader = &*tx;
                    let (q, _) = run_query_with_metrics(sel_op, &mut reader, params)?;
                    q
                };
                let mut iter = query_res.rows.into_iter();
                let (n, rid) = execute_insert_rows(
                    tx,
                    &plan.target,
                    iter.len(),
                    ops,
                    Some(last_rowid_out),
                    |_| {
                        let src_row = iter.next().ok_or_else(|| {
                            EngineError::Execution("missing source row".to_owned())
                        })?;
                        coerce_select_row(&plan.target, src_row)
                    },
                )?;
                return Ok((n, rid, None));
            }
        }
    }

    let materialized_rows: Vec<Vec<Value>> = match &plan.source {
        PhysicalInsertSource::Values(rows) => {
            let mut out = Vec::with_capacity(rows.len());
            for row_exprs in rows {
                match coerce_values_row(schema, row_exprs, params) {
                    Ok(row) => out.push(row),
                    Err(err)
                        if plan.conflict_action == ConflictAction::Ignore
                            && is_ignorable_constraint_err(&err) => {}
                    Err(err) => return Err(err),
                }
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
                match coerce_select_row(&plan.target, src_row) {
                    Ok(row) => out.push(row),
                    Err(err)
                        if plan.conflict_action == ConflictAction::Ignore
                            && is_ignorable_constraint_err(&err) => {}
                    Err(err) => return Err(err),
                }
            }
            out
        }
    };

    if plan.on_conflict.is_empty() {
        execute_insert_rows_with_policy(
            tx,
            catalog,
            foreign_keys_enabled,
            plan,
            materialized_rows,
            ops,
            params,
            last_rowid_out,
        )
    } else {
        let highest_before = if schema.without_rowid {
            None
        } else {
            tx.max_table_rowid(schema.root_page)?
        };
        let mut autoinc = AutoincState::prepare(tx, Some(catalog), schema, highest_before)?;
        let res = execute_upsert_rows(
            tx,
            catalog,
            foreign_keys_enabled,
            plan,
            materialized_rows,
            ops,
            params,
        )?;
        if let Some(ref mut ai) = autoinc
            && res.0 > 0
        {
            if let Some(rid) = res.1 {
                ai.record_rowid(rid);
            }
            if let Some(max_rid) = tx.max_table_rowid(schema.root_page)? {
                ai.record_rowid(max_rid);
            }
            ai.flush(tx, &schema.name)?;
        }
        Ok(res)
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn execute_insert_rows_with_policy<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &super::Catalog,
    foreign_keys_enabled: bool,
    plan: &PhysicalInsertPlan,
    rows: Vec<Vec<Value>>,
    ops: &mut Vec<BtreeMutation>,
    params: &[Value],
    last_rowid_out: &mut Option<i64>,
) -> Result<(usize, Option<i64>, Option<QueryResult>), EngineError> {
    let target = &plan.target;
    let schema = &target.schema;
    let indexes: Vec<IndexSchema> = target.indexes.iter().map(|i| i.schema.clone()).collect();
    let specs_by_index: Vec<Vec<IndexColumnSpec>> =
        target.indexes.iter().map(|i| i.specs.clone()).collect();

    let has_triggers = catalog.has_triggers_on_table(&schema.name);

    // Fast batched path for Abort/Rollback with RETURNING (atomic single batch).
    if !has_triggers
        && matches!(
            plan.conflict_action,
            ConflictAction::Abort | ConflictAction::Rollback
        )
    {
        ops.clear();
        let row_count = rows.len();
        let highest_existing = if schema.without_rowid {
            None
        } else {
            tx.max_table_rowid(schema.root_page)?
        };
        let mut autoinc = AutoincState::prepare(tx, Some(catalog), schema, highest_existing)?;
        let mut next_auto_rowid = if let Some(ref ai) = autoinc {
            ai.next_auto_rowid()
        } else {
            highest_existing.unwrap_or(0).checked_add(1)
        };
        let mut batch_rowids =
            (!schema.without_rowid && row_count > 1).then(|| HashSet::with_capacity(row_count));
        let mut fallback_rng_state =
            if !schema.without_rowid && next_auto_rowid.is_none() && autoinc.is_none() {
                tx.next_fallback_rowid_seed(schema.root_page)
            } else {
                0
            };
        let mut last_inserted_rowid = None;
        let mut ret_rows = (!plan.returning.is_empty()).then(|| Vec::with_capacity(row_count));
        let check_fk = foreign_keys_enabled && !schema.foreign_keys.is_empty();
        let mut fk_rows = check_fk.then(|| Vec::with_capacity(row_count));
        let use_per_row_abort =
            !schema.without_rowid && row_count > 1 && !target.indexes.is_empty();
        let mut row_op_ranges = use_per_row_abort.then(|| Vec::with_capacity(row_count));
        for mut coerced in rows {
            let rowid = if schema.without_rowid {
                0
            } else {
                if next_auto_rowid.is_none() && fallback_rng_state == 0 {
                    fallback_rng_state = tx.next_fallback_rowid_seed(schema.root_page);
                }
                let (rowid, checked_non_duplicate) = resolve_insert_rowid(
                    schema,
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
                        Ok(tx.lookup_table_row(schema.root_page, candidate)?.is_some())
                    },
                )?;
                if let Some(ref mut seen) = batch_rowids
                    && !seen.insert(rowid)
                {
                    return Err(EngineError::Constraint {
                        kind: super::ConstraintKind::PrimaryKey,
                        message: format!(
                            "UNIQUE constraint failed: duplicate primary key rowid {rowid}"
                        ),
                    });
                }
                if !checked_non_duplicate
                    && highest_existing.is_some_and(|m| rowid <= m)
                    && tx.lookup_table_row(schema.root_page, rowid)?.is_some()
                {
                    return Err(EngineError::Constraint {
                        kind: super::ConstraintKind::PrimaryKey,
                        message: format!(
                            "UNIQUE constraint failed: duplicate primary key rowid {rowid}"
                        ),
                    });
                }
                rowid
            };
            finalize_and_validate_insert_row(schema, target.rowid_alias_idx, rowid, &mut coerced)?;
            if let Some(ref mut rr) = ret_rows {
                rr.push(eval_returning_row(
                    &plan.returning,
                    schema,
                    target.rowid_alias_idx,
                    rowid,
                    &coerced,
                    params,
                )?);
            }
            if let Some(ref mut fk_list) = fk_rows {
                fk_list.push((rowid, coerced.clone()));
            }
            if !schema.without_rowid {
                last_inserted_rowid = Some(rowid);
                if let Some(ref mut ai) = autoinc {
                    ai.record_rowid(rowid);
                }
            }
            let op_start = ops.len();
            push_insert_row_ops(target, rowid, coerced, ops)?;
            if let Some(ref mut ranges) = row_op_ranges {
                ranges.push((rowid, op_start, ops.len()));
            }
        }
        let use_stmt_undo = (check_fk || use_per_row_abort) && !tx.is_statement_undo_active();
        if use_stmt_undo {
            tx.begin_statement_undo()?;
        }
        let batch_res = (|| -> Result<(), EngineError> {
            if let Some(ref ranges) = row_op_ranges {
                for &(rowid, start, end) in ranges {
                    tx.execute_mutations(&ops[start..end])
                        .map_err(|err| map_unique_btree_err(err.into()))?;
                    if !schema.without_rowid {
                        *last_rowid_out = Some(rowid);
                    }
                }
            } else {
                tx.execute_mutations(ops)
                    .map_err(|err| map_unique_btree_err(err.into()))?;
            }
            if let Some(ref fk_list) = fk_rows {
                for (rowid, row) in fk_list {
                    super::fk::check_child_fks_for_row(tx, catalog, schema, *rowid, row, false)?;
                }
            }
            Ok(())
        })();
        ops.clear();
        if use_stmt_undo {
            match batch_res {
                Ok(()) => tx.commit_statement_undo(),
                Err(err) => {
                    tx.rollback_statement_undo();
                    return Err(err);
                }
            }
        } else {
            batch_res?;
        }
        if let Some(ref mut ai) = autoinc {
            ai.flush(tx, &schema.name)?;
        }
        let ret = ret_rows.map(|rows| QueryResult {
            columns: plan.returning.iter().map(|p| p.name.clone()).collect(),
            rows,
        });
        return Ok((row_count, last_inserted_rowid, ret));
    }

    // Per-row path for Ignore / Replace / Fail.
    let use_stmt_undo =
        plan.conflict_action != ConflictAction::Fail && !tx.is_statement_undo_active();
    if use_stmt_undo {
        tx.begin_statement_undo()?;
    }
    let res = (|| -> Result<(usize, Option<i64>, Option<QueryResult>), EngineError> {
        let highest_init = if schema.without_rowid {
            None
        } else {
            tx.max_table_rowid(schema.root_page)?
        };
        let mut autoinc = AutoincState::prepare(tx, Some(catalog), schema, highest_init)?;
        let mut changed = 0usize;
        let mut last_inserted_rowid = None;
        let mut fallback_rng_state = 0u64;
        let mut ret_rows = (!plan.returning.is_empty()).then(|| Vec::with_capacity(rows.len()));
        let mut deferred_fk = Vec::new();
        let mut visited_deletes = HashSet::new();

        for mut coerced in rows {
            if has_triggers {
                let before_rowid = target
                    .rowid_alias_idx
                    .and_then(|idx| match coerced.get(idx) {
                        Some(Value::Integer(id)) => Some(*id),
                        _ => None,
                    })
                    .unwrap_or(-1);
                let outcome = super::trigger::fire_triggers(
                    tx,
                    catalog,
                    foreign_keys_enabled,
                    schema,
                    crate::sql::TriggerTiming::Before,
                    super::trigger::TriggerFireEvent::Insert,
                    None,
                    Some((before_rowid, &coerced)),
                )?;
                if outcome == super::trigger::TriggerOutcome::IgnoreRow {
                    continue;
                }
            }
            if plan.conflict_action == ConflictAction::Replace {
                substitute_not_null_defaults(schema, target.rowid_alias_idx, &mut coerced)?;
            }
            let rowid = if schema.without_rowid {
                if let Err(err) =
                    finalize_generated_for_row(schema, target.rowid_alias_idx, 0, &mut coerced)
                {
                    if plan.conflict_action == ConflictAction::Ignore
                        && is_ignorable_constraint_err(&err)
                    {
                        continue;
                    }
                    return Err(err);
                }
                if plan.conflict_action == ConflictAction::Ignore
                    && without_rowid_row_exists(tx, schema, &coerced)?.is_some()
                {
                    continue;
                }
                0
            } else {
                let highest_existing = tx.max_table_rowid(schema.root_page)?;
                let mut next_auto_rowid = if let Some(ref ai) = autoinc {
                    highest_existing.unwrap_or(0).max(ai.max_seq).checked_add(1)
                } else {
                    highest_existing.unwrap_or(0).checked_add(1)
                };
                if next_auto_rowid.is_none() && fallback_rng_state == 0 && autoinc.is_none() {
                    fallback_rng_state = tx.next_fallback_rowid_seed(schema.root_page);
                }
                let (rowid, _) = match resolve_insert_rowid(
                    schema,
                    target.rowid_alias_idx,
                    &mut coerced,
                    &mut next_auto_rowid,
                    &mut fallback_rng_state,
                    |candidate| Ok(tx.lookup_table_row(schema.root_page, candidate)?.is_some()),
                ) {
                    Ok(pair) => pair,
                    Err(err)
                        if plan.conflict_action == ConflictAction::Ignore
                            && is_ignorable_constraint_err(&err) =>
                    {
                        continue;
                    }
                    Err(err) => return Err(err),
                };

                if let Err(err) =
                    finalize_generated_for_row(schema, target.rowid_alias_idx, rowid, &mut coerced)
                {
                    if plan.conflict_action == ConflictAction::Ignore
                        && is_ignorable_constraint_err(&err)
                    {
                        continue;
                    }
                    return Err(err);
                }

                if plan.conflict_action != ConflictAction::Replace
                    && highest_existing.is_some_and(|m| rowid <= m)
                    && tx.lookup_table_row(schema.root_page, rowid)?.is_some()
                {
                    if plan.conflict_action == ConflictAction::Ignore {
                        continue;
                    }
                    return Err(EngineError::Constraint {
                        kind: super::ConstraintKind::PrimaryKey,
                        message: format!(
                            "UNIQUE constraint failed: duplicate primary key rowid {rowid}"
                        ),
                    });
                }
                rowid
            };

            if let Err(err) =
                validate_insert_row_constraints(schema, target.rowid_alias_idx, rowid, &coerced)
            {
                if plan.conflict_action == ConflictAction::Ignore
                    && is_ignorable_constraint_err(&err)
                {
                    continue;
                }
                return Err(err);
            }

            if foreign_keys_enabled
                && !schema.foreign_keys.is_empty()
                && let Err(err) =
                    super::fk::check_child_fks_for_row(tx, catalog, schema, rowid, &coerced, true)
            {
                if plan.conflict_action == ConflictAction::Ignore
                    && is_ignorable_constraint_err(&err)
                {
                    continue;
                }
                return Err(err);
            }

            ops.clear();
            let replaced_rows = if plan.conflict_action == ConflictAction::Replace {
                push_replace_conflict_deletes(
                    tx,
                    schema,
                    &indexes,
                    &specs_by_index,
                    target.rowid_alias_idx,
                    rowid,
                    &coerced,
                    None,
                    None,
                    ops,
                )?
            } else {
                Vec::new()
            };
            let ret_row = if plan.returning.is_empty() {
                None
            } else {
                Some(eval_returning_row(
                    &plan.returning,
                    schema,
                    target.rowid_alias_idx,
                    rowid,
                    &coerced,
                    params,
                )?)
            };
            let after_row_opt = has_triggers.then(|| {
                let mut r = coerced.clone();
                if let Some(alias_idx) = target.rowid_alias_idx
                    && alias_idx < r.len()
                {
                    r[alias_idx] = Value::Integer(rowid);
                }
                r
            });
            push_insert_row_ops(target, rowid, coerced, ops)?;
            match tx.mutate_rows(ops, Some(crate::UpdateAction::Insert)) {
                Ok(()) => {
                    ops.clear();
                    if has_triggers
                        && plan.conflict_action == ConflictAction::Replace
                        && !replaced_rows.is_empty()
                        && super::trigger::recursive_triggers_enabled()
                    {
                        for (del_rid, del_row) in &replaced_rows {
                            let _ = super::trigger::fire_triggers(
                                tx,
                                catalog,
                                foreign_keys_enabled,
                                schema,
                                crate::sql::TriggerTiming::Before,
                                super::trigger::TriggerFireEvent::Delete,
                                Some((*del_rid, del_row)),
                                None,
                            )?;
                            let _ = super::trigger::fire_triggers(
                                tx,
                                catalog,
                                foreign_keys_enabled,
                                schema,
                                crate::sql::TriggerTiming::After,
                                super::trigger::TriggerFireEvent::Delete,
                                Some((*del_rid, del_row)),
                                None,
                            )?;
                        }
                    }
                    if foreign_keys_enabled && !replaced_rows.is_empty() {
                        super::fk::enforce_parent_deletes(
                            tx,
                            catalog,
                            schema,
                            &replaced_rows,
                            &mut deferred_fk,
                            &mut visited_deletes,
                        )?;
                    }
                    if let Some(ref after_row) = after_row_opt {
                        let _ = super::trigger::fire_triggers(
                            tx,
                            catalog,
                            foreign_keys_enabled,
                            schema,
                            crate::sql::TriggerTiming::After,
                            super::trigger::TriggerFireEvent::Insert,
                            None,
                            Some((rowid, after_row)),
                        )?;
                    }
                    changed += 1;
                    if !schema.without_rowid {
                        last_inserted_rowid = Some(rowid);
                        *last_rowid_out = Some(rowid);
                        if let Some(ref mut ai) = autoinc {
                            ai.record_rowid(rowid);
                        }
                    }
                    if let (Some(rr), Some(row)) = (&mut ret_rows, ret_row) {
                        rr.push(row);
                    }
                }
                Err(err) => {
                    ops.clear();
                    let mapped = map_unique_btree_err(err.into());
                    if plan.conflict_action == ConflictAction::Ignore
                        && is_ignorable_constraint_err(&mapped)
                    {
                        continue;
                    }
                    return Err(mapped);
                }
            }
        }
        if foreign_keys_enabled && !deferred_fk.is_empty() {
            super::fk::verify_deferred_parent_checks(tx, catalog, &deferred_fk)?;
        }
        if let Some(ref mut ai) = autoinc {
            ai.flush(tx, &schema.name)?;
        }
        let ret = ret_rows.map(|rows| QueryResult {
            columns: plan.returning.iter().map(|p| p.name.clone()).collect(),
            rows,
        });
        Ok((changed, last_inserted_rowid, ret))
    })();

    if use_stmt_undo {
        match res {
            Ok(out) => {
                tx.commit_statement_undo();
                Ok(out)
            }
            Err(err) => {
                if super::trigger::is_raise_fail() {
                    tx.commit_statement_undo();
                } else {
                    tx.rollback_statement_undo();
                }
                Err(err)
            }
        }
    } else {
        res
    }
}

pub(super) fn execute_insert_direct<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    target: &ResolvedInsertTarget,
    rows: &[Vec<Expr>],
    ops: &mut Vec<BtreeMutation>,
    last_rowid_out: Option<&mut Option<i64>>,
) -> Result<(usize, Option<i64>), EngineError> {
    let schema = &target.schema;
    execute_insert_rows(tx, target, rows.len(), ops, last_rowid_out, |row_idx| {
        let row_exprs = &rows[row_idx];
        let mut coerced = insert_defaults(target)?;
        let mut explicit_rowid: Option<Value> = None;
        for (&col_idx, expr) in target.column_mapping.iter().zip(row_exprs) {
            let raw_val = eval_expr_with_params(expr, &schema.columns, &[], &[], &[])?;
            if col_idx == usize::MAX {
                explicit_rowid = Some(apply_value_affinity(Affinity::Integer, raw_val));
            } else {
                coerced[col_idx] = coerce_column_value(schema, col_idx, raw_val)?;
            }
        }
        if let Some(rid_val) = explicit_rowid {
            coerced.push(rid_val);
        }
        Ok(coerced)
    })
}

#[allow(clippy::too_many_lines)]
pub(super) fn execute_insert_rows<S, J, F>(
    tx: &mut WriteTransaction<'_, S, J>,
    target: &ResolvedInsertTarget,
    row_count: usize,
    ops: &mut Vec<BtreeMutation>,
    mut last_rowid_out: Option<&mut Option<i64>>,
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

    let highest_existing = if target.schema.without_rowid {
        None
    } else {
        tx.max_table_rowid(target.schema.root_page)?
    };
    #[cfg(feature = "write-profile")]
    let stage_start = std::time::Instant::now();
    let mut autoinc = AutoincState::prepare(tx, None, &target.schema, highest_existing)?;
    let mut next_auto_rowid = if let Some(ref ai) = autoinc {
        ai.next_auto_rowid()
    } else {
        highest_existing.unwrap_or(0).checked_add(1)
    };
    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::with_write_profile_mut(|p| {
        p.autoinc_ns += stage_start.elapsed().as_nanos();
    });
    let mut batch_rowids = if !target.schema.without_rowid && row_count > 1 {
        Some(HashSet::with_capacity(row_count))
    } else {
        None
    };
    let mut fallback_rng_state =
        if !target.schema.without_rowid && next_auto_rowid.is_none() && autoinc.is_none() {
            tx.next_fallback_rowid_seed(target.schema.root_page)
        } else {
            0
        };
    let mut last_inserted_rowid = None;
    let use_per_row_abort = !target.schema.without_rowid
        && last_rowid_out.is_some()
        && row_count > 1
        && !target.indexes.is_empty();
    let mut row_op_ranges = use_per_row_abort.then(|| Vec::with_capacity(row_count));

    for row_idx in 0..row_count {
        #[cfg(feature = "write-profile")]
        let stage_start = std::time::Instant::now();
        let mut coerced = eval_row(row_idx)?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.values_ns += stage_start.elapsed().as_nanos();
        });
        let rowid = if target.schema.without_rowid {
            0
        } else {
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
                    message: format!(
                        "UNIQUE constraint failed: duplicate primary key rowid {rowid}"
                    ),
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
                    message: format!(
                        "UNIQUE constraint failed: duplicate primary key rowid {rowid}"
                    ),
                });
            }
            rowid
        };

        #[cfg(feature = "write-profile")]
        let stage_start = std::time::Instant::now();
        finalize_and_validate_insert_row(
            &target.schema,
            target.rowid_alias_idx,
            rowid,
            &mut coerced,
        )?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.constraints_ns += stage_start.elapsed().as_nanos();
        });
        if !target.schema.without_rowid {
            last_inserted_rowid = Some(rowid);
            if let Some(ref mut ai) = autoinc {
                ai.record_rowid(rowid);
            }
        }
        let op_start = ops.len();
        #[cfg(feature = "write-profile")]
        let stage_start = std::time::Instant::now();
        push_insert_row_ops(target, rowid, coerced, ops)?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.mutations_ns += stage_start.elapsed().as_nanos();
        });
        if let Some(ref mut ranges) = row_op_ranges {
            ranges.push((rowid, op_start, ops.len()));
        }
    }

    #[cfg(feature = "write-profile")]
    {
        let prep_ns = prep_started.elapsed().as_nanos();
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.row_prep_ns += prep_ns;
        });
    }
    if let Some(ref ranges) = row_op_ranges
        && !tx.is_statement_undo_active()
    {
        tx.begin_statement_undo()?;
        let res = (|| -> Result<(), EngineError> {
            for &(rowid, start, end) in ranges {
                tx.execute_mutations(&ops[start..end])?;
                if !target.schema.without_rowid
                    && let Some(ref mut out) = last_rowid_out
                {
                    **out = Some(rowid);
                }
            }
            Ok(())
        })();
        ops.clear();
        match res {
            Ok(()) => tx.commit_statement_undo(),
            Err(err) => {
                tx.rollback_statement_undo();
                return Err(err);
            }
        }
    } else {
        tx.execute_mutations(ops)?;
        ops.clear();
        if !target.schema.without_rowid
            && let Some(rowid) = last_inserted_rowid
            && let Some(ref mut out) = last_rowid_out
        {
            **out = Some(rowid);
        }
    }
    if let Some(ref mut ai) = autoinc {
        ai.flush(tx, &target.schema.name)?;
    }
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
        let val = crate::execution::datetime::schema_eval(|| {
            eval_expr_with_params(expr, &schema.columns, eval_slice, &[], &[])
        })?;
        if !check_constraint_passes(val.as_ref()) {
            return Err(EngineError::Constraint {
                kind: super::ConstraintKind::Check,
                message: "CHECK constraint failed".to_owned(),
            });
        }
    }
    Ok(())
}

pub(super) fn row_matches_partial_index(
    index: &IndexSchema,
    schema: &TableSchema,
    rowid_alias_idx: Option<usize>,
    rowid: i64,
    row: &[Value],
) -> Result<bool, EngineError> {
    let Some(ref pred) = index.where_clause else {
        return Ok(true);
    };
    let full_row: Option<Vec<Value>>;
    let eval_slice = if let Some(alias_idx) = rowid_alias_idx {
        if row
            .get(alias_idx)
            .is_some_and(|v| matches!(v, Value::Integer(_)))
        {
            row
        } else {
            let mut owned = row.to_vec();
            if alias_idx < owned.len() {
                owned[alias_idx] = Value::Integer(rowid);
            }
            full_row = Some(owned);
            full_row.as_deref().expect("just set")
        }
    } else {
        row
    };
    let val = crate::execution::datetime::schema_eval(|| {
        eval_expr_with_params(pred, &schema.columns, eval_slice, &[], &[])
    })?;
    Ok(super::is_truthy(&val))
}

#[allow(clippy::too_many_lines)]
pub(super) fn push_insert_row_ops(
    target: &ResolvedInsertTarget,
    rowid: i64,
    coerced: Vec<Value>,
    ops: &mut Vec<BtreeMutation>,
) -> Result<(), EngineError> {
    if let Some(layout) = target.schema.without_rowid_layout() {
        let wr_entry =
            crate::schema::without_rowid::encode_without_rowid_record(&target.schema, &coerced)?;
        ops.push(BtreeMutation::IndexInsert {
            root_page: target.schema.root_page,
            specs: layout.index_specs(),
            unique: true,
            entry: wr_entry,
        });
        for index in &target.indexes {
            if !row_matches_partial_index(&index.schema, &target.schema, None, 0, &coerced)? {
                continue;
            }
            ops.push(BtreeMutation::IndexInsert {
                root_page: index.schema.root_page,
                specs: index.specs.clone(),
                unique: index.schema.unique,
                entry: build_index_entry_for_row(&index.schema, &target.schema, &coerced, None, 0)?,
            });
        }
        return Ok(());
    }
    if target.indexes.is_empty() {
        let table_values = if target.schema.has_virtual_columns() {
            strip_virtual_columns(&target.schema, &coerced)
        } else {
            coerced
        };
        ops.push(BtreeMutation::TableInsert {
            root_page: target.schema.root_page,
            rowid,
            values: table_values,
        });
        return Ok(());
    }
    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::with_write_profile_mut(|p| {
        p.row_buffers += 2 * target.indexes.len() as u64;
    });
    let table_op_idx = ops.len();
    ops.push(BtreeMutation::TableInsert {
        root_page: target.schema.root_page,
        rowid,
        values: Vec::new(),
    });
    for index in &target.indexes {
        if !row_matches_partial_index(
            &index.schema,
            &target.schema,
            target.rowid_alias_idx,
            rowid,
            &coerced,
        )? {
            continue;
        }
        ops.push(BtreeMutation::IndexInsert {
            root_page: index.schema.root_page,
            specs: index.specs.clone(),
            unique: index.schema.unique,
            entry: build_index_entry_for_row(
                &index.schema,
                &target.schema,
                &coerced,
                target.rowid_alias_idx,
                rowid,
            )?,
        });
    }
    let table_values = if target.schema.has_virtual_columns() {
        strip_virtual_columns(&target.schema, &coerced)
    } else {
        coerced
    };
    if let BtreeMutation::TableInsert { values, .. } = &mut ops[table_op_idx] {
        *values = table_values;
    }
    Ok(())
}

pub(super) fn build_index_entry_for_row(
    index: &IndexSchema,
    schema: &TableSchema,
    table_values: &[Value],
    rowid_alias_idx: Option<usize>,
    rowid: i64,
) -> Result<Vec<Value>, EngineError> {
    let mut entry = Vec::with_capacity(index.columns.len() + 1);
    let mut full_row_storage: Option<Vec<Value>> = None;
    for col in &index.columns {
        if let Some(col_idx) = col.column_index {
            if Some(col_idx) == rowid_alias_idx {
                entry.push(Value::Integer(rowid));
            } else {
                entry.push(table_values.get(col_idx).cloned().unwrap_or(Value::Null));
            }
        } else if let Some(ref expr) = col.expr {
            let eval_slice: &[Value] = if let Some(alias_idx) = rowid_alias_idx
                && !matches!(table_values.get(alias_idx), Some(Value::Integer(_)))
            {
                let buf = full_row_storage.get_or_insert_with(|| {
                    let mut owned = table_values.to_vec();
                    owned[alias_idx] = Value::Integer(rowid);
                    owned
                });
                buf.as_slice()
            } else {
                table_values
            };
            entry.push(crate::execution::datetime::schema_eval(|| {
                eval_expr_with_params(expr, &schema.columns, eval_slice, &[], &[])
            })?);
        } else {
            entry.push(Value::Null);
        }
    }
    if schema.without_rowid {
        let plain_cols: Vec<Option<usize>> = index.columns.iter().map(|c| c.column_index).collect();
        let suffix =
            crate::schema::without_rowid::without_rowid_secondary_index_suffix(schema, &plain_cols);
        for pk_col in suffix {
            entry.push(table_values.get(pk_col).cloned().unwrap_or(Value::Null));
        }
    } else {
        entry.push(Value::Integer(rowid));
    }
    Ok(entry)
}

pub(super) struct PendingUpdate {
    pub(super) old_rowid: i64,
    pub(super) new_rowid: i64,
    pub(super) old_full_row: Vec<Value>,
    pub(super) new_full_row: Vec<Value>,
    pub(super) table_values: Vec<Value>,
}

type UpdateTargetRow = (i64, Vec<Value>, Option<Vec<Value>>);

#[allow(clippy::too_many_lines)]
fn collect_update_targets<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    plan: &UpdatePlan,
    access: &DmlAccessPlan,
    from_op: Option<&PhysicalOperator>,
    params: &[Value],
) -> Result<(Vec<BoundColumn>, Vec<UpdateTargetRow>), EngineError> {
    let target_qualifier = plan.alias.as_deref().unwrap_or(&plan.schema.name);
    let has_pseudo_rowid_filter = plan
        .filter
        .as_ref()
        .is_some_and(|pred| expr_references_pseudo_rowid(pred, &plan.schema));
    if let (Some(from_plan), Some(from_op)) = (&plan.from, from_op) {
        let from_res = {
            let mut reader = tx;
            let (q, _) = run_query_with_metrics(from_op, &mut reader, params)?;
            q
        };
        let target_rows = collect_dml_target_rows(tx, &plan.schema, None, access, params)?;
        let mut combined_columns =
            BoundColumn::from_table(&from_plan.target_qualifier, &plan.schema);
        combined_columns.extend(from_plan.from_columns.iter().cloned());
        if has_pseudo_rowid_filter {
            append_pseudo_rowid_bound_cols(
                &from_plan.target_qualifier,
                &plan.schema,
                &mut combined_columns,
            );
        }

        let phys_sqs = if !plan.subqueries.is_empty() && plan.filter.is_some() {
            PhysicalPlanner::compile_subqueries(plan.subqueries.clone(), &DatabaseStats::default())
        } else {
            Vec::new()
        };
        let mut sq_stats = ExecutionStats::default();
        let mut tx_ref: &WriteTransaction<'_, S, J> = tx;
        let mut sq_ctx = (!phys_sqs.is_empty()).then(|| super::reader::ExecutorSubqueryContext {
            reader: &mut tx_ref,
            params,
            stats: &mut sq_stats,
            cache: vec![None; phys_sqs.len()],
            subqueries: phys_sqs,
            ctes: Vec::new(),
        });

        let mut matched = Vec::with_capacity(target_rows.len());
        let mut scratch = Vec::with_capacity(combined_columns.len());
        for (old_rowid, old_row) in target_rows {
            crate::runtime::tick()?;
            let mut matched_combined: Option<Vec<Value>> = None;
            for from_row in &from_res.rows {
                crate::runtime::tick()?;
                scratch.clear();
                scratch.extend(old_row.iter().cloned());
                scratch.extend(from_row.iter().cloned());
                if has_pseudo_rowid_filter {
                    append_pseudo_rowid_values(&plan.schema, old_rowid, &mut scratch);
                }
                if let Some(ref pred) = plan.filter {
                    let cond = if let Some(ref mut ctx) = sq_ctx {
                        eval_bound_expr_with_sq(
                            pred,
                            &combined_columns,
                            &scratch,
                            &[],
                            &[],
                            params,
                            Some(SubqueryEnv {
                                driver: ctx,
                                outer: &[],
                            }),
                        )?
                    } else {
                        eval_bound_expr_with_params(
                            pred,
                            &combined_columns,
                            &scratch,
                            &[],
                            &[],
                            params,
                        )?
                    };
                    if !is_truthy(&cond) {
                        continue;
                    }
                }
                matched_combined = Some(scratch.clone());
            }
            if let Some(c_row) = matched_combined {
                matched.push((old_rowid, old_row, Some(c_row)));
            }
        }
        let mut out_columns = BoundColumn::from_table(&from_plan.target_qualifier, &plan.schema);
        out_columns.extend(from_plan.from_columns.iter().cloned());
        Ok((out_columns, matched))
    } else if !plan.subqueries.is_empty()
        && let Some(ref pred) = plan.filter
    {
        let all_rows = collect_dml_target_rows(tx, &plan.schema, None, access, params)?;
        let mut cols = BoundColumn::from_table(target_qualifier, &plan.schema);
        let mut eval_cols = cols.clone();
        if has_pseudo_rowid_filter {
            append_pseudo_rowid_bound_cols(target_qualifier, &plan.schema, &mut eval_cols);
        }
        let phys_sqs =
            PhysicalPlanner::compile_subqueries(plan.subqueries.clone(), &DatabaseStats::default());
        let mut sq_stats = ExecutionStats::default();
        let mut tx_ref: &WriteTransaction<'_, S, J> = tx;
        let mut sq_ctx = super::reader::ExecutorSubqueryContext {
            reader: &mut tx_ref,
            params,
            stats: &mut sq_stats,
            cache: vec![None; phys_sqs.len()],
            subqueries: phys_sqs,
            ctes: Vec::new(),
        };
        let mut matched = Vec::new();
        for (rid, row) in all_rows {
            crate::runtime::tick()?;
            let cond = if has_pseudo_rowid_filter {
                let mut eval_row = row.clone();
                append_pseudo_rowid_values(&plan.schema, rid, &mut eval_row);
                eval_bound_expr_with_sq(
                    pred,
                    &eval_cols,
                    &eval_row,
                    &[],
                    &[],
                    params,
                    Some(SubqueryEnv {
                        driver: &mut sq_ctx,
                        outer: &[],
                    }),
                )?
            } else {
                eval_bound_expr_with_sq(
                    pred,
                    &eval_cols,
                    &row,
                    &[],
                    &[],
                    params,
                    Some(SubqueryEnv {
                        driver: &mut sq_ctx,
                        outer: &[],
                    }),
                )?
            };
            if is_truthy(&cond) {
                matched.push((rid, row, None));
            }
        }
        cols.shrink_to_fit();
        Ok((cols, matched))
    } else {
        let target_rows =
            collect_dml_target_rows(tx, &plan.schema, plan.filter.as_ref(), access, params)?;
        let cols = BoundColumn::from_table(target_qualifier, &plan.schema);
        let rows = target_rows
            .into_iter()
            .map(|(rid, row)| (rid, row, None))
            .collect();
        Ok((cols, rows))
    }
}

#[allow(clippy::too_many_lines)]
pub(super) fn execute_update<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &super::Catalog,
    foreign_keys_enabled: bool,
    plan: &UpdatePlan,
    access: &DmlAccessPlan,
    from_op: Option<&PhysicalOperator>,
    params: &[Value],
) -> Result<(usize, Option<QueryResult>), EngineError> {
    #[cfg(feature = "write-profile")]
    let prep_started = std::time::Instant::now();
    let modified_cols: Vec<usize> = plan.assignments.iter().map(|(c, _)| *c).collect();
    if foreign_keys_enabled && !plan.schema.foreign_keys.is_empty() {
        super::fk::validate_child_fk_parents_cols(catalog, &plan.schema, Some(&modified_cols))?;
    }
    let (eval_columns, target_rows) = collect_update_targets(tx, plan, access, from_op, params)?;
    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::with_write_profile_mut(|p| {
        p.target_ns += prep_started.elapsed().as_nanos();
        p.target_count += target_rows.len() as u128;
    });
    let rowid_alias_idx = plan.schema.rowid_alias_index();
    let touches_rowid_alias = rowid_alias_idx.is_some_and(|alias| {
        plan.assignments
            .iter()
            .any(|(col_idx, _)| *col_idx == alias)
    });

    let has_triggers = catalog.has_triggers_on_table(&plan.schema.name);

    if !has_triggers
        && matches!(
            plan.conflict_action,
            ConflictAction::Abort | ConflictAction::Rollback
        )
        && (target_rows.len() <= 1
            || (!plan.schema.without_rowid
                && !touches_rowid_alias
                && !plan.indexes.iter().any(|idx| idx.unique)))
    {
        let mut staged = Vec::with_capacity(target_rows.len());
        let mut ret_rows =
            (!plan.returning.is_empty()).then(|| Vec::with_capacity(target_rows.len()));
        for (old_rowid, old_row, combined_row) in target_rows {
            crate::runtime::tick()?;
            let eval_row = combined_row.as_deref().unwrap_or(&old_row);
            let mut updated = old_row.clone();
            for (col_idx, expr) in &plan.assignments {
                let raw = if plan.subqueries.is_empty() {
                    eval_bound_expr_with_params(expr, &eval_columns, eval_row, &[], &[], params)?
                } else {
                    let phys_sqs = PhysicalPlanner::compile_subqueries(
                        plan.subqueries.clone(),
                        &DatabaseStats::default(),
                    );
                    let mut sq_stats = ExecutionStats::default();
                    let mut tx_ref: &WriteTransaction<'_, S, J> = tx;
                    let mut sq_ctx = super::reader::ExecutorSubqueryContext {
                        reader: &mut tx_ref,
                        params,
                        stats: &mut sq_stats,
                        cache: vec![None; phys_sqs.len()],
                        subqueries: phys_sqs,
                        ctes: Vec::new(),
                    };
                    eval_bound_expr_with_sq(
                        expr,
                        &eval_columns,
                        eval_row,
                        &[],
                        &[],
                        params,
                        Some(SubqueryEnv {
                            driver: &mut sq_ctx,
                            outer: &[],
                        }),
                    )?
                };
                updated[*col_idx] = coerce_column_value(&plan.schema, *col_idx, raw)?;
            }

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

            finalize_generated_for_row(&plan.schema, rowid_alias_idx, new_rowid, &mut updated)?;
            let mut new_full_row = updated.clone();
            if let Some(alias_idx) = rowid_alias_idx {
                new_full_row[alias_idx] = Value::Integer(new_rowid);
            }
            validate_not_null(&plan.schema, rowid_alias_idx, &updated)?;
            validate_check_constraints(&plan.schema, rowid_alias_idx, new_rowid, &updated)?;
            if let Some(ref mut rr) = ret_rows {
                rr.push(eval_returning_row(
                    &plan.returning,
                    &plan.schema,
                    rowid_alias_idx,
                    new_rowid,
                    &new_full_row,
                    params,
                )?);
            }
            staged.push(PendingUpdate {
                old_rowid,
                new_rowid,
                old_full_row: old_row,
                new_full_row,
                table_values: if plan.schema.has_virtual_columns() {
                    strip_virtual_columns(&plan.schema, &updated)
                } else {
                    updated
                },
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
        let fk_updates: Vec<(i64, Vec<Value>, i64, Vec<Value>)> = if foreign_keys_enabled {
            staged
                .iter()
                .map(|item| {
                    (
                        item.old_rowid,
                        item.old_full_row.clone(),
                        item.new_rowid,
                        item.new_full_row.clone(),
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.stage_ns += prep_started.elapsed().as_nanos();
        });
        let ops = build_update_ops(tx, plan, &mut staged, touches_rowid_alias)?;
        #[cfg(feature = "write-profile")]
        {
            let prep_ns = prep_started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.row_prep_ns += prep_ns;
            });
        }
        let owns_upd_fk_undo = foreign_keys_enabled && !tx.is_statement_undo_active();
        if owns_upd_fk_undo {
            tx.begin_statement_undo()?;
        }
        let upd_res = (|| -> Result<(), EngineError> {
            #[cfg(feature = "write-profile")]
            let mark = std::time::Instant::now();
            tx.mutate_rows(&ops, Some(crate::UpdateAction::Update))
                .map_err(|err| map_unique_btree_err(err.into()))?;
            #[cfg(feature = "write-profile")]
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.batch_ns += mark.elapsed().as_nanos();
            });

            if foreign_keys_enabled {
                if !plan.schema.foreign_keys.is_empty() {
                    for (_, _, new_rid, new_row) in &fk_updates {
                        super::fk::check_child_fks_for_row_cols(
                            tx,
                            catalog,
                            &plan.schema,
                            *new_rid,
                            new_row,
                            false,
                            Some(&modified_cols),
                        )?;
                    }
                }
                let mut deferred_fk = Vec::new();
                let mut visited_updates = HashSet::new();
                super::fk::enforce_parent_updates(
                    tx,
                    catalog,
                    &plan.schema,
                    &fk_updates,
                    &mut deferred_fk,
                    &mut visited_updates,
                )?;
                super::fk::verify_deferred_parent_checks(tx, catalog, &deferred_fk)?;
            }
            Ok(())
        })();
        if owns_upd_fk_undo {
            match upd_res {
                Ok(()) => tx.commit_statement_undo(),
                Err(err) => {
                    tx.rollback_statement_undo();
                    return Err(err);
                }
            }
        } else {
            upd_res?;
        }
        let ret = ret_rows.map(|rows| QueryResult {
            columns: plan.returning.iter().map(|p| p.name.clone()).collect(),
            rows,
        });
        return Ok((updated_count, ret));
    }

    // Per-row path for Ignore / Replace / Fail.
    let specs_by_index: Vec<Vec<IndexColumnSpec>> =
        plan.indexes.iter().map(IndexSchema::specs).collect();
    let use_stmt_undo =
        plan.conflict_action != ConflictAction::Fail && !tx.is_statement_undo_active();
    if use_stmt_undo {
        tx.begin_statement_undo()?;
    }
    let res = (|| -> Result<(usize, Option<QueryResult>), EngineError> {
        let mut updated_count = 0usize;
        let mut ret_rows =
            (!plan.returning.is_empty()).then(|| Vec::with_capacity(target_rows.len()));
        let mut deferred_fk = Vec::new();
        let mut visited_deletes = HashSet::new();
        let mut visited_updates = HashSet::new();
        for (old_rowid, old_row, combined_row) in target_rows {
            crate::runtime::tick()?;
            // In OR REPLACE / OR IGNORE / OR FAIL, verify the target row still exists (may have been
            // deleted by an earlier OR REPLACE iteration).
            if plan.schema.without_rowid {
                if without_rowid_row_exists(tx, &plan.schema, &old_row)?.is_none() {
                    continue;
                }
            } else if tx
                .lookup_table_row(plan.schema.root_page, old_rowid)?
                .is_none()
            {
                continue;
            }
            let eval_row = combined_row.as_deref().unwrap_or(&old_row);
            let mut updated = old_row.clone();
            let mut strict_err: Option<EngineError> = None;
            for (col_idx, expr) in &plan.assignments {
                let raw = if plan.subqueries.is_empty() {
                    eval_bound_expr_with_params(expr, &eval_columns, eval_row, &[], &[], params)?
                } else {
                    let phys_sqs = PhysicalPlanner::compile_subqueries(
                        plan.subqueries.clone(),
                        &DatabaseStats::default(),
                    );
                    let mut sq_stats = ExecutionStats::default();
                    let mut tx_ref: &WriteTransaction<'_, S, J> = tx;
                    let mut sq_ctx = super::reader::ExecutorSubqueryContext {
                        reader: &mut tx_ref,
                        params,
                        stats: &mut sq_stats,
                        cache: vec![None; phys_sqs.len()],
                        subqueries: phys_sqs,
                        ctes: Vec::new(),
                    };
                    eval_bound_expr_with_sq(
                        expr,
                        &eval_columns,
                        eval_row,
                        &[],
                        &[],
                        params,
                        Some(SubqueryEnv {
                            driver: &mut sq_ctx,
                            outer: &[],
                        }),
                    )?
                };
                match coerce_column_value(&plan.schema, *col_idx, raw) {
                    Ok(v) => updated[*col_idx] = v,
                    Err(err) => {
                        strict_err = Some(err);
                        break;
                    }
                }
            }
            if let Some(err) = strict_err {
                if plan.conflict_action == ConflictAction::Ignore
                    && is_ignorable_constraint_err(&err)
                {
                    continue;
                }
                return Err(err);
            }
            let before_new_rowid = rowid_alias_idx
                .and_then(|idx| match updated.get(idx) {
                    Some(Value::Integer(id)) => Some(*id),
                    _ => None,
                })
                .unwrap_or(old_rowid);
            if has_triggers {
                let mut before_new_full = updated.clone();
                if let Some(alias_idx) = rowid_alias_idx
                    && alias_idx < before_new_full.len()
                {
                    before_new_full[alias_idx] = Value::Integer(before_new_rowid);
                }
                let _ = finalize_generated_for_row(
                    &plan.schema,
                    rowid_alias_idx,
                    before_new_rowid,
                    &mut before_new_full,
                );
                let outcome = super::trigger::fire_triggers(
                    tx,
                    catalog,
                    foreign_keys_enabled,
                    &plan.schema,
                    crate::sql::TriggerTiming::Before,
                    super::trigger::TriggerFireEvent::Update(&modified_cols),
                    Some((old_rowid, &old_row)),
                    Some((before_new_rowid, &before_new_full)),
                )?;
                if outcome == super::trigger::TriggerOutcome::IgnoreRow {
                    continue;
                }
            }
            if plan.conflict_action == ConflictAction::Replace {
                substitute_not_null_defaults(&plan.schema, rowid_alias_idx, &mut updated)?;
            }
            let new_rowid = if let Some(alias_idx) = rowid_alias_idx {
                match updated[alias_idx] {
                    Value::Integer(id) => {
                        updated[alias_idx] = Value::Null;
                        id
                    }
                    Value::Null => {
                        if plan.conflict_action == ConflictAction::Ignore {
                            continue;
                        }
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

            if let Err(err) =
                finalize_generated_for_row(&plan.schema, rowid_alias_idx, new_rowid, &mut updated)
                    .and_then(|()| validate_not_null(&plan.schema, rowid_alias_idx, &updated))
                    .and_then(|()| {
                        validate_check_constraints(
                            &plan.schema,
                            rowid_alias_idx,
                            new_rowid,
                            &updated,
                        )
                    })
            {
                if plan.conflict_action == ConflictAction::Ignore
                    && is_ignorable_constraint_err(&err)
                {
                    continue;
                }
                return Err(err);
            }
            let mut new_full_row = updated.clone();
            if let Some(alias_idx) = rowid_alias_idx {
                new_full_row[alias_idx] = Value::Integer(new_rowid);
            }

            if !plan.schema.without_rowid
                && plan.conflict_action != ConflictAction::Replace
                && new_rowid != old_rowid
                && tx
                    .lookup_table_row(plan.schema.root_page, new_rowid)?
                    .is_some()
            {
                if plan.conflict_action == ConflictAction::Ignore {
                    continue;
                }
                return Err(EngineError::Constraint {
                    kind: super::ConstraintKind::PrimaryKey,
                    message: format!(
                        "UNIQUE constraint failed: duplicate primary key rowid {new_rowid}"
                    ),
                });
            }

            if foreign_keys_enabled
                && !plan.schema.foreign_keys.is_empty()
                && let Err(err) = super::fk::check_child_fks_for_row_cols(
                    tx,
                    catalog,
                    &plan.schema,
                    new_rowid,
                    &new_full_row,
                    true,
                    Some(&modified_cols),
                )
            {
                if plan.conflict_action == ConflictAction::Ignore
                    && is_ignorable_constraint_err(&err)
                {
                    continue;
                }
                return Err(err);
            }

            let mut row_ops = Vec::new();
            let replaced_rows = if plan.conflict_action == ConflictAction::Replace {
                push_replace_conflict_deletes(
                    tx,
                    &plan.schema,
                    &plan.indexes,
                    &specs_by_index,
                    rowid_alias_idx,
                    new_rowid,
                    &new_full_row,
                    Some(old_rowid),
                    Some(&old_row),
                    &mut row_ops,
                )?
            } else {
                Vec::new()
            };
            let ret_row = if plan.returning.is_empty() {
                None
            } else {
                Some(eval_returning_row(
                    &plan.returning,
                    &plan.schema,
                    rowid_alias_idx,
                    new_rowid,
                    &new_full_row,
                    params,
                )?)
            };
            let fk_update_tuple = foreign_keys_enabled
                .then(|| (old_rowid, old_row.clone(), new_rowid, new_full_row.clone()));
            let after_old_opt = has_triggers.then(|| (old_rowid, old_row.clone()));
            let after_new_opt = has_triggers.then(|| (new_rowid, new_full_row.clone()));
            row_ops.extend(build_update_ops(
                tx,
                plan,
                &mut [PendingUpdate {
                    old_rowid,
                    new_rowid,
                    old_full_row: old_row,
                    new_full_row,
                    table_values: if plan.schema.has_virtual_columns() {
                        strip_virtual_columns(&plan.schema, &updated)
                    } else {
                        updated
                    },
                }],
                touches_rowid_alias,
            )?);
            match tx.mutate_rows(&row_ops, Some(crate::UpdateAction::Update)) {
                Ok(()) => {
                    if let Some(tuple) = fk_update_tuple {
                        if !replaced_rows.is_empty() {
                            super::fk::enforce_parent_deletes(
                                tx,
                                catalog,
                                &plan.schema,
                                &replaced_rows,
                                &mut deferred_fk,
                                &mut visited_deletes,
                            )?;
                        }
                        super::fk::enforce_parent_updates(
                            tx,
                            catalog,
                            &plan.schema,
                            &[tuple],
                            &mut deferred_fk,
                            &mut visited_updates,
                        )?;
                    }
                    if let (Some((o_rid, o_row)), Some((n_rid, n_row))) =
                        (after_old_opt, after_new_opt)
                    {
                        let _ = super::trigger::fire_triggers(
                            tx,
                            catalog,
                            foreign_keys_enabled,
                            &plan.schema,
                            crate::sql::TriggerTiming::After,
                            super::trigger::TriggerFireEvent::Update(&modified_cols),
                            Some((o_rid, &o_row)),
                            Some((n_rid, &n_row)),
                        )?;
                    }
                    updated_count += 1;
                    if let (Some(rr), Some(row)) = (&mut ret_rows, ret_row) {
                        rr.push(row);
                    }
                }
                Err(err) => {
                    let mapped = map_unique_btree_err(err.into());
                    if plan.conflict_action == ConflictAction::Ignore
                        && is_ignorable_constraint_err(&mapped)
                    {
                        continue;
                    }
                    return Err(mapped);
                }
            }
        }
        if foreign_keys_enabled && !deferred_fk.is_empty() {
            super::fk::verify_deferred_parent_checks(tx, catalog, &deferred_fk)?;
        }
        let ret = ret_rows.map(|rows| QueryResult {
            columns: plan.returning.iter().map(|p| p.name.clone()).collect(),
            rows,
        });
        Ok((updated_count, ret))
    })();

    if use_stmt_undo {
        match res {
            Ok(out) => {
                tx.commit_statement_undo();
                Ok(out)
            }
            Err(err) => {
                if super::trigger::is_raise_fail() {
                    tx.commit_statement_undo();
                } else {
                    tx.rollback_statement_undo();
                }
                Err(err)
            }
        }
    } else {
        res
    }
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

#[allow(clippy::too_many_lines)]
pub(super) fn build_update_ops<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    plan: &UpdatePlan,
    staged: &mut [PendingUpdate],
    touches_rowid_alias: bool,
) -> Result<Vec<BtreeMutation>, EngineError> {
    if staged.is_empty() {
        return Ok(Vec::new());
    }

    let index_count = plan.indexes.len();
    let rowid_alias_idx = plan.schema.rowid_alias_index();
    let mut assigned_cols = vec![false; plan.schema.columns.len()];
    for (col_idx, _) in &plan.assignments {
        assigned_cols[*col_idx] = true;
    }

    let mut index_touched = Vec::with_capacity(index_count);
    for index in &plan.indexes {
        let col_assigned = index.columns.iter().any(|ic| {
            ic.column_index
                .is_none_or(|idx| assigned_cols[idx] || !plan.schema.gen_eval_order.is_empty())
        });
        index_touched.push(touches_rowid_alias || col_assigned || index.where_clause.is_some());
    }

    let mut emit_delete = vec![false; staged.len() * index_count];
    let mut emit_insert = vec![false; staged.len() * index_count];
    #[cfg(feature = "write-profile")]
    let mut skipped_index_ops = 0_u64;
    for (row_i, item) in staged.iter().enumerate() {
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            let old_in = row_matches_partial_index(
                index,
                &plan.schema,
                rowid_alias_idx,
                item.old_rowid,
                &item.old_full_row,
            )?;
            let new_in = row_matches_partial_index(
                index,
                &plan.schema,
                rowid_alias_idx,
                item.new_rowid,
                &item.new_full_row,
            )?;
            let pk_unchanged = plan.schema.without_rowid_layout().is_none_or(|layout| {
                layout.pk_col_indices.iter().all(|&pk| {
                    values_structurally_equal(&item.old_full_row[pk], &item.new_full_row[pk])
                })
            });
            let keys_unchanged = (!index_touched[idx_i] && pk_unchanged)
                || (item.old_rowid == item.new_rowid
                    && pk_unchanged
                    && index.columns.iter().all(|ic| {
                        ic.column_index.is_some_and(|idx| {
                            values_structurally_equal(
                                &item.old_full_row[idx],
                                &item.new_full_row[idx],
                            )
                        })
                    }));
            let slot = row_i * index_count + idx_i;
            emit_delete[slot] = old_in && (!new_in || !keys_unchanged);
            emit_insert[slot] = new_in && (!old_in || !keys_unchanged);
            if !emit_delete[slot] && !emit_insert[slot] {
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
            if !emit_delete[row_i * index_count + idx_i] {
                continue;
            }
            ops.push(BtreeMutation::IndexDelete {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                entry: build_index_entry_for_row(
                    index,
                    &plan.schema,
                    &item.old_full_row,
                    rowid_alias_idx,
                    item.old_rowid,
                )?,
            });
        }
    }

    if let Some(layout) = plan.schema.without_rowid_layout() {
        let wr_specs = layout.index_specs();
        for item in staged.iter() {
            let old_entry = if let Some(raw) =
                without_rowid_row_exists(tx, &plan.schema, &item.old_full_row)?
            {
                raw
            } else {
                crate::schema::without_rowid::encode_without_rowid_record(
                    &plan.schema,
                    &item.old_full_row,
                )?
            };
            ops.push(BtreeMutation::IndexDelete {
                root_page: plan.schema.root_page,
                specs: wr_specs.clone(),
                entry: old_entry,
            });
        }
        for item in staged.iter() {
            ops.push(BtreeMutation::IndexInsert {
                root_page: plan.schema.root_page,
                specs: wr_specs.clone(),
                unique: true,
                entry: crate::schema::without_rowid::encode_without_rowid_record(
                    &plan.schema,
                    &item.new_full_row,
                )?,
            });
        }
    } else {
        for item in staged.iter() {
            if item.old_rowid != item.new_rowid {
                ops.push(BtreeMutation::TableDelete {
                    root_page: plan.schema.root_page,
                    rowid: item.old_rowid,
                });
            }
        }
        for item in staged.iter_mut() {
            if item.old_rowid == item.new_rowid {
                ops.push(BtreeMutation::TableUpdate {
                    root_page: plan.schema.root_page,
                    old_rowid: item.old_rowid,
                    new_rowid: item.new_rowid,
                    values: std::mem::take(&mut item.table_values),
                });
            } else {
                ops.push(BtreeMutation::TableInsert {
                    root_page: plan.schema.root_page,
                    rowid: item.new_rowid,
                    values: std::mem::take(&mut item.table_values),
                });
            }
        }
    }

    for (row_i, item) in staged.iter().enumerate() {
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            if !emit_insert[row_i * index_count + idx_i] {
                continue;
            }
            ops.push(BtreeMutation::IndexInsert {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                unique: index.unique,
                entry: build_index_entry_for_row(
                    index,
                    &plan.schema,
                    &item.new_full_row,
                    rowid_alias_idx,
                    item.new_rowid,
                )?,
            });
        }
    }

    Ok(ops)
}

#[allow(clippy::too_many_lines)]
pub(super) fn execute_delete<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &super::Catalog,
    foreign_keys_enabled: bool,
    plan: &DeletePlan,
    access: &DmlAccessPlan,
    params: &[Value],
) -> Result<(usize, Option<QueryResult>), EngineError> {
    #[cfg(feature = "write-profile")]
    let prep_started = std::time::Instant::now();
    if foreign_keys_enabled {
        super::fk::validate_child_fk_parents(catalog, &plan.schema)?;
    }
    let target_rows = if !plan.subqueries.is_empty()
        && let Some(pred) = plan.filter.as_ref()
    {
        let has_pseudo = expr_references_pseudo_rowid(pred, &plan.schema);
        let mut bound_cols = BoundColumn::from_table(&plan.schema.name, &plan.schema);
        if has_pseudo {
            append_pseudo_rowid_bound_cols(&plan.schema.name, &plan.schema, &mut bound_cols);
        }
        let phys_sqs: Vec<PhysicalSubquery> =
            PhysicalPlanner::compile_subqueries(plan.subqueries.clone(), &DatabaseStats::default());
        let all_rows = collect_dml_target_rows(tx, &plan.schema, None, access, params)?;
        let mut stats = ExecutionStats::default();
        let mut tx_ref: &WriteTransaction<'_, S, J> = tx;
        let mut sq_ctx = super::reader::ExecutorSubqueryContext {
            reader: &mut tx_ref,
            params,
            stats: &mut stats,
            cache: vec![None; phys_sqs.len()],
            subqueries: phys_sqs,
            ctes: Vec::new(),
        };
        let mut matched = Vec::new();
        for (rowid, row) in all_rows {
            crate::runtime::tick()?;
            let cond = if has_pseudo {
                let mut eval_row = row.clone();
                append_pseudo_rowid_values(&plan.schema, rowid, &mut eval_row);
                eval_bound_expr_with_sq(
                    pred,
                    &bound_cols,
                    &eval_row,
                    &[],
                    &[],
                    params,
                    Some(SubqueryEnv {
                        driver: &mut sq_ctx,
                        outer: &[],
                    }),
                )?
            } else {
                eval_bound_expr_with_sq(
                    pred,
                    &bound_cols,
                    &row,
                    &[],
                    &[],
                    params,
                    Some(SubqueryEnv {
                        driver: &mut sq_ctx,
                        outer: &[],
                    }),
                )?
            };
            if is_truthy(&cond) {
                matched.push((rowid, row));
            }
        }
        matched
    } else {
        collect_dml_target_rows(tx, &plan.schema, plan.filter.as_ref(), access, params)?
    };
    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::with_write_profile_mut(|p| {
        p.target_ns += prep_started.elapsed().as_nanos();
        p.target_count += target_rows.len() as u128;
    });
    let has_triggers = catalog.has_triggers_on_table(&plan.schema.name);
    let rowid_alias_idx = plan.schema.rowid_alias_index();
    let specs_by_index: Vec<Vec<IndexColumnSpec>> =
        plan.indexes.iter().map(IndexSchema::specs).collect();
    if has_triggers && !tx.is_statement_undo_active() {
        tx.begin_statement_undo()?;
        let res = (|| -> Result<(usize, Option<QueryResult>), EngineError> {
            let mut deleted_count = 0usize;
            let mut ret_rows =
                (!plan.returning.is_empty()).then(|| Vec::with_capacity(target_rows.len()));
            let mut deferred_fk = Vec::new();
            let mut visited_deletes = HashSet::new();
            for (rowid, row) in target_rows {
                crate::runtime::tick()?;
                if plan.schema.without_rowid {
                    if without_rowid_row_exists(tx, &plan.schema, &row)?.is_none() {
                        continue;
                    }
                } else if tx.lookup_table_row(plan.schema.root_page, rowid)?.is_none() {
                    continue;
                }
                let outcome = super::trigger::fire_triggers(
                    tx,
                    catalog,
                    foreign_keys_enabled,
                    &plan.schema,
                    crate::sql::TriggerTiming::Before,
                    super::trigger::TriggerFireEvent::Delete,
                    Some((rowid, &row)),
                    None,
                )?;
                if outcome == super::trigger::TriggerOutcome::IgnoreRow {
                    continue;
                }
                if plan.schema.without_rowid {
                    if without_rowid_row_exists(tx, &plan.schema, &row)?.is_none() {
                        continue;
                    }
                } else if tx.lookup_table_row(plan.schema.root_page, rowid)?.is_none() {
                    continue;
                }
                let ret_row = if plan.returning.is_empty() {
                    None
                } else {
                    Some(eval_returning_row(
                        &plan.returning,
                        &plan.schema,
                        rowid_alias_idx,
                        rowid,
                        &row,
                        params,
                    )?)
                };
                let mut row_ops = Vec::with_capacity(1 + plan.indexes.len());
                if let Some(layout) = plan.schema.without_rowid_layout() {
                    let old_entry =
                        if let Some(raw) = without_rowid_row_exists(tx, &plan.schema, &row)? {
                            raw
                        } else {
                            crate::schema::without_rowid::encode_without_rowid_record(
                                &plan.schema,
                                &row,
                            )?
                        };
                    row_ops.push(BtreeMutation::IndexDelete {
                        root_page: plan.schema.root_page,
                        specs: layout.index_specs(),
                        entry: old_entry,
                    });
                } else {
                    row_ops.push(BtreeMutation::TableDelete {
                        root_page: plan.schema.root_page,
                        rowid,
                    });
                }
                for (idx_i, index) in plan.indexes.iter().enumerate() {
                    if !row_matches_partial_index(
                        index,
                        &plan.schema,
                        rowid_alias_idx,
                        rowid,
                        &row,
                    )? {
                        continue;
                    }
                    row_ops.push(BtreeMutation::IndexDelete {
                        root_page: index.root_page,
                        specs: specs_by_index[idx_i].clone(),
                        entry: build_index_entry_for_row(
                            index,
                            &plan.schema,
                            &row,
                            rowid_alias_idx,
                            rowid,
                        )?,
                    });
                }
                tx.execute_mutations(&row_ops)?;
                if foreign_keys_enabled {
                    super::fk::enforce_parent_deletes(
                        tx,
                        catalog,
                        &plan.schema,
                        &[(rowid, row.clone())],
                        &mut deferred_fk,
                        &mut visited_deletes,
                    )?;
                }
                let _ = super::trigger::fire_triggers(
                    tx,
                    catalog,
                    foreign_keys_enabled,
                    &plan.schema,
                    crate::sql::TriggerTiming::After,
                    super::trigger::TriggerFireEvent::Delete,
                    Some((rowid, &row)),
                    None,
                )?;
                deleted_count += 1;
                if let (Some(rr), Some(r)) = (&mut ret_rows, ret_row) {
                    rr.push(r);
                }
            }
            if foreign_keys_enabled && !deferred_fk.is_empty() {
                super::fk::verify_deferred_parent_checks(tx, catalog, &deferred_fk)?;
            }
            let ret = ret_rows.map(|rows| QueryResult {
                columns: plan.returning.iter().map(|p| p.name.clone()).collect(),
                rows,
            });
            Ok((deleted_count, ret))
        })();
        return match res {
            Ok(out) => {
                tx.commit_statement_undo();
                Ok(out)
            }
            Err(err) => {
                if super::trigger::is_raise_fail() {
                    tx.commit_statement_undo();
                } else {
                    tx.rollback_statement_undo();
                }
                Err(err)
            }
        };
    }
    let deleted = target_rows.len();
    let mut ret_rows = (!plan.returning.is_empty()).then(|| Vec::with_capacity(deleted));
    let mut ops = Vec::with_capacity(deleted * (1 + plan.indexes.len()));
    let mut fk_deleted = foreign_keys_enabled.then(|| Vec::with_capacity(deleted));

    for (rowid, row) in target_rows {
        crate::runtime::tick()?;
        if let Some(ref mut rr) = ret_rows {
            rr.push(eval_returning_row(
                &plan.returning,
                &plan.schema,
                rowid_alias_idx,
                rowid,
                &row,
                params,
            )?);
        }
        if let Some(layout) = plan.schema.without_rowid_layout() {
            let old_entry = if let Some(raw) = without_rowid_row_exists(tx, &plan.schema, &row)? {
                raw
            } else {
                crate::schema::without_rowid::encode_without_rowid_record(&plan.schema, &row)?
            };
            ops.push(BtreeMutation::IndexDelete {
                root_page: plan.schema.root_page,
                specs: layout.index_specs(),
                entry: old_entry,
            });
        } else {
            ops.push(BtreeMutation::TableDelete {
                root_page: plan.schema.root_page,
                rowid,
            });
        }
        for (idx_i, index) in plan.indexes.iter().enumerate() {
            if !row_matches_partial_index(index, &plan.schema, rowid_alias_idx, rowid, &row)? {
                continue;
            }
            ops.push(BtreeMutation::IndexDelete {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                entry: build_index_entry_for_row(
                    index,
                    &plan.schema,
                    &row,
                    rowid_alias_idx,
                    rowid,
                )?,
            });
        }
        if let Some(ref mut fk_list) = fk_deleted {
            fk_list.push((rowid, row));
        }
    }

    #[cfg(feature = "write-profile")]
    {
        let prep_ns = prep_started.elapsed().as_nanos();
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.row_prep_ns += prep_ns;
        });
    }
    let owns_del_fk_undo = foreign_keys_enabled && !tx.is_statement_undo_active();
    if owns_del_fk_undo {
        tx.begin_statement_undo()?;
    }
    let del_res = (|| -> Result<(), EngineError> {
        #[cfg(feature = "write-profile")]
        let mark = std::time::Instant::now();
        tx.execute_mutations(&ops)?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.batch_ns += mark.elapsed().as_nanos();
        });
        if let Some(ref fk_list) = fk_deleted {
            let mut deferred_fk = Vec::new();
            let mut visited_deletes = HashSet::new();
            super::fk::enforce_parent_deletes(
                tx,
                catalog,
                &plan.schema,
                fk_list,
                &mut deferred_fk,
                &mut visited_deletes,
            )?;
            super::fk::verify_deferred_parent_checks(tx, catalog, &deferred_fk)?;
        }
        Ok(())
    })();
    if owns_del_fk_undo {
        match del_res {
            Ok(()) => tx.commit_statement_undo(),
            Err(err) => {
                tx.rollback_statement_undo();
                return Err(err);
            }
        }
    } else {
        del_res?;
    }
    let ret = ret_rows.map(|rows| QueryResult {
        columns: plan.returning.iter().map(|p| p.name.clone()).collect(),
        rows,
    });
    Ok((deleted, ret))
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
    outer: &[crate::execution::expression::OuterFrame<'_>],
    params: &[Value],
) -> Result<RowidBoundEval, EngineError> {
    let raw = crate::execution::expression::eval_expr_with_outer(expr, outer, params)?;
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
    outer: &[crate::execution::expression::OuterFrame<'_>],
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
        let raw = crate::execution::expression::eval_expr_with_outer(expr, outer, params)?;
        if matches!(raw, Value::Null) {
            return Ok(None);
        }
        let affinity = index.columns[idx]
            .column_index
            .map_or(Affinity::Blob, |col_idx| schema.columns[col_idx].affinity);
        eq_vals.push(apply_value_affinity(affinity, raw));
    }

    let range_col_affinity = if eq_prefix.len() < index.columns.len() {
        Some(
            index.columns[eq_prefix.len()]
                .column_index
                .map_or(Affinity::Blob, |col_idx| schema.columns[col_idx].affinity),
        )
    } else {
        None
    };

    let lower_bound = if let Some(bound) = range_lower {
        let raw = crate::execution::expression::eval_expr_with_outer(&bound.expr, outer, params)?;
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
        let raw = crate::execution::expression::eval_expr_with_outer(&bound.expr, outer, params)?;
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
            if schema.without_rowid {
                return collect_dml_range_rows(tx, schema, filter, None, None, params);
            }
            let aff = schema
                .rowid_alias_index()
                .map_or(Affinity::Integer, |pk_idx| schema.columns[pk_idx].affinity);
            let raw = eval_expr_with_params(expr, &[], &[], &[], params)?;
            let coerced = apply_value_affinity(aff, raw);
            let Value::Integer(rowid) = coerced else {
                return Ok(Vec::new());
            };
            let Some(cell) = tx.lookup_table_row(schema.root_page, rowid)? else {
                return Ok(Vec::new());
            };
            let row = materialize_row_owned(schema, cell);
            if let Some(pred) = filter {
                let cond = if expr_references_pseudo_rowid(pred, schema) {
                    let eff_pred = substitute_pseudo_rowid_expr(pred, schema, rowid);
                    eval_expr_with_params(&eff_pred, &schema.columns, &row, &[], params)?
                } else {
                    eval_expr_with_params(pred, &schema.columns, &row, &[], params)?
                };
                if !is_truthy(&cond) {
                    return Ok(Vec::new());
                }
            }
            Ok(vec![(rowid, row)])
        }
        DmlAccessPlan::RowidRange { lower, upper } => {
            if schema.without_rowid {
                return collect_dml_range_rows(tx, schema, filter, None, None, params);
            }
            let aff = schema
                .rowid_alias_index()
                .map_or(Affinity::Integer, |pk_idx| schema.columns[pk_idx].affinity);
            let lower_bound = if let Some(b) = lower {
                match eval_rowid_bound(&b.expr, aff, true, b.inclusive, &[], params)? {
                    RowidBoundEval::Empty => return Ok(Vec::new()),
                    RowidBoundEval::Unbounded => None,
                    RowidBoundEval::Inclusive(k) => Some(k),
                }
            } else {
                None
            };
            let upper_bound = if let Some(b) = upper {
                match eval_rowid_bound(&b.expr, aff, false, b.inclusive, &[], params)? {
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
    let Some(bounds) = eval_index_seek_bounds(
        schema,
        index,
        eq_prefix,
        range_lower,
        range_upper,
        &[],
        params,
    )?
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
        let (rowid, row) = if let Some(layout) = schema.without_rowid_layout() {
            let pk = crate::schema::without_rowid::extract_pk_from_secondary_index_entry(
                schema, index, &entry,
            )?;
            let specs = layout.index_specs();
            let mut matched =
                tx.seek_index_range(schema.root_page, &specs, &pk, None, None, false)?;
            let Some(row_entry) = matched.pop() else {
                continue;
            };
            let row =
                crate::schema::without_rowid::decode_without_rowid_record(schema, &row_entry)?;
            (0_i64, row)
        } else {
            let Some(&Value::Integer(rowid)) = entry.last() else {
                return Err(EngineError::Execution(format!(
                    "corrupt index entry in '{}': missing trailing integer rowid",
                    index.name
                )));
            };
            let Some(cell) = tx.lookup_table_row(schema.root_page, rowid)? else {
                continue;
            };
            (rowid, materialize_row_owned(schema, cell))
        };
        if let Some(pred) = filter {
            let cond = if expr_references_pseudo_rowid(pred, schema) {
                let eff_pred = substitute_pseudo_rowid_expr(pred, schema, rowid);
                eval_expr_with_params(&eff_pred, &schema.columns, &row, &[], params)?
            } else {
                eval_expr_with_params(pred, &schema.columns, &row, &[], params)?
            };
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
    if schema.without_rowid {
        let mut rows = Vec::new();
        for entry in tx.read_index(schema.root_page)? {
            let row = crate::schema::without_rowid::decode_without_rowid_record(schema, &entry)?;
            if let Some(pred) = filter {
                let cond = eval_expr_with_params(pred, &schema.columns, &row, &[], params)?;
                if !is_truthy(&cond) {
                    continue;
                }
            }
            rows.push((0_i64, row));
        }
        return Ok(rows);
    }
    let mut rows = Vec::new();
    let rowid_alias = schema.rowid_alias_index();
    let row_columns = BoundColumn::from_table(&schema.name, schema);
    let filter_has_pseudo_rowid =
        filter.is_some_and(|pred| expr_references_pseudo_rowid(pred, schema));
    let filter_max_cols = if let Some(pred) = filter {
        if filter_has_pseudo_rowid {
            schema.columns.len()
        } else {
            let mut needed = vec![false; row_columns.len()];
            collect_expr_required_cols(pred, &row_columns, &mut needed)?;
            max_record_cols_needed(&needed, rowid_alias)
        }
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
            let eff_pred_storage =
                filter_has_pseudo_rowid.then(|| substitute_pseudo_rowid_expr(pred, schema, rowid));
            let eff_pred = eff_pred_storage.as_ref().unwrap_or(pred);
            let cond = eval_bound_expr_ref(eff_pred, &row_columns, &lazy, &[], &[], params)?;
            if !is_truthy_ref(cond.as_ref()) {
                return Ok(ScanControl::Continue);
            }
        }
        #[cfg(feature = "write-profile")]
        let mark = std::time::Instant::now();
        let values = decode_record(payload)
            .map_err(|e| EngineError::Execution(format!("corrupt record payload: {e}")))?;
        let row = materialize_row_owned(schema, TableLeafCell { rowid, values });
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.old_decode_ns += mark.elapsed().as_nanos();
        });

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
    crate::runtime::row(values)?;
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
    if record_values.len() > schema.columns.len() {
        return match &record_values[schema.columns.len()] {
            Value::Null => {
                if next_auto_rowid.is_none() && schema.has_autoincrement() {
                    return Err(EngineError::Execution(
                        "database or disk is full".to_owned(),
                    ));
                }
                allocate_auto_rowid(next_auto_rowid, fallback_rng_state, rowid_exists)
            }
            Value::Integer(explicit) => {
                let rowid = *explicit;
                if next_auto_rowid.is_some_and(|next| rowid >= next) {
                    *next_auto_rowid = rowid.checked_add(1);
                }
                Ok((rowid, false))
            }
            _ => Err(EngineError::Execution(
                "datatype mismatch for rowid".to_owned(),
            )),
        };
    }
    if let Some(alias_idx) = rowid_alias_idx {
        match &record_values[alias_idx] {
            Value::Null => {
                if next_auto_rowid.is_none() && schema.has_autoincrement() {
                    return Err(EngineError::Execution(
                        "database or disk is full".to_owned(),
                    ));
                }
                allocate_auto_rowid(next_auto_rowid, fallback_rng_state, rowid_exists)
            }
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
        if next_auto_rowid.is_none() && schema.has_autoincrement() {
            return Err(EngineError::Execution(
                "database or disk is full".to_owned(),
            ));
        }
        allocate_auto_rowid(next_auto_rowid, fallback_rng_state, rowid_exists)
    }
}
