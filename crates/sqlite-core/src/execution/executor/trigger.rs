//! Trigger execution engine (`BEFORE`/`AFTER`, `OLD.*`/`NEW.*`, `WHEN`, `RAISE(...)`,
//! and `PRAGMA recursive_triggers`).

use std::cell::{Cell, RefCell};

use sqlite_journal::JournalStore;
use sqlite_pager::BtreeMutation;
use sqlite_storage::{LockableStore, WritablePageStore};
use sqlite_types::Value;

use crate::execution::EngineError;
use crate::execution::expression::{eval_expr_with_params, is_truthy};
use crate::planner::{PhysicalPlan, PhysicalPlanner, PlanBuilder};
use crate::schema::{Catalog, DatabaseStats, TableSchema};
use crate::sql::{
    Expr, InsertSource, Literal, QueryBody, QueryExpr, RaiseAction, SelectItem, Statement,
    TableRef, TriggerEvent, TriggerTiming,
};
use crate::transaction::WriteTransaction;

const MAX_TRIGGER_DEPTH: usize = 64;
const RAISE_SENTINEL: &str = "__sqlite_rs_trigger_raise__";

thread_local! {
    static ACTIVE_TRIGGERS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    static RECURSIVE_TRIGGERS: Cell<bool> = const { Cell::new(false) };
    static PENDING_RAISE: RefCell<Option<RaiseAction>> = const { RefCell::new(None) };
    static TRIGGER_EVAL_ALLOWED: Cell<usize> = const { Cell::new(0) };
}

/// Outcome of firing triggers for a single row event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TriggerOutcome {
    /// Proceed with the row mutation normally.
    Continue,
    /// `RAISE(IGNORE)` fired: skip the current row mutation and remaining triggers for this row.
    IgnoreRow,
}

struct RecursiveGuard(bool);
impl Drop for RecursiveGuard {
    fn drop(&mut self) {
        RECURSIVE_TRIGGERS.with(|c| c.set(self.0));
    }
}

struct ActiveTriggerGuard;
impl Drop for ActiveTriggerGuard {
    fn drop(&mut self) {
        ACTIVE_TRIGGERS.with(|s| {
            let _ = s.borrow_mut().pop();
        });
    }
}

struct RaiseAllowedGuard;
impl Drop for RaiseAllowedGuard {
    fn drop(&mut self) {
        TRIGGER_EVAL_ALLOWED.with(|c| c.set(c.get().saturating_sub(1)));
    }
}

/// Sets the active `PRAGMA recursive_triggers` flag for the duration of `f`.
pub(super) fn with_recursive_triggers<R>(enabled: bool, f: impl FnOnce() -> R) -> R {
    let prev = RECURSIVE_TRIGGERS.with(|c| c.replace(enabled));
    let _guard = RecursiveGuard(prev);
    f()
}

/// Returns the current `PRAGMA recursive_triggers` flag.
pub(super) fn recursive_triggers_enabled() -> bool {
    RECURSIVE_TRIGGERS.with(Cell::get)
}

/// Returns `true` when currently planning or executing inside a trigger body.
pub(crate) fn in_trigger_body() -> bool {
    TRIGGER_EVAL_ALLOWED.with(|c| c.get() > 0)
}

/// Records a `RAISE(...)` expression evaluated inside a trigger body.
pub(crate) fn record_raise(action: &RaiseAction) -> EngineError {
    if TRIGGER_EVAL_ALLOWED.with(Cell::get) == 0 {
        return EngineError::Execution(
            "RAISE() may only be used within a trigger-program".to_owned(),
        );
    }
    PENDING_RAISE.with(|slot| {
        *slot.borrow_mut() = Some(action.clone());
    });
    let msg = match action {
        RaiseAction::Ignore => RAISE_SENTINEL.to_owned(),
        RaiseAction::Rollback(m) | RaiseAction::Abort(m) | RaiseAction::Fail(m) => m.clone(),
    };
    EngineError::Execution(msg)
}

pub(super) fn take_pending_raise() -> Option<RaiseAction> {
    PENDING_RAISE.with(|slot| slot.borrow_mut().take())
}

/// Returns `true` if `err` was caused by `RAISE(ROLLBACK, ...)`.
pub(super) fn is_raise_rollback() -> bool {
    PENDING_RAISE.with(|slot| matches!(*slot.borrow(), Some(RaiseAction::Rollback(_))))
}

/// Returns `true` if `err` was caused by `RAISE(FAIL, ...)`.
pub(super) fn is_raise_fail() -> bool {
    PENDING_RAISE.with(|slot| matches!(*slot.borrow(), Some(RaiseAction::Fail(_))))
}

/// Clears any stale pending `RAISE` marker after handling.
pub(super) fn clear_pending_raise() {
    PENDING_RAISE.with(|slot| {
        let _ = slot.borrow_mut().take();
    });
}

/// Fires all matching triggers for `timing`/`event` on `table` in **reverse creation order (LIFO)**.
#[allow(clippy::too_many_arguments)]
pub(super) fn fire_triggers<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    foreign_keys_enabled: bool,
    table: &TableSchema,
    timing: TriggerTiming,
    event_kind: TriggerFireEvent<'_>,
    old_row: Option<(i64, &[Value])>,
    new_row: Option<(i64, &[Value])>,
) -> Result<TriggerOutcome, EngineError> {
    let candidates = catalog.triggers_for_table(&table.name, timing);
    if candidates.is_empty() {
        return Ok(TriggerOutcome::Continue);
    }

    let matching: Vec<_> = candidates
        .into_iter()
        .filter(|tr| event_matches(&tr.def.event, event_kind, table))
        .cloned()
        .collect();
    if matching.is_empty() {
        return Ok(TriggerOutcome::Continue);
    }

    let recursive = recursive_triggers_enabled();
    for tr in matching {
        let lower_name = tr.def.name.to_ascii_lowercase();
        let already_active = ACTIVE_TRIGGERS.with(|s| s.borrow().contains(&lower_name));
        if already_active && !recursive {
            continue;
        }
        let depth = ACTIVE_TRIGGERS.with(|s| s.borrow().len());
        if depth >= MAX_TRIGGER_DEPTH.min(crate::runtime::limits().max_trigger_depth) {
            return Err(EngineError::Execution(
                "too many levels of trigger recursion".to_owned(),
            ));
        }

        if let Some(ref when_expr) = tr.def.when {
            let sub_when = substitute_expr(when_expr, table, old_row, new_row)?;
            let val = eval_expr_with_params(&sub_when, &[], &[], &[], &[])?;
            if !is_truthy(&val) {
                continue;
            }
        }

        ACTIVE_TRIGGERS.with(|s| s.borrow_mut().push(lower_name));
        let _active_guard = ActiveTriggerGuard;
        TRIGGER_EVAL_ALLOWED.with(|c| c.set(c.get() + 1));
        let _raise_guard = RaiseAllowedGuard;

        for body_stmt in &tr.def.body {
            let substituted = substitute_stmt(body_stmt, table, old_row, new_row)?;
            if catalog.connection_triggers.contains(&tr) {
                catalog.pending_actions.borrow_mut().push(substituted);
                continue;
            }
            let logical = PlanBuilder::build(substituted, catalog)?;
            let physical = PhysicalPlanner::plan_with_stats(logical, &DatabaseStats::default());
            let mut body_ops: Vec<BtreeMutation> = Vec::new();
            let exec_res =
                exec_trigger_body_plan(tx, catalog, foreign_keys_enabled, &physical, &mut body_ops);
            if let Err(err) = exec_res {
                match take_pending_raise() {
                    Some(RaiseAction::Ignore) => return Ok(TriggerOutcome::IgnoreRow),
                    Some(RaiseAction::Rollback(msg)) => {
                        PENDING_RAISE.with(|slot| {
                            *slot.borrow_mut() = Some(RaiseAction::Rollback(msg.clone()));
                        });
                        return Err(EngineError::Execution(msg));
                    }
                    Some(RaiseAction::Abort(msg)) => return Err(EngineError::Execution(msg)),
                    Some(RaiseAction::Fail(msg)) => {
                        PENDING_RAISE.with(|slot| {
                            *slot.borrow_mut() = Some(RaiseAction::Fail(msg.clone()));
                        });
                        return Err(EngineError::Execution(msg));
                    }
                    None => return Err(err),
                }
            }
        }
    }

    Ok(TriggerOutcome::Continue)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn fire_instead_of_triggers<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    foreign_keys_enabled: bool,
    view_name: &str,
    view_cols: &[String],
    event: &TriggerEvent,
    updated_cols: Option<&[String]>,
    old_row: Option<&[Value]>,
    new_row: Option<&[Value]>,
) -> Result<TriggerOutcome, EngineError> {
    let matches = super::view_trigger::select_instead_of_triggers(
        catalog.triggers(),
        view_name,
        event,
        updated_cols,
    );
    if matches.is_empty() {
        return Ok(TriggerOutcome::Continue);
    }

    let depth = ACTIVE_TRIGGERS.with(|s| s.borrow().len());
    if depth >= MAX_TRIGGER_DEPTH.min(crate::runtime::limits().max_trigger_depth) {
        return Err(EngineError::Execution(
            "too many levels of trigger recursion".to_owned(),
        ));
    }

    // Build a synthetic TableSchema matching view column names so `substitute_stmt`
    // and `WHEN` evaluation reuse the exact table trigger machinery.
    let synthetic = view_schema(view_name, view_cols);

    for tr in matches {
        let lower_name = tr.def.name.to_ascii_lowercase();
        let in_stack = ACTIVE_TRIGGERS.with(|s| s.borrow().iter().any(|n| n == &lower_name));
        if in_stack {
            continue;
        }
        if let Some(when_expr) = &tr.def.when {
            let substituted_when = substitute_expr(
                when_expr,
                &synthetic,
                old_row.map(|r| (0_i64, r)),
                new_row.map(|r| (0_i64, r)),
            )?;
            TRIGGER_EVAL_ALLOWED.with(|c| c.set(c.get() + 1));
            let eval_res = {
                let _guard = RaiseAllowedGuard;
                eval_expr_with_params(&substituted_when, &[], &[], &[], &[])
            };
            let val = match eval_res {
                Ok(v) => v,
                Err(err) => match take_pending_raise() {
                    Some(RaiseAction::Ignore) => continue,
                    Some(RaiseAction::Rollback(msg)) => {
                        PENDING_RAISE.with(|slot| {
                            *slot.borrow_mut() = Some(RaiseAction::Rollback(msg.clone()));
                        });
                        return Err(EngineError::Execution(msg));
                    }
                    Some(RaiseAction::Abort(msg)) => return Err(EngineError::Execution(msg)),
                    Some(RaiseAction::Fail(msg)) => {
                        PENDING_RAISE.with(|slot| {
                            *slot.borrow_mut() = Some(RaiseAction::Fail(msg.clone()));
                        });
                        return Err(EngineError::Execution(msg));
                    }
                    None => return Err(err),
                },
            };
            if !is_truthy(&val) {
                continue;
            }
        }

        ACTIVE_TRIGGERS.with(|s| s.borrow_mut().push(lower_name));
        let _active_guard = ActiveTriggerGuard;
        TRIGGER_EVAL_ALLOWED.with(|c| c.set(c.get() + 1));
        let _raise_guard = RaiseAllowedGuard;

        for body_stmt in &tr.def.body {
            let substituted = substitute_stmt(
                body_stmt,
                &synthetic,
                old_row.map(|r| (0_i64, r)),
                new_row.map(|r| (0_i64, r)),
            )?;
            let logical = PlanBuilder::build(substituted, catalog)?;
            let physical = PhysicalPlanner::plan_with_stats(logical, &DatabaseStats::default());
            let mut body_ops: Vec<BtreeMutation> = Vec::new();
            let exec_res =
                exec_trigger_body_plan(tx, catalog, foreign_keys_enabled, &physical, &mut body_ops);
            if let Err(err) = exec_res {
                match take_pending_raise() {
                    Some(RaiseAction::Ignore) => return Ok(TriggerOutcome::IgnoreRow),
                    Some(RaiseAction::Rollback(msg)) => {
                        PENDING_RAISE.with(|slot| {
                            *slot.borrow_mut() = Some(RaiseAction::Rollback(msg.clone()));
                        });
                        return Err(EngineError::Execution(msg));
                    }
                    Some(RaiseAction::Abort(msg)) => return Err(EngineError::Execution(msg)),
                    Some(RaiseAction::Fail(msg)) => {
                        PENDING_RAISE.with(|slot| {
                            *slot.borrow_mut() = Some(RaiseAction::Fail(msg.clone()));
                        });
                        return Err(EngineError::Execution(msg));
                    }
                    None => return Err(err),
                }
            }
        }
    }

    Ok(TriggerOutcome::Continue)
}

#[derive(Debug, Clone, Copy)]
pub(super) enum TriggerFireEvent<'a> {
    Insert,
    Delete,
    Update(&'a [usize]),
}

fn event_matches(
    def_event: &TriggerEvent,
    fire_event: TriggerFireEvent<'_>,
    table: &TableSchema,
) -> bool {
    match (def_event, fire_event) {
        (TriggerEvent::Insert, TriggerFireEvent::Insert)
        | (TriggerEvent::Delete, TriggerFireEvent::Delete) => true,
        (TriggerEvent::Update { columns }, TriggerFireEvent::Update(assigned)) => {
            columns.is_empty()
                || columns.iter().any(|c| {
                    table
                        .column_index(c)
                        .is_some_and(|idx| assigned.contains(&idx))
                })
        }
        _ => false,
    }
}

fn exec_trigger_body_plan<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    foreign_keys_enabled: bool,
    plan: &PhysicalPlan,
    ops: &mut Vec<BtreeMutation>,
) -> Result<(), EngineError> {
    match plan {
        PhysicalPlan::TableInsert(insert_plan) => {
            let mut last_rid = None;
            let _ = super::dml::execute_insert_with_ops(
                tx,
                catalog,
                foreign_keys_enabled,
                insert_plan,
                ops,
                &[],
                &mut last_rid,
            )?;
            Ok(())
        }
        PhysicalPlan::TableUpdate {
            plan: upd, access, ..
        } => {
            let _ = super::dml::execute_update(
                tx,
                catalog,
                foreign_keys_enabled,
                upd,
                access,
                None,
                &[],
            )?;
            Ok(())
        }
        PhysicalPlan::TableDelete { plan: del, access } => {
            let _ =
                super::dml::execute_delete(tx, catalog, foreign_keys_enabled, del, access, &[])?;
            Ok(())
        }
        PhysicalPlan::Query(op) => {
            let mut reader = &*tx;
            let _ = super::run_query_with_metrics(op, &mut reader, &[])?;
            Ok(())
        }
        _ => Err(EngineError::Execution(
            "unsupported statement inside trigger body".to_owned(),
        )),
    }
}

fn value_to_expr(val: &Value) -> Expr {
    match val {
        Value::Null => Expr::Literal(Literal::Null),
        Value::Integer(i) => Expr::Literal(Literal::Integer(*i)),
        Value::Real(f) => Expr::Literal(Literal::Real(*f)),
        Value::Text(s) => Expr::Literal(Literal::Text(s.clone())),
        Value::Blob(b) => Expr::Literal(Literal::Blob(b.clone())),
    }
}

fn lookup_row_col(table: &TableSchema, row_pair: (i64, &[Value]), col_name: &str) -> Option<Value> {
    let (rowid, vals) = row_pair;
    if col_name.eq_ignore_ascii_case("rowid")
        || col_name.eq_ignore_ascii_case("_rowid_")
        || col_name.eq_ignore_ascii_case("oid")
    {
        return Some(Value::Integer(rowid));
    }
    let idx = table.column_index(col_name)?;
    if Some(idx) == table.rowid_alias_index() {
        Some(Value::Integer(rowid))
    } else {
        Some(vals.get(idx).cloned().unwrap_or(Value::Null))
    }
}

#[allow(clippy::too_many_lines)]
fn substitute_expr(
    expr: &Expr,
    table: &TableSchema,
    old_row: Option<(i64, &[Value])>,
    new_row: Option<(i64, &[Value])>,
) -> Result<Expr, EngineError> {
    match expr {
        Expr::Column {
            table: Some(qual),
            name,
        } if qual.eq_ignore_ascii_case("OLD") => {
            if let Some(pair) = old_row
                && let Some(val) = lookup_row_col(table, pair, name)
            {
                return Ok(value_to_expr(&val));
            }
            Err(EngineError::Execution(format!(
                "no such column: OLD.{name}"
            )))
        }
        Expr::Column {
            table: Some(qual),
            name,
        } if qual.eq_ignore_ascii_case("NEW") => {
            if let Some(pair) = new_row
                && let Some(val) = lookup_row_col(table, pair, name)
            {
                return Ok(value_to_expr(&val));
            }
            Err(EngineError::Execution(format!(
                "no such column: NEW.{name}"
            )))
        }
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Column { .. } | Expr::Raise(_) => {
            Ok(expr.clone())
        }
        Expr::Unary { op, expr: inner } => Ok(Expr::Unary {
            op: *op,
            expr: Box::new(substitute_expr(inner, table, old_row, new_row)?),
        }),
        Expr::Collate {
            expr: inner,
            collation,
        } => Ok(Expr::Collate {
            expr: Box::new(substitute_expr(inner, table, old_row, new_row)?),
            collation: collation.clone(),
        }),
        Expr::Cast {
            expr: inner,
            type_name,
        } => Ok(Expr::Cast {
            expr: Box::new(substitute_expr(inner, table, old_row, new_row)?),
            type_name: type_name.clone(),
        }),
        Expr::Binary { left, op, right } => Ok(Expr::Binary {
            left: Box::new(substitute_expr(left, table, old_row, new_row)?),
            op: *op,
            right: Box::new(substitute_expr(right, table, old_row, new_row)?),
        }),
        Expr::Between {
            expr: inner,
            low,
            high,
            negated,
        } => Ok(Expr::Between {
            expr: Box::new(substitute_expr(inner, table, old_row, new_row)?),
            low: Box::new(substitute_expr(low, table, old_row, new_row)?),
            high: Box::new(substitute_expr(high, table, old_row, new_row)?),
            negated: *negated,
        }),
        Expr::InList {
            expr: inner,
            list,
            negated,
        } => Ok(Expr::InList {
            expr: Box::new(substitute_expr(inner, table, old_row, new_row)?),
            list: list
                .iter()
                .map(|e| substitute_expr(e, table, old_row, new_row))
                .collect::<Result<Vec<_>, _>>()?,
            negated: *negated,
        }),
        Expr::Function {
            name,
            args,
            wildcard,
            distinct,
            filter,
        } => Ok(Expr::Function {
            name: name.clone(),
            args: args
                .iter()
                .map(|e| substitute_expr(e, table, old_row, new_row))
                .collect::<Result<Vec<_>, _>>()?,
            wildcard: *wildcard,
            distinct: *distinct,
            filter: filter
                .as_deref()
                .map(|f| substitute_expr(f, table, old_row, new_row).map(Box::new))
                .transpose()?,
        }),
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => Ok(Expr::Case {
            operand: operand
                .as_deref()
                .map(|o| substitute_expr(o, table, old_row, new_row).map(Box::new))
                .transpose()?,
            when_clauses: when_clauses
                .iter()
                .map(|(w, t)| {
                    Ok((
                        substitute_expr(w, table, old_row, new_row)?,
                        substitute_expr(t, table, old_row, new_row)?,
                    ))
                })
                .collect::<Result<Vec<_>, EngineError>>()?,
            else_clause: else_clause
                .as_deref()
                .map(|e| substitute_expr(e, table, old_row, new_row).map(Box::new))
                .transpose()?,
        }),
        Expr::Like {
            expr: inner,
            pattern,
            escape,
            negated,
            is_glob,
        } => Ok(Expr::Like {
            expr: Box::new(substitute_expr(inner, table, old_row, new_row)?),
            pattern: Box::new(substitute_expr(pattern, table, old_row, new_row)?),
            escape: escape
                .as_deref()
                .map(|e| substitute_expr(e, table, old_row, new_row).map(Box::new))
                .transpose()?,
            negated: *negated,
            is_glob: *is_glob,
        }),
        Expr::ScalarSubquery(q) => Ok(Expr::ScalarSubquery(Box::new(substitute_query(
            q, table, old_row, new_row,
        )?))),
        Expr::Exists { query, negated } => Ok(Expr::Exists {
            query: Box::new(substitute_query(query, table, old_row, new_row)?),
            negated: *negated,
        }),
        Expr::InSubquery {
            expr: inner,
            query,
            negated,
        } => Ok(Expr::InSubquery {
            expr: Box::new(substitute_expr(inner, table, old_row, new_row)?),
            query: Box::new(substitute_query(query, table, old_row, new_row)?),
            negated: *negated,
        }),
        Expr::Window(_) => Ok(expr.clone()),
        Expr::RowValue(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(substitute_expr(item, table, old_row, new_row)?);
            }
            Ok(Expr::RowValue(out))
        }
    }
}

fn substitute_select_item(
    item: &SelectItem,
    table: &TableSchema,
    old_row: Option<(i64, &[Value])>,
    new_row: Option<(i64, &[Value])>,
) -> Result<SelectItem, EngineError> {
    match item {
        SelectItem::Wildcard { .. } => Ok(item.clone()),
        SelectItem::Expr { expr, alias } => Ok(SelectItem::Expr {
            expr: substitute_expr(expr, table, old_row, new_row)?,
            alias: alias.clone(),
        }),
    }
}

fn substitute_table_ref(
    t: &TableRef,
    table: &TableSchema,
    old_row: Option<(i64, &[Value])>,
    new_row: Option<(i64, &[Value])>,
) -> Result<TableRef, EngineError> {
    match t {
        TableRef::Rows { name, rows, alias } => Ok(TableRef::Rows {
            name: name.clone(),
            alias: alias.clone(),
            rows: rows
                .iter()
                .map(|r| {
                    r.iter()
                        .map(|expr| substitute_expr(expr, table, old_row, new_row))
                        .collect()
                })
                .collect::<Result<_, EngineError>>()?,
        }),
        TableRef::Table { .. } => Ok(t.clone()),
        TableRef::Subquery { query, alias } => Ok(TableRef::Subquery {
            query: Box::new(substitute_query(query, table, old_row, new_row)?),
            alias: alias.clone(),
        }),
    }
}

fn substitute_query(
    q: &QueryExpr,
    table: &TableSchema,
    old_row: Option<(i64, &[Value])>,
    new_row: Option<(i64, &[Value])>,
) -> Result<QueryExpr, EngineError> {
    fn sub_body(
        b: &QueryBody,
        table: &TableSchema,
        old_row: Option<(i64, &[Value])>,
        new_row: Option<(i64, &[Value])>,
    ) -> Result<QueryBody, EngineError> {
        match b {
            QueryBody::Select(sel) => {
                let mut s = sel.clone();
                s.columns = s
                    .columns
                    .iter()
                    .map(|i| substitute_select_item(i, table, old_row, new_row))
                    .collect::<Result<Vec<_>, _>>()?;
                s.from = s
                    .from
                    .as_ref()
                    .map(|f| substitute_table_ref(f, table, old_row, new_row))
                    .transpose()?;
                s.filter = s
                    .filter
                    .as_ref()
                    .map(|f| substitute_expr(f, table, old_row, new_row))
                    .transpose()?;
                s.having = s
                    .having
                    .as_ref()
                    .map(|f| substitute_expr(f, table, old_row, new_row))
                    .transpose()?;
                Ok(QueryBody::Select(s))
            }
            QueryBody::Compound { left, op, right } => {
                let mut r = right.clone();
                r.columns = r
                    .columns
                    .iter()
                    .map(|i| substitute_select_item(i, table, old_row, new_row))
                    .collect::<Result<Vec<_>, _>>()?;
                r.filter = r
                    .filter
                    .as_ref()
                    .map(|f| substitute_expr(f, table, old_row, new_row))
                    .transpose()?;
                Ok(QueryBody::Compound {
                    left: Box::new(sub_body(left, table, old_row, new_row)?),
                    op: *op,
                    right: r,
                })
            }
        }
    }
    let mut out = q.clone();
    out.body = sub_body(&q.body, table, old_row, new_row)?;
    Ok(out)
}

fn substitute_stmt(
    stmt: &Statement,
    table: &TableSchema,
    old_row: Option<(i64, &[Value])>,
    new_row: Option<(i64, &[Value])>,
) -> Result<Statement, EngineError> {
    match stmt {
        Statement::Insert {
            with,
            conflict_action,
            table: tgt,
            alias,
            columns,
            source,
            on_conflict,
            returning,
        } => {
            let new_src = match source {
                InsertSource::Values(rows) => InsertSource::Values(
                    rows.iter()
                        .map(|r| {
                            r.iter()
                                .map(|e| substitute_expr(e, table, old_row, new_row))
                                .collect::<Result<Vec<_>, _>>()
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                ),
                InsertSource::Select(q) => {
                    InsertSource::Select(Box::new(substitute_query(q, table, old_row, new_row)?))
                }
                InsertSource::DefaultValues => InsertSource::DefaultValues,
            };
            Ok(Statement::Insert {
                with: with.clone(),
                conflict_action: *conflict_action,
                table: tgt.clone(),
                alias: alias.clone(),
                columns: columns.clone(),
                source: new_src,
                on_conflict: on_conflict.clone(),
                returning: returning
                    .iter()
                    .map(|i| substitute_select_item(i, table, old_row, new_row))
                    .collect::<Result<Vec<_>, _>>()?,
            })
        }
        Statement::Update {
            with,
            conflict_action,
            table: tgt,
            alias,
            assignments,
            from,
            joins,
            filter,
            returning,
        } => Ok(Statement::Update {
            with: with.clone(),
            conflict_action: *conflict_action,
            table: tgt.clone(),
            alias: alias.clone(),
            assignments: assignments
                .iter()
                .map(|(c, e)| Ok((c.clone(), substitute_expr(e, table, old_row, new_row)?)))
                .collect::<Result<Vec<_>, EngineError>>()?,
            from: from
                .as_ref()
                .map(|f| substitute_table_ref(f, table, old_row, new_row))
                .transpose()?,
            joins: joins.clone(),
            filter: filter
                .as_ref()
                .map(|f| substitute_expr(f, table, old_row, new_row))
                .transpose()?,
            returning: returning
                .iter()
                .map(|i| substitute_select_item(i, table, old_row, new_row))
                .collect::<Result<Vec<_>, _>>()?,
        }),
        Statement::Delete {
            with,
            table: tgt,
            filter,
            returning,
        } => Ok(Statement::Delete {
            with: with.clone(),
            table: tgt.clone(),
            filter: filter
                .as_ref()
                .map(|f| substitute_expr(f, table, old_row, new_row))
                .transpose()?,
            returning: returning
                .iter()
                .map(|i| substitute_select_item(i, table, old_row, new_row))
                .collect::<Result<Vec<_>, _>>()?,
        }),
        Statement::Select(q) => Ok(Statement::Select(Box::new(substitute_query(
            q, table, old_row, new_row,
        )?))),
        _ => Ok(stmt.clone()),
    }
}

pub(super) fn view_schema(view_name: &str, view_cols: &[String]) -> TableSchema {
    TableSchema {
        name: view_name.to_owned(),
        root_page: sqlite_storage::PageId::new(1).expect("page 1 is valid"),
        columns: view_cols
            .iter()
            .map(|col_name| crate::schema::ColumnSchema {
                name: col_name.clone(),
                data_type: String::new(),
                affinity: sqlite_types::Affinity::Blob,
                primary_key: false,
                pk_ordinal: 0,
                not_null: false,
                unique: false,
                default_value: Value::Null,
                default_expr: None,
                default_sql: None,
                collation: sqlite_types::Collation::Binary,
                is_rowid_alias: false,
                generated: None,
            })
            .collect(),
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        strict: false,
        without_rowid: false,
        autoincrement: false,
        without_rowid_layout: None,
        gen_eval_order: Vec::new(),
        raw_sql: String::new(),
    }
}
