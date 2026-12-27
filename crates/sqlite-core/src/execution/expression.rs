//! Expression evaluation with SQLite three-valued logic and comparison semantics.

use std::borrow::Cow;
use std::cell::Cell;
use std::cmp::Ordering;

use sqlite_types::{Affinity, BorrowedRecord, Collation, Value, ValueRef};

use crate::execution::EngineError;
use crate::schema::table::{apply_value_affinity, real_to_exact_i64};
use crate::schema::{BoundColumn, ColumnSchema};
use crate::sql::{BinaryOp, Expr, Literal, UnaryOp};

std::thread_local! {
    static SESSION_COUNTERS: Cell<(i64, usize)> = const { Cell::new((0, 0)) };
}

/// Sets the thread-local `(last_insert_rowid, changes)` counters for SQL scalar evaluation.
pub(crate) fn with_session_counters<R>(
    last_insert_rowid: i64,
    changes: usize,
    f: impl FnOnce() -> R,
) -> R {
    struct Reset((i64, usize));
    impl Drop for Reset {
        fn drop(&mut self) {
            SESSION_COUNTERS.with(|c| c.set(self.0));
        }
    }
    let prev = SESSION_COUNTERS.with(|c| c.replace((last_insert_rowid, changes)));
    let _reset = Reset(prev);
    f()
}

/// Borrowed or owned evaluated SQL value used to avoid allocating intermediate `Value`s.
#[derive(Debug, Clone)]
pub(crate) enum EvalVal<'a> {
    Borrowed(ValueRef<'a>),
    Owned(Value),
    /// Ephemeral SQLite subtype J. Materializing a Value clears the tag.
    Json(Value),
}

impl EvalVal<'_> {
    #[inline]
    pub(crate) fn as_ref(&self) -> ValueRef<'_> {
        match self {
            Self::Borrowed(v) => *v,
            Self::Json(v) | Self::Owned(v) => v.as_ref(),
        }
    }

    #[inline]
    pub(crate) fn into_owned(self) -> Value {
        match self {
            Self::Borrowed(v) => v.to_owned(),
            Self::Json(v) | Self::Owned(v) => v,
        }
    }

    #[inline]
    pub(crate) fn into_owned_counted(self, owned_allocs: &mut u64) -> Value {
        match self {
            Self::Borrowed(v) => {
                if matches!(v, ValueRef::Text(_) | ValueRef::Blob(_)) {
                    *owned_allocs = owned_allocs.saturating_add(1);
                }
                v.to_owned()
            }
            Self::Json(v) | Self::Owned(v) => {
                if matches!(v, Value::Text(_) | Value::Blob(_)) {
                    *owned_allocs = owned_allocs.saturating_add(1);
                }
                v
            }
        }
    }
}

/// Shared borrowed column access over either a materialized slice or a lazy record.
pub(crate) trait BorrowedRowAccess<'a> {
    fn col_ref(&self, idx: usize) -> Result<ValueRef<'a>, EngineError>;
}

impl<'a> BorrowedRowAccess<'a> for &'a [Value] {
    #[inline]
    fn col_ref(&self, idx: usize) -> Result<ValueRef<'a>, EngineError> {
        Ok(self.get(idx).map_or(ValueRef::Null, Value::as_ref))
    }
}

/// Zero-copy lazy row view backed by [`BorrowedRecord`], B-tree `rowid` alias resolution,
/// and schema `DEFAULT` fallback for short pre-`ADD COLUMN` records.
pub(crate) struct LazyTableRow<'buf, 'scratch, 'schema, 'm> {
    rowid: i64,
    rowid_alias_index: Option<usize>,
    record: BorrowedRecord<'buf, 'scratch>,
    row_columns: &'schema [BoundColumn],
    values_decoded: &'m Cell<u64>,
}

impl<'buf, 'scratch, 'schema, 'm> LazyTableRow<'buf, 'scratch, 'schema, 'm> {
    #[inline]
    pub(crate) const fn new(
        rowid: i64,
        rowid_alias_index: Option<usize>,
        record: BorrowedRecord<'buf, 'scratch>,
        row_columns: &'schema [BoundColumn],
        values_decoded: &'m Cell<u64>,
    ) -> Self {
        Self {
            rowid,
            rowid_alias_index,
            record,
            row_columns,
            values_decoded,
        }
    }
}

impl<'a, 'buf, 'schema> BorrowedRowAccess<'a> for LazyTableRow<'buf, '_, 'schema, '_>
where
    'buf: 'a,
    'schema: 'a,
{
    #[inline]
    fn col_ref(&self, idx: usize) -> Result<ValueRef<'a>, EngineError> {
        if self.rowid_alias_index == Some(idx) {
            return Ok(ValueRef::Integer(self.rowid));
        }
        let val = self
            .record
            .get_column(idx)
            .map_err(|err| EngineError::Execution(format!("corrupt record column {idx}: {err}")))?;
        self.values_decoded
            .set(self.values_decoded.get().saturating_add(1));
        match val {
            Some(v) => Ok(v),
            None => Ok(self
                .row_columns
                .get(idx)
                .map_or(ValueRef::Null, |bc| bc.column.default_value.as_ref())),
        }
    }
}

/// Zero-copy lazy row view backed by a covering index's [`BorrowedRecord`].
pub(crate) struct LazyIndexRow<'buf, 'scratch, 'schema, 'm> {
    record: BorrowedRecord<'buf, 'scratch>,
    col_to_index_pos: &'schema [Option<usize>],
    rowid_alias_index: Option<usize>,
    rowid_pos: usize,
    values_decoded: &'m Cell<u64>,
}

impl<'buf, 'scratch, 'schema, 'm> LazyIndexRow<'buf, 'scratch, 'schema, 'm> {
    #[inline]
    pub(crate) const fn new(
        record: BorrowedRecord<'buf, 'scratch>,
        col_to_index_pos: &'schema [Option<usize>],
        rowid_alias_index: Option<usize>,
        rowid_pos: usize,
        values_decoded: &'m Cell<u64>,
    ) -> Self {
        Self {
            record,
            col_to_index_pos,
            rowid_alias_index,
            rowid_pos,
            values_decoded,
        }
    }
}

impl<'a, 'buf, 'schema> BorrowedRowAccess<'a> for LazyIndexRow<'buf, '_, 'schema, '_>
where
    'buf: 'a,
    'schema: 'a,
{
    #[inline]
    fn col_ref(&self, idx: usize) -> Result<ValueRef<'a>, EngineError> {
        let pos = if self.rowid_alias_index == Some(idx) {
            self.rowid_pos
        } else if let Some(Some(pos)) = self.col_to_index_pos.get(idx).copied() {
            pos
        } else {
            return Ok(ValueRef::Null);
        };
        let val = self
            .record
            .get_column(pos)
            .map_err(|err| EngineError::Execution(format!("corrupt index record {pos}: {err}")))?;
        self.values_decoded
            .set(self.values_decoded.get().saturating_add(1));
        Ok(val.unwrap_or(ValueRef::Null))
    }
}

/// Pre-computed aggregate result bound to an aggregate [`Expr::Function`] AST node.
#[derive(Debug, Clone, Copy)]
pub struct AggregateBinding<'a> {
    /// Aggregate AST expression as written in SQL.
    pub expr: &'a Expr,
    /// Computed value for the current group.
    pub value: &'a Value,
}

/// Outer query row frame visible to correlated subqueries.
#[derive(Clone, Copy)]
pub(crate) struct OuterFrame<'a> {
    /// Bound columns of the outer query scope.
    pub columns: &'a [BoundColumn],
    /// Materialized row values for the current outer row.
    pub row: &'a [Value],
}

/// Callback interface implemented by the query executor to evaluate subqueries.
pub(crate) trait SubqueryDriver {
    fn eval_scalar(
        &mut self,
        query: &crate::sql::QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<Value, EngineError>;
    fn eval_exists(
        &mut self,
        query: &crate::sql::QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<bool, EngineError>;
    fn eval_in_subquery(
        &mut self,
        query: &crate::sql::QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<(Vec<Value>, Option<Affinity>, Collation), EngineError>;
    fn eval_row_scalar(
        &mut self,
        query: &crate::sql::QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<Option<Vec<Value>>, EngineError>;
    fn eval_in_row_subquery(
        &mut self,
        query: &crate::sql::QueryExpr,
        outer: &[OuterFrame<'_>],
    ) -> Result<(usize, Vec<Vec<Value>>), EngineError>;
}

/// Active subquery driver and enclosing outer row frames.
pub(crate) struct SubqueryEnv<'d, 'o> {
    pub driver: &'d mut dyn SubqueryDriver,
    pub outer: &'o [OuterFrame<'o>],
}

impl<'o> SubqueryEnv<'_, 'o> {
    pub(crate) fn reborrow(&mut self) -> SubqueryEnv<'_, 'o> {
        SubqueryEnv {
            driver: self.driver,
            outer: self.outer,
        }
    }
}

#[derive(Clone, Copy)]
enum ColumnScope<'a> {
    Plain(&'a [ColumnSchema]),
    Bound(&'a [BoundColumn]),
}

/// Evaluates an [`Expr`] against a single-table row of column values and optional projection aliases.
///
/// # Errors
/// Returns [`EngineError::Execution`] if a referenced column name cannot be resolved.
#[cfg(test)]
pub fn eval_expr(
    expr: &Expr,
    columns: &[ColumnSchema],
    row: &[Value],
    aliases: &[(&str, &Value)],
) -> Result<Value, EngineError> {
    eval_expr_with_params(expr, columns, row, aliases, &[])
}

/// Evaluates an [`Expr`] against a single-table row, aliases, and bound SQL parameters.
///
/// # Errors
/// Returns [`EngineError::Execution`] if a referenced column name cannot be resolved.
pub fn eval_expr_with_params(
    expr: &Expr,
    columns: &[ColumnSchema],
    row: &[Value],
    aliases: &[(&str, &Value)],
    params: &[Value],
) -> Result<Value, EngineError> {
    eval_expr_in_scope(
        expr,
        ColumnScope::Plain(columns),
        &row,
        aliases,
        &[],
        params,
        None,
    )
    .map(EvalVal::into_owned)
}

struct NoSubqueryDriver;

impl SubqueryDriver for NoSubqueryDriver {
    fn eval_scalar(
        &mut self,
        _: &crate::sql::QueryExpr,
        _: &[OuterFrame<'_>],
    ) -> Result<Value, EngineError> {
        Err(EngineError::Execution(
            "subquery not allowed in index bound".to_owned(),
        ))
    }

    fn eval_exists(
        &mut self,
        _: &crate::sql::QueryExpr,
        _: &[OuterFrame<'_>],
    ) -> Result<bool, EngineError> {
        Err(EngineError::Execution(
            "subquery not allowed in index bound".to_owned(),
        ))
    }

    fn eval_in_subquery(
        &mut self,
        _: &crate::sql::QueryExpr,
        _: &[OuterFrame<'_>],
    ) -> Result<(Vec<Value>, Option<Affinity>, Collation), EngineError> {
        Err(EngineError::Execution(
            "subquery not allowed in index bound".to_owned(),
        ))
    }

    fn eval_row_scalar(
        &mut self,
        _: &crate::sql::QueryExpr,
        _: &[OuterFrame<'_>],
    ) -> Result<Option<Vec<Value>>, EngineError> {
        Err(EngineError::Execution(
            "subquery not allowed in index bound".to_owned(),
        ))
    }

    fn eval_in_row_subquery(
        &mut self,
        _: &crate::sql::QueryExpr,
        _: &[OuterFrame<'_>],
    ) -> Result<(usize, Vec<Vec<Value>>), EngineError> {
        Err(EngineError::Execution(
            "subquery not allowed in index bound".to_owned(),
        ))
    }
}

pub(crate) fn eval_expr_with_outer(
    expr: &Expr,
    outer: &[OuterFrame<'_>],
    params: &[Value],
) -> Result<Value, EngineError> {
    if outer.is_empty() {
        return eval_expr_with_params(expr, &[], &[], &[], params);
    }
    let mut driver = NoSubqueryDriver;
    let empty_row: &[Value] = &[];
    eval_expr_in_scope(
        expr,
        ColumnScope::Plain(&[]),
        &empty_row,
        &[],
        &[],
        params,
        Some(SubqueryEnv {
            driver: &mut driver,
            outer,
        }),
    )
    .map(EvalVal::into_owned)
}

/// Evaluates an [`Expr`] against bound multi-table columns, projection aliases, aggregate
/// bindings, and bound SQL parameters.
///
/// # Errors
/// Returns [`EngineError::Execution`] if a column reference is unresolved/ambiguous or an
/// aggregate function has no computed binding.
pub fn eval_bound_expr_with_params(
    expr: &Expr,
    columns: &[BoundColumn],
    row: &[Value],
    aliases: &[(&str, &Value)],
    aggregates: &[AggregateBinding<'_>],
    params: &[Value],
) -> Result<Value, EngineError> {
    eval_expr_in_scope(
        expr,
        ColumnScope::Bound(columns),
        &row,
        aliases,
        aggregates,
        params,
        None,
    )
    .map(EvalVal::into_owned)
}

/// Evaluates an [`Expr`] in bound column scope with an active [`SubqueryEnv`].
pub(crate) fn eval_bound_expr_with_sq(
    expr: &Expr,
    columns: &[BoundColumn],
    row: &[Value],
    aliases: &[(&str, &Value)],
    aggregates: &[AggregateBinding<'_>],
    params: &[Value],
    sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<Value, EngineError> {
    eval_expr_in_scope(
        expr,
        ColumnScope::Bound(columns),
        &row,
        aliases,
        aggregates,
        params,
        sq,
    )
    .map(EvalVal::into_owned)
}

/// Evaluates an [`Expr`] in bound column scope against any [`BorrowedRowAccess`] without
/// forcing owned column copies when not needed.
pub(crate) fn eval_bound_expr_ref<'a, R: BorrowedRowAccess<'a>>(
    expr: &'a Expr,
    columns: &[BoundColumn],
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
) -> Result<EvalVal<'a>, EngineError> {
    eval_expr_in_scope(
        expr,
        ColumnScope::Bound(columns),
        row,
        aliases,
        aggregates,
        params,
        None,
    )
}

/// Evaluates an [`Expr`] in bound column scope against any [`BorrowedRowAccess`] with an active [`SubqueryEnv`].
pub(crate) fn eval_bound_expr_ref_with_sq<'a, R: BorrowedRowAccess<'a>>(
    expr: &'a Expr,
    columns: &[BoundColumn],
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    eval_expr_in_scope(
        expr,
        ColumnScope::Bound(columns),
        row,
        aliases,
        aggregates,
        params,
        sq,
    )
}

/// Marks `needed[idx] = true` for every column in `columns` referenced by `expr`.
pub(crate) fn collect_expr_required_cols(
    expr: &Expr,
    columns: &[BoundColumn],
    needed: &mut [bool],
) -> Result<(), EngineError> {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Raise(_) => Ok(()),
        Expr::Column { table, name } => {
            let idx = resolve_bound_column_index(table.as_deref(), name, columns)?;
            if let Some(slot) = needed.get_mut(idx) {
                *slot = true;
            }
            Ok(())
        }
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } => {
            collect_expr_required_cols(expr, columns, needed)
        }
        Expr::Binary { left, right, .. } => {
            collect_expr_required_cols(left, columns, needed)?;
            collect_expr_required_cols(right, columns, needed)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_expr_required_cols(expr, columns, needed)?;
            collect_expr_required_cols(low, columns, needed)?;
            collect_expr_required_cols(high, columns, needed)
        }
        Expr::InList { expr, list, .. } => {
            collect_expr_required_cols(expr, columns, needed)?;
            for item in list {
                collect_expr_required_cols(item, columns, needed)?;
            }
            Ok(())
        }
        Expr::InSubquery { expr, .. } => {
            collect_expr_required_cols(expr, columns, needed)?;
            needed.fill(true);
            Ok(())
        }
        Expr::Exists { .. } | Expr::ScalarSubquery(_) | Expr::Window(_) => {
            needed.fill(true);
            Ok(())
        }
        Expr::Function { args, filter, .. } => {
            for arg in args {
                collect_expr_required_cols(arg, columns, needed)?;
            }
            if let Some(pred) = filter {
                collect_expr_required_cols(pred, columns, needed)?;
            }
            Ok(())
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op) = operand {
                collect_expr_required_cols(op, columns, needed)?;
            }
            for (w, t) in when_clauses {
                collect_expr_required_cols(w, columns, needed)?;
                collect_expr_required_cols(t, columns, needed)?;
            }
            if let Some(el) = else_clause {
                collect_expr_required_cols(el, columns, needed)?;
            }
            Ok(())
        }
        Expr::Cast { expr, .. } => collect_expr_required_cols(expr, columns, needed),
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            collect_expr_required_cols(expr, columns, needed)?;
            collect_expr_required_cols(pattern, columns, needed)?;
            if let Some(esc) = escape {
                collect_expr_required_cols(esc, columns, needed)?;
            }
            Ok(())
        }
        Expr::RowValue(items) => {
            for item in items {
                collect_expr_required_cols(item, columns, needed)?;
            }
            Ok(())
        }
    }
}

/// Computes `max_required_record_cols` (`Some(max_idx + 1)`) ignoring any `INTEGER PRIMARY KEY`
/// rowid alias column whose value comes directly from B-tree `cell.rowid`.
pub(crate) fn max_record_cols_needed(needed: &[bool], rowid_alias_idx: Option<usize>) -> usize {
    let mut max_col = None;
    for (idx, &req) in needed.iter().enumerate() {
        if req && rowid_alias_idx != Some(idx) {
            max_col = Some(idx + 1);
        }
    }
    max_col.unwrap_or(0)
}

#[allow(clippy::too_many_lines)]
fn eval_expr_in_scope<'a, R: BorrowedRowAccess<'a>>(
    expr: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    match expr {
        Expr::Literal(lit) => Ok(EvalVal::Borrowed(eval_literal_ref(lit))),
        Expr::Parameter { index, .. } => Ok(EvalVal::Borrowed(
            params.get(*index).map_or(ValueRef::Null, Value::as_ref),
        )),
        Expr::Column { table, name } => {
            resolve_column_ref(table.as_deref(), name, columns, row, aliases, sq)
        }
        Expr::Function {
            name,
            args,
            wildcard,
            filter,
            ..
        } => {
            for binding in aggregates {
                if binding.expr == expr {
                    if name.eq_ignore_ascii_case("json_group_array")
                        || name.eq_ignore_ascii_case("json_group_object")
                    {
                        return Ok(EvalVal::Json(binding.value.clone()));
                    }
                    return Ok(EvalVal::Borrowed(binding.value.as_ref()));
                }
            }
            if *wildcard || filter.is_some() {
                return Err(EngineError::Execution(format!(
                    "unbound function/aggregate expression: {expr:?}"
                )));
            }
            eval_scalar_function(name, args, columns, row, aliases, aggregates, params, sq)
        }
        Expr::Raise(action) => Err(crate::execution::executor::trigger_record_raise(action)),
        Expr::Window(_) => {
            for binding in aggregates {
                if binding.expr == expr {
                    return Ok(EvalVal::Borrowed(binding.value.as_ref()));
                }
            }
            Err(EngineError::Execution(format!(
                "unbound window expression: {expr:?}"
            )))
        }
        Expr::Unary { op, expr } => {
            eval_unary(*op, expr, columns, row, aliases, aggregates, params, sq)
        }
        Expr::Collate { expr, collation } => {
            let _ = crate::schema::table::parse_collation_name(
                Some(collation.as_str()),
                sqlite_types::Collation::Binary,
            )?;
            eval_expr_in_scope(expr, columns, row, aliases, aggregates, params, sq)
        }
        Expr::Binary { left, op, right } => eval_binary(
            left, *op, right, columns, row, aliases, aggregates, params, sq,
        ),
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => eval_between(
            expr, low, high, *negated, columns, row, aliases, aggregates, params, sq,
        ),
        Expr::InList {
            expr,
            list,
            negated,
        } => eval_in_list(
            expr, list, *negated, columns, row, aliases, aggregates, params, sq,
        ),
        Expr::InSubquery {
            expr,
            query,
            negated,
        } => eval_in_subquery(
            expr, query, *negated, columns, row, aliases, aggregates, params, sq,
        ),
        Expr::Exists { query, negated } => {
            let Some(env) = sq else {
                return Err(EngineError::Execution(
                    "subquery evaluation context is unavailable".to_owned(),
                ));
            };
            let local_row = materialize_local_outer_row(columns, row)?;
            let mut frames: Vec<OuterFrame<'_>> = env.outer.to_vec();
            if let ColumnScope::Bound(cols) = columns
                && !cols.is_empty()
            {
                frames.push(OuterFrame {
                    columns: cols,
                    row: &local_row,
                });
            }
            let exists = env.driver.eval_exists(query, &frames)?;
            Ok(EvalVal::Owned(Value::Integer(i64::from(exists ^ *negated))))
        }
        Expr::ScalarSubquery(query) => {
            let Some(env) = sq else {
                return Err(EngineError::Execution(
                    "subquery evaluation context is unavailable".to_owned(),
                ));
            };
            let local_row = materialize_local_outer_row(columns, row)?;
            let mut frames: Vec<OuterFrame<'_>> = env.outer.to_vec();
            if let ColumnScope::Bound(cols) = columns
                && !cols.is_empty()
            {
                frames.push(OuterFrame {
                    columns: cols,
                    row: &local_row,
                });
            }
            Ok(EvalVal::Owned(env.driver.eval_scalar(query, &frames)?))
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => eval_case(
            operand.as_deref(),
            when_clauses,
            else_clause.as_deref(),
            columns,
            row,
            aliases,
            aggregates,
            params,
            sq,
        ),
        Expr::Cast { expr, type_name } => {
            let val = eval_expr_in_scope(expr, columns, row, aliases, aggregates, params, sq)?;
            if matches!(val, EvalVal::Json(_)) && type_name.eq_ignore_ascii_case("TEXT") {
                return Ok(val);
            }
            Ok(EvalVal::Owned(eval_cast_value(val.as_ref(), type_name)))
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            negated,
            is_glob,
        } => eval_like_or_glob(
            expr,
            pattern,
            escape.as_deref(),
            *negated,
            *is_glob,
            columns,
            row,
            aliases,
            aggregates,
            params,
            sq,
        ),
        Expr::RowValue(_) => Err(EngineError::Execution("row value misused".to_owned())),
    }
}

fn materialize_local_outer_row<'a, R: BorrowedRowAccess<'a>>(
    columns: ColumnScope<'_>,
    row: &R,
) -> Result<Vec<Value>, EngineError> {
    let mut local_row = Vec::new();
    if let ColumnScope::Bound(cols) = columns
        && !cols.is_empty()
    {
        local_row.reserve(cols.len());
        for i in 0..cols.len() {
            local_row.push(EvalVal::Borrowed(row.col_ref(i)?).into_owned());
        }
    }
    Ok(local_row)
}

/// Evaluates SQLite `CHECK (<expr>)` semantics: `NULL` passes, numeric `0`/`0.0` (including
/// `'0'`, `'0.0'`, `'abc'`, `X'00'`) fails, non-zero passes.
#[must_use]
pub(crate) fn check_constraint_passes(value: ValueRef<'_>) -> bool {
    match value {
        ValueRef::Null => true,
        ValueRef::Integer(n) => n != 0,
        ValueRef::Real(f) => f != 0.0,
        ValueRef::Text(s) => parse_prefix_f64(s.trim_start()).is_some_and(|(f, _)| f != 0.0),
        ValueRef::Blob(b) => {
            let s = String::from_utf8_lossy(b);
            parse_prefix_f64(s.trim_start()).is_some_and(|(f, _)| f != 0.0)
        }
    }
}

/// Converts a SQL value to a boolean for `WHERE` filtering (`NULL` and `0` are falsy).
#[must_use]
pub fn is_truthy(value: &Value) -> bool {
    sql_bool_ref(value.as_ref()) == Some(true)
}

#[inline]
pub(crate) fn is_truthy_ref(value: ValueRef<'_>) -> bool {
    sql_bool_ref(value) == Some(true)
}

fn eval_literal_ref(lit: &Literal) -> ValueRef<'_> {
    match lit {
        Literal::Null => ValueRef::Null,
        Literal::Integer(i) => ValueRef::Integer(*i),
        Literal::Real(f) => ValueRef::Real(*f),
        Literal::Text(s) => ValueRef::Text(s.as_str()),
        Literal::Blob(b) => ValueRef::Blob(b.as_slice()),
    }
}

fn resolve_column_ref<'a, R: BorrowedRowAccess<'a>>(
    table: Option<&str>,
    name: &str,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    if table.is_none()
        && let Some((_, val)) = aliases
            .iter()
            .find(|(alias, _)| alias.eq_ignore_ascii_case(name))
    {
        return Ok(EvalVal::Borrowed(val.as_ref()));
    }
    match columns {
        ColumnScope::Plain(cols) => {
            if let Some(idx) = cols
                .iter()
                .position(|col| col.name.eq_ignore_ascii_case(name))
            {
                return Ok(EvalVal::Borrowed(row.col_ref(idx)?));
            }
        }
        ColumnScope::Bound(cols) => match resolve_bound_column_index(table, name, cols) {
            Ok(idx) => {
                let v = row.col_ref(idx)?;
                if cols[idx].json_value
                    && matches!(row.col_ref(idx + 1)?, ValueRef::Text("array" | "object"))
                    && let ValueRef::Text(t) = v
                {
                    return Ok(EvalVal::Json(Value::Text(t.to_owned())));
                }
                return Ok(EvalVal::Borrowed(v));
            }
            Err(err) => {
                if let Some(env) = sq {
                    for frame in env.outer.iter().rev() {
                        if let Ok(idx) = resolve_bound_column_index(table, name, frame.columns) {
                            return Ok(EvalVal::Owned(frame.row[idx].clone()));
                        }
                    }
                }
                return Err(err);
            }
        },
    }
    if let Some(env) = sq {
        for frame in env.outer.iter().rev() {
            if let Ok(idx) = resolve_bound_column_index(table, name, frame.columns) {
                return Ok(EvalVal::Owned(frame.row[idx].clone()));
            }
        }
    }
    Err(EngineError::Execution(format!(
        "unresolved column reference '{name}'"
    )))
}

/// Resolves a direct column index in [`BoundColumn`] slice scope for fast repeated row reads.
pub(crate) fn resolve_bound_column_index(
    table: Option<&str>,
    name: &str,
    cols: &[BoundColumn],
) -> Result<usize, EngineError> {
    if let Some(qual) = table {
        if let Some(idx) = cols.iter().position(|col| {
            col.qualifier.eq_ignore_ascii_case(qual) && col.column.name.eq_ignore_ascii_case(name)
        }) {
            return Ok(idx);
        }
    } else {
        let mut matched = None;
        for (idx, col) in cols.iter().enumerate() {
            if col.column.name.eq_ignore_ascii_case(name) {
                if matched.is_some() {
                    return Err(EngineError::Execution(format!(
                        "ambiguous column name '{name}'"
                    )));
                }
                matched = Some(idx);
            }
        }
        if let Some(idx) = matched {
            return Ok(idx);
        }
    }
    Err(EngineError::Execution(format!(
        "unresolved column reference '{name}'"
    )))
}

#[allow(clippy::too_many_arguments)]
fn eval_unary<'a, R: BorrowedRowAccess<'a>>(
    op: UnaryOp,
    inner: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    let val = eval_expr_in_scope(inner, columns, row, aliases, aggregates, params, sq)?;
    Ok(EvalVal::Borrowed(match op {
        UnaryOp::IsNull => ValueRef::Integer(i64::from(matches!(val.as_ref(), ValueRef::Null))),
        UnaryOp::IsNotNull => ValueRef::Integer(i64::from(!matches!(val.as_ref(), ValueRef::Null))),
        UnaryOp::Not => match sql_bool_ref(val.as_ref()) {
            None => ValueRef::Null,
            Some(flag) => ValueRef::Integer(i64::from(!flag)),
        },
        UnaryOp::BitNot => match val.as_ref() {
            ValueRef::Null => ValueRef::Null,
            v => ValueRef::Integer(!cast_to_i64(v)),
        },
        UnaryOp::Negate => return Ok(negate_value_ref(val.as_ref())),
    }))
}

fn negate_value_ref(val: ValueRef<'_>) -> EvalVal<'static> {
    EvalVal::Borrowed(match val {
        ValueRef::Null => ValueRef::Null,
        ValueRef::Integer(i) => i
            .checked_neg()
            .map_or_else(|| ValueRef::Real(-int_to_f64(i)), ValueRef::Integer),
        ValueRef::Real(f) => ValueRef::Real(-f),
        other => match parse_numeric_ref(other) {
            Some(Numeric::Int(i)) => ValueRef::Integer(i.wrapping_neg()),
            Some(Numeric::Float(f)) => ValueRef::Real(-f),
            None => ValueRef::Integer(0),
        },
    })
}

#[allow(clippy::too_many_arguments)]
enum RowOperand {
    Values(Vec<Value>),
    EmptySubquery,
}

#[allow(clippy::too_many_arguments)]
fn eval_row_operand<'a, R: BorrowedRowAccess<'a>>(
    expr: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<RowOperand, EngineError> {
    match expr {
        Expr::RowValue(items) => {
            let mut vals = Vec::with_capacity(items.len());
            for item in items {
                vals.push(
                    eval_expr_in_scope(
                        item,
                        columns,
                        row,
                        aliases,
                        aggregates,
                        params,
                        sq.as_mut().map(SubqueryEnv::reborrow),
                    )?
                    .into_owned(),
                );
            }
            Ok(RowOperand::Values(vals))
        }
        Expr::ScalarSubquery(query) => {
            let Some(env) = sq else {
                return Err(EngineError::Execution(
                    "subquery evaluation context is unavailable".to_owned(),
                ));
            };
            let local_row = materialize_local_outer_row(columns, row)?;
            let mut frames: Vec<OuterFrame<'_>> = env.outer.to_vec();
            if let ColumnScope::Bound(cols) = columns
                && !cols.is_empty()
            {
                frames.push(OuterFrame {
                    columns: cols,
                    row: &local_row,
                });
            }
            match env.driver.eval_row_scalar(query, &frames)? {
                Some(vals) => Ok(RowOperand::Values(vals)),
                None => Ok(RowOperand::EmptySubquery),
            }
        }
        other => {
            let v = eval_expr_in_scope(other, columns, row, aliases, aggregates, params, sq)?
                .into_owned();
            Ok(RowOperand::Values(vec![v]))
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn eval_binary<'a, R: BorrowedRowAccess<'a>>(
    left: &'a Expr,
    op: BinaryOp,
    right: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    if op == BinaryOp::And {
        return eval_and(left, right, columns, row, aliases, aggregates, params, sq);
    }
    if op == BinaryOp::Or {
        return eval_or(left, right, columns, row, aliases, aggregates, params, sq);
    }

    let is_cmp_op = matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::Neq
            | BinaryOp::Lt
            | BinaryOp::Lte
            | BinaryOp::Gt
            | BinaryOp::Gte
            | BinaryOp::Is
            | BinaryOp::IsNot
    );
    if is_cmp_op && (matches!(left, Expr::RowValue(_)) || matches!(right, Expr::RowValue(_))) {
        let lhs_vals = eval_row_operand(
            left,
            columns,
            row,
            aliases,
            aggregates,
            params,
            sq.as_mut().map(SubqueryEnv::reborrow),
        )?;
        let rhs_vals = eval_row_operand(right, columns, row, aliases, aggregates, params, sq)?;
        let (lhs_vals, rhs_vals) = match (lhs_vals, rhs_vals) {
            (RowOperand::Values(l), RowOperand::Values(r)) => (l, r),
            (RowOperand::Values(l), RowOperand::EmptySubquery) => {
                let len = l.len();
                (l, vec![Value::Null; len])
            }
            (RowOperand::EmptySubquery, RowOperand::Values(r)) => {
                let len = r.len();
                (vec![Value::Null; len], r)
            }
            (RowOperand::EmptySubquery, RowOperand::EmptySubquery) => {
                return Ok(EvalVal::Borrowed(ValueRef::Null));
            }
        };
        let res = crate::execution::row_value::compare_row_values(op, &lhs_vals, &rhs_vals)?;
        return Ok(EvalVal::Owned(res));
    }

    let lhs = eval_expr_in_scope(
        left,
        columns,
        row,
        aliases,
        aggregates,
        params,
        sq.as_mut().map(SubqueryEnv::reborrow),
    )?;
    let rhs = eval_expr_in_scope(right, columns, row, aliases, aggregates, params, sq)?;

    if op == BinaryOp::Concat {
        let res = crate::execution::scalars::eval_concat(&lhs.into_owned(), &rhs.into_owned());
        return Ok(EvalVal::Owned(res));
    }

    if is_cmp_op {
        let aff_l = expr_affinity(left, columns);
        let aff_r = expr_affinity(right, columns);
        let collation = binary_compare_collation(left, right, columns)?;
        let (lhs, rhs) = apply_comparison_affinity_ref(lhs, aff_l, rhs, aff_r);
        let lhs_r = lhs.as_ref();
        let rhs_r = rhs.as_ref();

        if op == BinaryOp::Is {
            return Ok(EvalVal::Borrowed(ValueRef::Integer(i64::from(
                lhs_r.sqlite_cmp_collation(rhs_r, collation) == Ordering::Equal,
            ))));
        }
        if op == BinaryOp::IsNot {
            return Ok(EvalVal::Borrowed(ValueRef::Integer(i64::from(
                lhs_r.sqlite_cmp_collation(rhs_r, collation) != Ordering::Equal,
            ))));
        }
        if matches!(lhs_r, ValueRef::Null) || matches!(rhs_r, ValueRef::Null) {
            return Ok(EvalVal::Borrowed(ValueRef::Null));
        }
        let cmp = lhs_r.sqlite_cmp_collation(rhs_r, collation);
        return Ok(EvalVal::Borrowed(match op {
            BinaryOp::Eq => ValueRef::Integer(i64::from(cmp == Ordering::Equal)),
            BinaryOp::Neq => ValueRef::Integer(i64::from(cmp != Ordering::Equal)),
            BinaryOp::Lt => ValueRef::Integer(i64::from(cmp == Ordering::Less)),
            BinaryOp::Lte => ValueRef::Integer(i64::from(cmp != Ordering::Greater)),
            BinaryOp::Gt => ValueRef::Integer(i64::from(cmp == Ordering::Greater)),
            BinaryOp::Gte => ValueRef::Integer(i64::from(cmp != Ordering::Less)),
            _ => unreachable!("non-comparison operator"),
        }));
    }

    if matches!(lhs.as_ref(), ValueRef::Null) || matches!(rhs.as_ref(), ValueRef::Null) {
        return Ok(EvalVal::Borrowed(ValueRef::Null));
    }

    Ok(EvalVal::Borrowed(eval_arithmetic_ref(
        lhs.as_ref(),
        op,
        rhs.as_ref(),
    )))
}

#[allow(clippy::too_many_arguments)]
fn eval_between<'a, R: BorrowedRowAccess<'a>>(
    subject: &'a Expr,
    low: &'a Expr,
    high: &'a Expr,
    negated: bool,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    if matches!(subject, Expr::RowValue(_))
        || matches!(low, Expr::RowValue(_))
        || matches!(high, Expr::RowValue(_))
    {
        let sub_op = eval_row_operand(
            subject,
            columns,
            row,
            aliases,
            aggregates,
            params,
            sq.as_mut().map(SubqueryEnv::reborrow),
        )?;
        let low_op = eval_row_operand(
            low,
            columns,
            row,
            aliases,
            aggregates,
            params,
            sq.as_mut().map(SubqueryEnv::reborrow),
        )?;
        let high_op = eval_row_operand(high, columns, row, aliases, aggregates, params, sq)?;
        let width = match (&sub_op, &low_op, &high_op) {
            (RowOperand::Values(v), _, _)
            | (_, RowOperand::Values(v), _)
            | (_, _, RowOperand::Values(v)) => v.len(),
            _ => 1,
        };
        let to_vec = |o: RowOperand| match o {
            RowOperand::Values(v) => v,
            RowOperand::EmptySubquery => vec![Value::Null; width],
        };
        let res = crate::execution::row_value::eval_row_value_between(
            &to_vec(sub_op),
            &to_vec(low_op),
            &to_vec(high_op),
            negated,
        )?;
        return Ok(EvalVal::Owned(res));
    }

    let val = eval_expr_in_scope(
        subject,
        columns,
        row,
        aliases,
        aggregates,
        params,
        sq.as_mut().map(SubqueryEnv::reborrow),
    )?;
    let low_val = eval_expr_in_scope(
        low,
        columns,
        row,
        aliases,
        aggregates,
        params,
        sq.as_mut().map(SubqueryEnv::reborrow),
    )?;
    let high_val = eval_expr_in_scope(high, columns, row, aliases, aggregates, params, sq)?;

    let aff_sub = expr_affinity(subject, columns);
    let aff_low = expr_affinity(low, columns);
    let aff_high = expr_affinity(high, columns);
    let coll_low = binary_compare_collation(subject, low, columns)?;
    let coll_high = binary_compare_collation(subject, high, columns)?;

    let (lhs1, rhs1) = apply_comparison_affinity_ref(val.clone(), aff_sub, low_val, aff_low);
    let ge = if matches!(lhs1.as_ref(), ValueRef::Null) || matches!(rhs1.as_ref(), ValueRef::Null) {
        None
    } else {
        Some(lhs1.as_ref().sqlite_cmp_collation(rhs1.as_ref(), coll_low) != Ordering::Less)
    };

    let (lhs2, rhs2) = apply_comparison_affinity_ref(val, aff_sub, high_val, aff_high);
    let le = if matches!(lhs2.as_ref(), ValueRef::Null) || matches!(rhs2.as_ref(), ValueRef::Null) {
        None
    } else {
        Some(lhs2.as_ref().sqlite_cmp_collation(rhs2.as_ref(), coll_high) != Ordering::Greater)
    };

    let in_range = match (ge, le) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    };

    Ok(EvalVal::Borrowed(match in_range {
        None => ValueRef::Null,
        Some(flag) => ValueRef::Integer(i64::from(if negated { !flag } else { flag })),
    }))
}

#[allow(clippy::too_many_arguments)]
fn eval_in_list<'a, R: BorrowedRowAccess<'a>>(
    subject: &'a Expr,
    list: &'a [Expr],
    negated: bool,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    if let Expr::RowValue(lhs_exprs) = subject {
        let mut lhs_vals = Vec::with_capacity(lhs_exprs.len());
        for e in lhs_exprs {
            lhs_vals.push(
                eval_expr_in_scope(
                    e,
                    columns,
                    row,
                    aliases,
                    aggregates,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?
                .into_owned(),
            );
        }
        let width = lhs_vals.len();
        let mut rhs_rows = Vec::with_capacity(list.len());
        for item_expr in list {
            match eval_row_operand(
                item_expr,
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )? {
                RowOperand::Values(v) => rhs_rows.push(v),
                RowOperand::EmptySubquery => rhs_rows.push(vec![Value::Null; width]),
            }
        }
        let res = crate::execution::row_value::eval_row_value_in(&lhs_vals, &rhs_rows, negated)?;
        return Ok(EvalVal::Owned(res));
    }

    let sub_val = eval_expr_in_scope(
        subject,
        columns,
        row,
        aliases,
        aggregates,
        params,
        sq.as_mut().map(SubqueryEnv::reborrow),
    )?;
    if list.is_empty() {
        return Ok(EvalVal::Borrowed(ValueRef::Integer(i64::from(negated))));
    }
    if matches!(sub_val.as_ref(), ValueRef::Null) {
        return Ok(EvalVal::Borrowed(ValueRef::Null));
    }

    let aff_sub = expr_affinity(subject, columns);
    let mut saw_null = false;
    for item_expr in list {
        let item_val = eval_expr_in_scope(
            item_expr,
            columns,
            row,
            aliases,
            aggregates,
            params,
            sq.as_mut().map(SubqueryEnv::reborrow),
        )?;
        if matches!(item_val.as_ref(), ValueRef::Null) {
            saw_null = true;
            continue;
        }
        let aff_item = expr_affinity(item_expr, columns);
        let coll = binary_compare_collation(subject, item_expr, columns)?;
        let (lhs, rhs) = apply_comparison_affinity_ref(
            EvalVal::Borrowed(sub_val.as_ref()),
            aff_sub,
            item_val,
            aff_item,
        );
        if lhs.as_ref().sqlite_cmp_collation(rhs.as_ref(), coll) == Ordering::Equal {
            return Ok(EvalVal::Borrowed(ValueRef::Integer(i64::from(!negated))));
        }
    }

    if saw_null {
        Ok(EvalVal::Borrowed(ValueRef::Null))
    } else {
        Ok(EvalVal::Borrowed(ValueRef::Integer(i64::from(negated))))
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_in_subquery<'a, R: BorrowedRowAccess<'a>>(
    subject: &'a Expr,
    query: &'a crate::sql::QueryExpr,
    negated: bool,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    if let Expr::RowValue(lhs_exprs) = subject {
        let mut lhs_vals = Vec::with_capacity(lhs_exprs.len());
        for e in lhs_exprs {
            lhs_vals.push(
                eval_expr_in_scope(
                    e,
                    columns,
                    row,
                    aliases,
                    aggregates,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?
                .into_owned(),
            );
        }
        let Some(env) = sq else {
            return Err(EngineError::Execution(
                "subquery evaluation context is unavailable".to_owned(),
            ));
        };
        let local_row = materialize_local_outer_row(columns, row)?;
        let mut frames: Vec<OuterFrame<'_>> = env.outer.to_vec();
        if let ColumnScope::Bound(cols) = columns
            && !cols.is_empty()
        {
            frames.push(OuterFrame {
                columns: cols,
                row: &local_row,
            });
        }
        let (col_count, rhs_rows) = env.driver.eval_in_row_subquery(query, &frames)?;
        if col_count != lhs_vals.len() {
            return Err(EngineError::Execution(format!(
                "sub-select returns {col_count} columns - expected {}",
                lhs_vals.len()
            )));
        }
        let res = crate::execution::row_value::eval_row_value_in(&lhs_vals, &rhs_rows, negated)?;
        return Ok(EvalVal::Owned(res));
    }

    let sub_val = eval_expr_in_scope(
        subject,
        columns,
        row,
        aliases,
        aggregates,
        params,
        sq.as_mut().map(SubqueryEnv::reborrow),
    )?;
    let Some(env) = sq else {
        return Err(EngineError::Execution(
            "subquery evaluation context is unavailable".to_owned(),
        ));
    };
    let local_row = materialize_local_outer_row(columns, row)?;
    let mut frames: Vec<OuterFrame<'_>> = env.outer.to_vec();
    if let ColumnScope::Bound(cols) = columns
        && !cols.is_empty()
    {
        frames.push(OuterFrame {
            columns: cols,
            row: &local_row,
        });
    }
    let (vals, aff_rhs, coll_rhs) = env.driver.eval_in_subquery(query, &frames)?;
    if vals.is_empty() {
        return Ok(EvalVal::Borrowed(ValueRef::Integer(i64::from(negated))));
    }
    if matches!(sub_val.as_ref(), ValueRef::Null) {
        return Ok(EvalVal::Borrowed(ValueRef::Null));
    }

    let aff_sub = expr_affinity_with_outer(subject, columns, env.outer);
    let coll = explicit_expr_collation(subject)?
        .or_else(|| column_expr_collation_with_outer(subject, columns, env.outer))
        .unwrap_or(coll_rhs);
    let mut saw_null = false;
    for item in vals {
        if matches!(item, Value::Null) {
            saw_null = true;
            continue;
        }
        let (lhs, rhs) = apply_comparison_affinity_ref(
            EvalVal::Borrowed(sub_val.as_ref()),
            aff_sub,
            EvalVal::Owned(item),
            aff_rhs,
        );
        if lhs.as_ref().sqlite_cmp_collation(rhs.as_ref(), coll) == Ordering::Equal {
            return Ok(EvalVal::Borrowed(ValueRef::Integer(i64::from(!negated))));
        }
    }
    if saw_null {
        Ok(EvalVal::Borrowed(ValueRef::Null))
    } else {
        Ok(EvalVal::Borrowed(ValueRef::Integer(i64::from(negated))))
    }
}

fn expr_affinity_with_outer(
    expr: &Expr,
    columns: ColumnScope<'_>,
    outer: &[OuterFrame<'_>],
) -> Option<Affinity> {
    if let Some(aff) = expr_affinity(expr, columns) {
        return Some(aff);
    }
    for frame in outer.iter().rev() {
        if let Some(aff) = expr_affinity(expr, ColumnScope::Bound(frame.columns)) {
            return Some(aff);
        }
    }
    None
}

fn column_expr_collation_with_outer(
    expr: &Expr,
    columns: ColumnScope<'_>,
    outer: &[OuterFrame<'_>],
) -> Option<Collation> {
    if let Some(coll) = column_expr_collation(expr, columns) {
        return Some(coll);
    }
    for frame in outer.iter().rev() {
        if let Some(coll) = column_expr_collation(expr, ColumnScope::Bound(frame.columns)) {
            return Some(coll);
        }
    }
    None
}

fn unwrap_collate(mut expr: &Expr) -> &Expr {
    while let Expr::Collate { expr: inner, .. } = expr {
        expr = inner;
    }
    expr
}

fn explicit_expr_collation(expr: &Expr) -> Result<Option<sqlite_types::Collation>, EngineError> {
    if let Expr::Collate { collation, .. } = expr {
        let parsed = crate::schema::table::parse_collation_name(
            Some(collation.as_str()),
            sqlite_types::Collation::Binary,
        )?;
        Ok(Some(parsed))
    } else {
        Ok(None)
    }
}

fn column_expr_collation(expr: &Expr, columns: ColumnScope<'_>) -> Option<sqlite_types::Collation> {
    let Expr::Column { table, name } = unwrap_collate(expr) else {
        return None;
    };
    match columns {
        ColumnScope::Plain(cols) => cols
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
            .map(|c| c.collation),
        ColumnScope::Bound(cols) => {
            if let Some(qual) = table {
                cols.iter()
                    .find(|c| {
                        c.qualifier.eq_ignore_ascii_case(qual)
                            && c.column.name.eq_ignore_ascii_case(name)
                    })
                    .map(|c| c.column.collation)
            } else {
                let mut found = None;
                for c in cols {
                    if c.column.name.eq_ignore_ascii_case(name) {
                        if found.is_some() {
                            return None;
                        }
                        found = Some(c.column.collation);
                    }
                }
                found
            }
        }
    }
}

pub(crate) fn binary_compare_collation_in_bound(
    left: &Expr,
    right: &Expr,
    columns: &[BoundColumn],
) -> Result<sqlite_types::Collation, EngineError> {
    binary_compare_collation(left, right, ColumnScope::Bound(columns))
}

pub(crate) fn expr_affinity_in_bound(expr: &Expr, columns: &[BoundColumn]) -> Option<Affinity> {
    expr_affinity(expr, ColumnScope::Bound(columns))
}

pub(crate) fn comparison_side_affinities(
    aff_l: Option<Affinity>,
    aff_r: Option<Affinity>,
) -> (Option<Affinity>, Option<Affinity>) {
    let is_numeric = |a| {
        matches!(
            a,
            Some(Affinity::Integer | Affinity::Real | Affinity::Numeric)
        )
    };
    if is_numeric(aff_l) && !is_numeric(aff_r) {
        (None, Some(Affinity::Numeric))
    } else if is_numeric(aff_r) && !is_numeric(aff_l) {
        (Some(Affinity::Numeric), None)
    } else if aff_l == Some(Affinity::Text) && matches!(aff_r, None | Some(Affinity::Blob)) {
        (None, Some(Affinity::Text))
    } else if aff_r == Some(Affinity::Text) && matches!(aff_l, None | Some(Affinity::Blob)) {
        (Some(Affinity::Text), None)
    } else {
        (None, None)
    }
}

pub(crate) fn apply_optional_value_affinity(aff: Option<Affinity>, val: Value) -> Value {
    match aff {
        Some(a) => apply_value_affinity(a, val),
        None => val,
    }
}

/// Pre-compiled row predicate that resolves column indices, affinities, and collations once
/// before a scan loop to avoid repeated AST/schema lookups per row.
pub(crate) enum CompiledFilter<'a> {
    AlwaysFalse,
    CompareColConst {
        col_idx: usize,
        op: BinaryOp,
        rhs: Value,
        cast_lhs: Option<Affinity>,
        collation: sqlite_types::Collation,
    },
    And(Vec<CompiledFilter<'a>>),
    Fallback(&'a Expr),
}

impl<'a> CompiledFilter<'a> {
    pub(crate) fn compile(
        expr: &'a Expr,
        columns: &[BoundColumn],
        params: &[Value],
    ) -> Result<Self, EngineError> {
        match expr {
            Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => Ok(Self::And(vec![
                Self::compile(left, columns, params)?,
                Self::compile(right, columns, params)?,
            ])),
            Expr::Binary { left, op, right }
                if matches!(
                    op,
                    BinaryOp::Eq
                        | BinaryOp::Neq
                        | BinaryOp::Lt
                        | BinaryOp::Lte
                        | BinaryOp::Gt
                        | BinaryOp::Gte
                ) =>
            {
                let collation = binary_compare_collation_in_bound(left, right, columns)?;
                let aff_l = expr_affinity_in_bound(left, columns);
                let aff_r = expr_affinity_in_bound(right, columns);
                if let Expr::Column { table, name } = left.as_ref()
                    && matches!(right.as_ref(), Expr::Literal(_) | Expr::Parameter { .. })
                {
                    let col_idx = resolve_bound_column_index(table.as_deref(), name, columns)?;
                    let raw_rhs =
                        eval_bound_expr_with_params(right, columns, &[], &[], &[], params)?;
                    if matches!(raw_rhs, Value::Null) {
                        return Ok(Self::AlwaysFalse);
                    }
                    let (cast_lhs, cast_rhs) = comparison_side_affinities(aff_l, aff_r);
                    let rhs = apply_optional_value_affinity(cast_rhs, raw_rhs);
                    return Ok(Self::CompareColConst {
                        col_idx,
                        op: *op,
                        rhs,
                        cast_lhs,
                        collation,
                    });
                }
                if let Expr::Column { table, name } = right.as_ref()
                    && matches!(left.as_ref(), Expr::Literal(_) | Expr::Parameter { .. })
                {
                    let col_idx = resolve_bound_column_index(table.as_deref(), name, columns)?;
                    let raw_lhs =
                        eval_bound_expr_with_params(left, columns, &[], &[], &[], params)?;
                    if matches!(raw_lhs, Value::Null) {
                        return Ok(Self::AlwaysFalse);
                    }
                    let (cast_lhs, cast_rhs) = comparison_side_affinities(aff_l, aff_r);
                    let rhs = apply_optional_value_affinity(cast_lhs, raw_lhs);
                    let flipped = match op {
                        BinaryOp::Lt => BinaryOp::Gt,
                        BinaryOp::Lte => BinaryOp::Gte,
                        BinaryOp::Gt => BinaryOp::Lt,
                        BinaryOp::Gte => BinaryOp::Lte,
                        other => *other,
                    };
                    return Ok(Self::CompareColConst {
                        col_idx,
                        op: flipped,
                        rhs,
                        cast_lhs: cast_rhs,
                        collation,
                    });
                }
                Ok(Self::Fallback(expr))
            }
            _ => Ok(Self::Fallback(expr)),
        }
    }

    #[inline]
    pub(crate) fn single_col_index(&self) -> Option<usize> {
        match self {
            Self::CompareColConst { col_idx, .. } => Some(*col_idx),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn is_truthy_col_val(&self, val: ValueRef<'_>) -> bool {
        let Self::CompareColConst {
            op,
            rhs,
            cast_lhs,
            collation,
            ..
        } = self
        else {
            return false;
        };
        if matches!(val, ValueRef::Null) {
            return false;
        }
        let cmp = if let Some(aff) = cast_lhs {
            let converted = apply_value_affinity_ref(*aff, EvalVal::Borrowed(val));
            converted
                .as_ref()
                .sqlite_cmp_collation(rhs.as_ref(), *collation)
        } else {
            val.sqlite_cmp_collation(rhs.as_ref(), *collation)
        };
        match op {
            BinaryOp::Eq => cmp == Ordering::Equal,
            BinaryOp::Neq => cmp != Ordering::Equal,
            BinaryOp::Lt => cmp == Ordering::Less,
            BinaryOp::Lte => cmp != Ordering::Greater,
            BinaryOp::Gt => cmp == Ordering::Greater,
            BinaryOp::Gte => cmp != Ordering::Less,
            _ => unreachable!("non-comparison operator"),
        }
    }

    #[inline]
    pub(crate) fn is_truthy<'r, R: BorrowedRowAccess<'r>>(
        &self,
        columns: &[BoundColumn],
        row: &R,
        params: &'r [Value],
    ) -> Result<bool, EngineError>
    where
        'a: 'r,
    {
        match self {
            Self::AlwaysFalse => Ok(false),
            Self::CompareColConst {
                col_idx,
                op,
                rhs,
                cast_lhs,
                collation,
            } => {
                let lhs = row.col_ref(*col_idx)?;
                if matches!(lhs, ValueRef::Null) {
                    return Ok(false);
                }
                let cmp = if let Some(aff) = cast_lhs {
                    let converted = apply_value_affinity_ref(*aff, EvalVal::Borrowed(lhs));
                    converted
                        .as_ref()
                        .sqlite_cmp_collation(rhs.as_ref(), *collation)
                } else {
                    lhs.sqlite_cmp_collation(rhs.as_ref(), *collation)
                };
                Ok(match op {
                    BinaryOp::Eq => cmp == Ordering::Equal,
                    BinaryOp::Neq => cmp != Ordering::Equal,
                    BinaryOp::Lt => cmp == Ordering::Less,
                    BinaryOp::Lte => cmp != Ordering::Greater,
                    BinaryOp::Gt => cmp == Ordering::Greater,
                    BinaryOp::Gte => cmp != Ordering::Less,
                    _ => unreachable!("non-comparison operator"),
                })
            }
            Self::And(parts) => {
                for p in parts {
                    if !p.is_truthy(columns, row, params)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Self::Fallback(expr) => {
                let cond = eval_bound_expr_ref(expr, columns, row, &[], &[], params)?;
                Ok(is_truthy_ref(cond.as_ref()))
            }
        }
    }
}

fn binary_compare_collation(
    left: &Expr,
    right: &Expr,
    columns: ColumnScope<'_>,
) -> Result<sqlite_types::Collation, EngineError> {
    if let Some(c) = explicit_expr_collation(left)? {
        return Ok(c);
    }
    if let Some(c) = explicit_expr_collation(right)? {
        return Ok(c);
    }
    Ok(column_expr_collation(left, columns)
        .or_else(|| column_expr_collation(right, columns))
        .unwrap_or(sqlite_types::Collation::Binary))
}

fn expr_affinity(expr: &Expr, columns: ColumnScope<'_>) -> Option<Affinity> {
    if let Expr::Cast { type_name, .. } = unwrap_collate(expr) {
        return Some(Affinity::from_declared_type(type_name));
    }
    let Expr::Column { table, name } = unwrap_collate(expr) else {
        return None;
    };
    match columns {
        ColumnScope::Plain(cols) => cols
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
            .map(|c| c.affinity),
        ColumnScope::Bound(cols) => {
            if let Some(qual) = table {
                cols.iter()
                    .find(|c| {
                        c.qualifier.eq_ignore_ascii_case(qual)
                            && c.column.name.eq_ignore_ascii_case(name)
                    })
                    .map(|c| c.column.affinity)
            } else {
                let mut found = None;
                for c in cols {
                    if c.column.name.eq_ignore_ascii_case(name) {
                        if found.is_some() {
                            return None;
                        }
                        found = Some(c.column.affinity);
                    }
                }
                found
            }
        }
    }
}

fn apply_comparison_affinity_ref<'a>(
    lhs: EvalVal<'a>,
    aff_l: Option<Affinity>,
    rhs: EvalVal<'a>,
    aff_r: Option<Affinity>,
) -> (EvalVal<'a>, EvalVal<'a>) {
    let (cast_l, cast_r) = comparison_side_affinities(aff_l, aff_r);
    let lhs = match cast_l {
        Some(a) => apply_value_affinity_ref(a, lhs),
        None => lhs,
    };
    let rhs = match cast_r {
        Some(a) => apply_value_affinity_ref(a, rhs),
        None => rhs,
    };
    (lhs, rhs)
}

fn apply_value_affinity_ref(affinity: Affinity, value: EvalVal<'_>) -> EvalVal<'_> {
    match value {
        EvalVal::Json(v) | EvalVal::Owned(v) => EvalVal::Owned(apply_value_affinity(affinity, v)),
        EvalVal::Borrowed(vr) => match (affinity, vr) {
            (Affinity::Integer | Affinity::Numeric, ValueRef::Real(num)) => EvalVal::Borrowed(
                real_to_exact_i64(num).map_or(ValueRef::Real(num), ValueRef::Integer),
            ),
            (Affinity::Integer | Affinity::Numeric, ValueRef::Text(text)) => {
                if let Ok(int) = text.trim().parse::<i64>() {
                    EvalVal::Borrowed(ValueRef::Integer(int))
                } else if let Ok(real) = text.trim().parse::<f64>() {
                    EvalVal::Borrowed(
                        real_to_exact_i64(real).map_or(ValueRef::Real(real), ValueRef::Integer),
                    )
                } else {
                    EvalVal::Borrowed(ValueRef::Text(text))
                }
            }
            (Affinity::Real, ValueRef::Integer(int)) => {
                EvalVal::Borrowed(ValueRef::Real(int_to_f64(int)))
            }
            (Affinity::Real, ValueRef::Text(text)) => EvalVal::Borrowed(
                text.trim()
                    .parse::<f64>()
                    .map_or(ValueRef::Text(text), ValueRef::Real),
            ),
            (Affinity::Text, ValueRef::Integer(int)) => {
                EvalVal::Owned(Value::Text(int.to_string()))
            }
            (Affinity::Text, ValueRef::Real(num)) => {
                EvalVal::Owned(Value::Text(sqlite_types::format_sqlite_real(num)))
            }
            (_, other) => EvalVal::Borrowed(other),
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_and<'a, R: BorrowedRowAccess<'a>>(
    left: &'a Expr,
    right: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    let lhs = sql_bool_ref(
        eval_expr_in_scope(
            left,
            columns,
            row,
            aliases,
            aggregates,
            params,
            sq.as_mut().map(SubqueryEnv::reborrow),
        )?
        .as_ref(),
    );
    if lhs == Some(false) {
        return Ok(EvalVal::Borrowed(ValueRef::Integer(0)));
    }
    let rhs = sql_bool_ref(
        eval_expr_in_scope(right, columns, row, aliases, aggregates, params, sq)?.as_ref(),
    );
    Ok(EvalVal::Borrowed(match (lhs, rhs) {
        (Some(false), _) | (_, Some(false)) => ValueRef::Integer(0),
        (Some(true), Some(true)) => ValueRef::Integer(1),
        _ => ValueRef::Null,
    }))
}

#[allow(clippy::too_many_arguments)]
fn eval_or<'a, R: BorrowedRowAccess<'a>>(
    left: &'a Expr,
    right: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    let lhs = sql_bool_ref(
        eval_expr_in_scope(
            left,
            columns,
            row,
            aliases,
            aggregates,
            params,
            sq.as_mut().map(SubqueryEnv::reborrow),
        )?
        .as_ref(),
    );
    if lhs == Some(true) {
        return Ok(EvalVal::Borrowed(ValueRef::Integer(1)));
    }
    let rhs = sql_bool_ref(
        eval_expr_in_scope(right, columns, row, aliases, aggregates, params, sq)?.as_ref(),
    );
    Ok(EvalVal::Borrowed(match (lhs, rhs) {
        (Some(true), _) | (_, Some(true)) => ValueRef::Integer(1),
        (Some(false), Some(false)) => ValueRef::Integer(0),
        _ => ValueRef::Null,
    }))
}

fn sql_bool_ref(value: ValueRef<'_>) -> Option<bool> {
    match value {
        ValueRef::Null => None,
        ValueRef::Integer(i) => Some(i != 0),
        ValueRef::Real(f) => Some(f != 0.0),
        ValueRef::Text(s) => match parse_leading_f64(s) {
            Some(f) => Some(f != 0.0),
            None => Some(false),
        },
        ValueRef::Blob(_) => Some(false),
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Numeric {
    Int(i64),
    Float(f64),
}

pub(crate) fn value_ref_to_numeric(val: ValueRef<'_>) -> Numeric {
    parse_numeric_ref(val).unwrap_or(Numeric::Int(0))
}

fn parse_numeric_ref(val: ValueRef<'_>) -> Option<Numeric> {
    match val {
        ValueRef::Null => None,
        ValueRef::Integer(i) => Some(Numeric::Int(i)),
        ValueRef::Real(f) => Some(Numeric::Float(f)),
        ValueRef::Text(s) => {
            let trimmed = s.trim();
            if let Ok(i) = trimmed.parse::<i64>() {
                Some(Numeric::Int(i))
            } else {
                trimmed.parse::<f64>().ok().map(Numeric::Float)
            }
        }
        ValueRef::Blob(b) => std::str::from_utf8(b)
            .ok()
            .map_or(Some(Numeric::Int(0)), |s| {
                let trimmed = s.trim();
                if let Ok(i) = trimmed.parse::<i64>() {
                    Some(Numeric::Int(i))
                } else {
                    Some(
                        trimmed
                            .parse::<f64>()
                            .ok()
                            .map_or(Numeric::Int(0), Numeric::Float),
                    )
                }
            }),
    }
}

fn parse_leading_f64(s: &str) -> Option<f64> {
    s.trim().parse::<f64>().ok()
}

// OP_Remainder uses integer prefixes for operands but numeric types for its result.
fn uses_real_math(value: ValueRef<'_>) -> bool {
    let text = match value {
        ValueRef::Real(_) => return true,
        ValueRef::Text(s) => s,
        ValueRef::Blob(b) => std::str::from_utf8(b)
            .unwrap_or_else(|e| std::str::from_utf8(&b[..e.valid_up_to()]).unwrap_or("")),
        _ => return false,
    }
    .trim_start();
    parse_prefix_f64(text).is_some_and(|(_, len)| text[..len].parse::<i64>().is_err())
}

fn eval_arithmetic_ref(lhs: ValueRef<'_>, op: BinaryOp, rhs: ValueRef<'_>) -> ValueRef<'static> {
    if matches!(
        op,
        BinaryOp::Rem
            | BinaryOp::BitAnd
            | BinaryOp::BitOr
            | BinaryOp::ShiftLeft
            | BinaryOp::ShiftRight
    ) {
        let (x, y) = (cast_to_i64(lhs), cast_to_i64(rhs));
        return ValueRef::Integer(match op {
            BinaryOp::BitAnd => x & y,
            BinaryOp::BitOr => x | y,
            BinaryOp::Rem => {
                if y == 0 {
                    return ValueRef::Null;
                }
                let rem = x.wrapping_rem(y);
                if uses_real_math(lhs) || uses_real_math(rhs) {
                    #[allow(clippy::cast_precision_loss)]
                    return ValueRef::Real(rem as f64);
                }
                rem
            }
            _ => {
                let left = (op == BinaryOp::ShiftLeft) != (y < 0);
                let count = y.unsigned_abs();
                if count >= 64 {
                    if !left && x < 0 { -1 } else { 0 }
                } else if left {
                    x << count
                } else {
                    x >> count
                }
            }
        });
    }
    let a = parse_numeric_ref(lhs).unwrap_or(Numeric::Int(0));
    let b = parse_numeric_ref(rhs).unwrap_or(Numeric::Int(0));

    match (a, b) {
        (Numeric::Int(x), Numeric::Int(y)) => match op {
            BinaryOp::Div if y == 0 => ValueRef::Null,
            BinaryOp::Add => x.checked_add(y).map_or_else(
                || float_arith_ref(op, int_to_f64(x), int_to_f64(y)),
                ValueRef::Integer,
            ),
            BinaryOp::Sub => x.checked_sub(y).map_or_else(
                || float_arith_ref(op, int_to_f64(x), int_to_f64(y)),
                ValueRef::Integer,
            ),
            BinaryOp::Mul => x.checked_mul(y).map_or_else(
                || float_arith_ref(op, int_to_f64(x), int_to_f64(y)),
                ValueRef::Integer,
            ),
            BinaryOp::Div => x.checked_div(y).map_or_else(
                || float_arith_ref(op, int_to_f64(x), int_to_f64(y)),
                ValueRef::Integer,
            ),
            _ => unreachable!("non-arithmetic op"),
        },
        (lhs_num, rhs_num) => float_arith_ref(op, numeric_to_f64(lhs_num), numeric_to_f64(rhs_num)),
    }
}

pub(crate) fn int_to_f64(val: i64) -> f64 {
    #[allow(clippy::cast_precision_loss)]
    {
        val as f64
    }
}

fn numeric_to_f64(num: Numeric) -> f64 {
    match num {
        Numeric::Int(i) => int_to_f64(i),
        Numeric::Float(f) => f,
    }
}

fn float_arith_ref(op: BinaryOp, x: f64, y: f64) -> ValueRef<'static> {
    let val = match op {
        BinaryOp::Div if y == 0.0 => return ValueRef::Null,
        BinaryOp::Add => x + y,
        BinaryOp::Sub => x - y,
        BinaryOp::Mul => x * y,
        BinaryOp::Div => x / y,
        _ => unreachable!("non-arithmetic op"),
    };
    if val.is_nan() {
        ValueRef::Null
    } else {
        ValueRef::Real(val)
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_case<'a, R: BorrowedRowAccess<'a>>(
    operand: Option<&'a Expr>,
    when_clauses: &'a [(Expr, Expr)],
    else_clause: Option<&'a Expr>,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    if let Some(op_expr) = operand {
        let op_val = eval_expr_in_scope(
            op_expr,
            columns,
            row,
            aliases,
            aggregates,
            params,
            sq.as_mut().map(SubqueryEnv::reborrow),
        )?;
        if !matches!(op_val.as_ref(), ValueRef::Null) {
            for (when_expr, then_expr) in when_clauses {
                let when_val = eval_expr_in_scope(
                    when_expr,
                    columns,
                    row,
                    aliases,
                    aggregates,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?;
                if matches!(when_val.as_ref(), ValueRef::Null) {
                    continue;
                }
                let (aff_l, aff_r) = comparison_side_affinities(
                    expr_affinity(op_expr, columns),
                    expr_affinity(when_expr, columns),
                );
                let (lhs, rhs) =
                    apply_comparison_affinity_ref(op_val.clone(), aff_l, when_val, aff_r);
                let coll = binary_compare_collation(op_expr, when_expr, columns)?;
                if lhs.as_ref().sqlite_cmp_collation(rhs.as_ref(), coll) == Ordering::Equal {
                    return eval_expr_in_scope(
                        then_expr, columns, row, aliases, aggregates, params, sq,
                    );
                }
            }
        }
    } else {
        for (when_expr, then_expr) in when_clauses {
            let cond = eval_expr_in_scope(
                when_expr,
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            if is_truthy_ref(cond.as_ref()) {
                return eval_expr_in_scope(
                    then_expr, columns, row, aliases, aggregates, params, sq,
                );
            }
        }
    }

    if let Some(el) = else_clause {
        eval_expr_in_scope(el, columns, row, aliases, aggregates, params, sq)
    } else {
        Ok(EvalVal::Borrowed(ValueRef::Null))
    }
}

fn eval_cast_value(val: ValueRef<'_>, type_name: &str) -> Value {
    if matches!(val, ValueRef::Null) {
        return Value::Null;
    }
    match Affinity::from_declared_type(type_name) {
        Affinity::Integer => Value::Integer(cast_to_i64(val)),
        Affinity::Real => Value::Real(cast_to_f64(val)),
        Affinity::Numeric => {
            let coerced = apply_value_affinity_ref(Affinity::Numeric, EvalVal::Borrowed(val));
            match coerced.as_ref() {
                ValueRef::Integer(i) => Value::Integer(i),
                ValueRef::Real(f) => Value::Real(f),
                _ => {
                    let s = value_to_text_cow(val);
                    let trimmed = s.trim_start();
                    if let Some((num, _)) = parse_prefix_f64(trimmed) {
                        if let Some(i) = real_to_exact_i64(num) {
                            Value::Integer(i)
                        } else {
                            Value::Real(num)
                        }
                    } else {
                        Value::Integer(0)
                    }
                }
            }
        }
        Affinity::Text => Value::Text(value_to_text_cow(val).into_owned()),
        Affinity::Blob => match val {
            ValueRef::Blob(b) => Value::Blob(b.to_vec()),
            other => Value::Blob(value_to_text_cow(other).into_owned().into_bytes()),
        },
    }
}

pub(crate) fn value_to_text_cow(val: ValueRef<'_>) -> Cow<'_, str> {
    match val {
        ValueRef::Null => Cow::Borrowed(""),
        ValueRef::Integer(i) => Cow::Owned(i.to_string()),
        ValueRef::Real(f) => Cow::Owned(sqlite_types::format_sqlite_real(f)),
        ValueRef::Text(s) => Cow::Borrowed(s),
        ValueRef::Blob(b) => Cow::Owned(String::from_utf8_lossy(b).into_owned()),
    }
}

#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
pub(crate) fn cast_to_i64(val: ValueRef<'_>) -> i64 {
    match val {
        ValueRef::Null => 0,
        ValueRef::Integer(i) => i,
        ValueRef::Real(f) => {
            if f.is_nan() {
                0
            } else if f >= i64::MAX as f64 {
                i64::MAX
            } else if f <= i64::MIN as f64 {
                i64::MIN
            } else {
                f as i64
            }
        }
        ValueRef::Text(s) => parse_prefix_i64(s),
        ValueRef::Blob(b) => parse_prefix_i64(&String::from_utf8_lossy(b)),
    }
}

#[allow(clippy::cast_precision_loss)]
fn cast_to_f64(val: ValueRef<'_>) -> f64 {
    match val {
        ValueRef::Null => 0.0,
        ValueRef::Integer(i) => i as f64,
        ValueRef::Real(f) => f,
        ValueRef::Text(s) => parse_prefix_f64(s.trim_start()).map_or(0.0, |(v, _)| v),
        ValueRef::Blob(b) => {
            parse_prefix_f64(String::from_utf8_lossy(b).trim_start()).map_or(0.0, |(v, _)| v)
        }
    }
}

fn parse_prefix_i64(s: &str) -> i64 {
    let trimmed = s.trim_start();
    let bytes = trimmed.as_bytes();
    if bytes.is_empty() {
        return 0;
    }
    let mut i = 0;
    if bytes[0] == b'+' || bytes[0] == b'-' {
        i = 1;
    }
    let digit_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == digit_start {
        return 0;
    }
    trimmed[..i].parse::<i64>().unwrap_or_else(
        |_| {
            if bytes[0] == b'-' { i64::MIN } else { i64::MAX }
        },
    )
}

pub(crate) fn parse_prefix_f64(s: &str) -> Option<(f64, usize)> {
    let bytes = s.as_bytes();
    let mut i = 0;
    if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
        i += 1;
    }
    let mut saw_digit = false;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        saw_digit = true;
        i += 1;
    }
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            saw_digit = true;
            i += 1;
        }
    }
    if !saw_digit {
        return None;
    }
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        let exp_start = i;
        i += 1;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
            i += 1;
        }
        let exp_digits = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == exp_digits {
            i = exp_start;
        }
    }
    s[..i].parse::<f64>().ok().map(|v| (v, i))
}

#[allow(clippy::too_many_arguments)]
fn eval_like_or_glob<'a, R: BorrowedRowAccess<'a>>(
    expr: &'a Expr,
    pattern: &'a Expr,
    escape: Option<&'a Expr>,
    negated: bool,
    is_glob: bool,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    let val = eval_expr_in_scope(
        expr,
        columns,
        row,
        aliases,
        aggregates,
        params,
        sq.as_mut().map(SubqueryEnv::reborrow),
    )?;
    let pat = eval_expr_in_scope(
        pattern,
        columns,
        row,
        aliases,
        aggregates,
        params,
        sq.as_mut().map(SubqueryEnv::reborrow),
    )?;
    let esc_char = if let Some(esc_expr) = escape {
        let esc_val = eval_expr_in_scope(esc_expr, columns, row, aliases, aggregates, params, sq)?;
        if matches!(esc_val.as_ref(), ValueRef::Null) {
            return Ok(EvalVal::Borrowed(ValueRef::Null));
        }
        let esc_str = value_to_text_cow(esc_val.as_ref());
        let mut chars = esc_str.chars();
        let Some(ch) = chars.next() else {
            return Err(EngineError::Execution(
                "ESCAPE expression must be a single character".to_owned(),
            ));
        };
        if chars.next().is_some() {
            return Err(EngineError::Execution(
                "ESCAPE expression must be a single character".to_owned(),
            ));
        }
        Some(ch)
    } else {
        None
    };

    if matches!(val.as_ref(), ValueRef::Null) || matches!(pat.as_ref(), ValueRef::Null) {
        return Ok(EvalVal::Borrowed(ValueRef::Null));
    }

    let text = value_to_text_cow(val.as_ref());
    let pat_str = value_to_text_cow(pat.as_ref());
    let matched = if is_glob {
        glob_match(&text, &pat_str)
    } else {
        like_match(&text, &pat_str, esc_char)
    };
    let result = if negated { !matched } else { matched };
    Ok(EvalVal::Owned(Value::Integer(i64::from(result))))
}

#[derive(Debug, Clone, Copy)]
enum LikeTok {
    Any,
    One,
    Lit(char),
}

fn like_match(text: &str, pattern: &str, escape: Option<char>) -> bool {
    let mut toks = Vec::with_capacity(pattern.len());
    let mut pchars = pattern.chars();
    while let Some(c) = pchars.next() {
        if Some(c) == escape {
            if let Some(next_c) = pchars.next() {
                toks.push(LikeTok::Lit(next_c));
            } else {
                toks.push(LikeTok::Lit(c));
            }
        } else if c == '%' {
            if !matches!(toks.last(), Some(LikeTok::Any)) {
                toks.push(LikeTok::Any);
            }
        } else if c == '_' {
            toks.push(LikeTok::One);
        } else {
            toks.push(LikeTok::Lit(c));
        }
    }

    let tchars: Vec<char> = text.chars().collect();
    let (mut ti, mut pi) = (0usize, 0usize);
    let mut saved_pat_idx: Option<usize> = None;
    let mut saved_text_idx = 0usize;

    while ti < tchars.len() {
        if pi < toks.len() {
            match toks[pi] {
                LikeTok::Any => {
                    saved_pat_idx = Some(pi);
                    saved_text_idx = ti;
                    pi += 1;
                    continue;
                }
                LikeTok::One => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                LikeTok::Lit(pc) if like_char_eq(tchars[ti], pc) => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                LikeTok::Lit(_) => {}
            }
        }
        if let Some(sp) = saved_pat_idx {
            saved_text_idx += 1;
            ti = saved_text_idx;
            pi = sp + 1;
        } else {
            return false;
        }
    }

    while pi < toks.len() && matches!(toks[pi], LikeTok::Any) {
        pi += 1;
    }
    pi == toks.len()
}

#[inline]
fn like_char_eq(a: char, b: char) -> bool {
    if a.is_ascii() && b.is_ascii() {
        a.eq_ignore_ascii_case(&b)
    } else {
        a == b
    }
}

#[derive(Debug, Clone)]
enum GlobTok {
    Star,
    AnyOne,
    Lit(char),
    Class {
        negated: bool,
        ranges: Vec<(char, char)>,
        singles: Vec<char>,
    },
}

#[allow(clippy::too_many_lines)]
fn glob_match(text: &str, pattern: &str) -> bool {
    let pchars: Vec<char> = pattern.chars().collect();
    let mut toks = Vec::with_capacity(pchars.len());
    let mut i = 0;
    while i < pchars.len() {
        match pchars[i] {
            '*' => {
                if !matches!(toks.last(), Some(GlobTok::Star)) {
                    toks.push(GlobTok::Star);
                }
                i += 1;
            }
            '?' => {
                toks.push(GlobTok::AnyOne);
                i += 1;
            }
            '[' => {
                let start = i;
                i += 1;
                let negated = if i < pchars.len() && (pchars[i] == '^' || pchars[i] == '!') {
                    i += 1;
                    true
                } else {
                    false
                };
                let mut ranges = Vec::new();
                let mut singles = Vec::new();
                let mut closed = false;
                if i < pchars.len() && pchars[i] == ']' {
                    singles.push(']');
                    i += 1;
                }
                while i < pchars.len() {
                    if pchars[i] == ']' {
                        closed = true;
                        i += 1;
                        break;
                    }
                    let c = pchars[i];
                    if i + 2 < pchars.len() && pchars[i + 1] == '-' && pchars[i + 2] != ']' {
                        ranges.push((c, pchars[i + 2]));
                        i += 3;
                    } else {
                        singles.push(c);
                        i += 1;
                    }
                }
                if closed {
                    toks.push(GlobTok::Class {
                        negated,
                        ranges,
                        singles,
                    });
                } else {
                    toks.push(GlobTok::Lit(pchars[start]));
                    i = start + 1;
                }
            }
            c => {
                toks.push(GlobTok::Lit(c));
                i += 1;
            }
        }
    }

    let tchars: Vec<char> = text.chars().collect();
    let (mut ti, mut pi) = (0usize, 0usize);
    let mut saved_pat_idx: Option<usize> = None;
    let mut saved_text_idx = 0usize;

    while ti < tchars.len() {
        if pi < toks.len() {
            match &toks[pi] {
                GlobTok::Star => {
                    saved_pat_idx = Some(pi);
                    saved_text_idx = ti;
                    pi += 1;
                    continue;
                }
                GlobTok::AnyOne => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                GlobTok::Lit(pc) if tchars[ti] == *pc => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                GlobTok::Class {
                    negated,
                    ranges,
                    singles,
                } => {
                    let ch = tchars[ti];
                    let in_set = singles.contains(&ch)
                        || ranges.iter().any(|&(lo, hi)| ch >= lo && ch <= hi);
                    if in_set != *negated {
                        ti += 1;
                        pi += 1;
                        continue;
                    }
                }
                GlobTok::Lit(_) => {}
            }
        }
        if let Some(sp) = saved_pat_idx {
            saved_text_idx += 1;
            ti = saved_text_idx;
            pi = sp + 1;
        } else {
            return false;
        }
    }

    while pi < toks.len() && matches!(toks[pi], GlobTok::Star) {
        pi += 1;
    }
    pi == toks.len()
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn eval_scalar_function<'a, R: BorrowedRowAccess<'a>>(
    name: &str,
    args: &'a [Expr],
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
    mut sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<EvalVal<'a>, EngineError> {
    let upper = name.to_ascii_uppercase();
    if let Some((crate::udf::Function::Scalar(func), _)) = crate::udf::lookup(name, args.len()) {
        let vals = args
            .iter()
            .map(|arg| {
                eval_expr_in_scope(
                    arg,
                    columns,
                    row,
                    aliases,
                    aggregates,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let refs = vals.iter().map(EvalVal::as_ref).collect::<Vec<_>>();
        return func(&refs).map(EvalVal::Owned);
    }
    if upper == "SQLITE_VERSION" && args.is_empty() {
        return Ok(EvalVal::Owned(Value::Text("3.54.1".into())));
    }
    if matches!(upper.as_str(), "MIN" | "MAX") && args.len() >= 2 {
        let mut collation = None;
        for arg in args {
            collation =
                explicit_expr_collation(arg)?.or_else(|| column_expr_collation(arg, columns));
            if collation.is_some() {
                break;
            }
        }
        let mut best = None::<EvalVal>;
        for arg in args {
            let v = eval_expr_in_scope(
                arg,
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            if matches!(v.as_ref(), ValueRef::Null) {
                return Ok(v);
            }
            if best.as_ref().is_none_or(|b| {
                v.as_ref()
                    .sqlite_cmp_collation(
                        b.as_ref(),
                        collation.unwrap_or(sqlite_types::Collation::Binary),
                    )
                    .is_gt()
                    == (upper == "MAX")
            }) {
                best = Some(v);
            }
        }
        return Ok(best.expect("at least two arguments"));
    }
    if crate::execution::json::arity(&upper, args.len())
        || matches!(upper.as_str(), "QUOTE" | "SUBTYPE") && args.len() == 1
    {
        let mut values = Vec::with_capacity(args.len());
        for arg in args {
            values.push(eval_expr_in_scope(
                arg,
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?);
        }
        return crate::execution::json::eval(&upper, &values);
    }
    if crate::execution::datetime::is_datetime_function(&upper) {
        let mut eval_args = Vec::with_capacity(args.len());
        for arg in args {
            eval_args.push(
                eval_expr_in_scope(
                    arg,
                    columns,
                    row,
                    aliases,
                    aggregates,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?
                .into_owned(),
            );
        }
        return Ok(EvalVal::Owned(
            crate::execution::datetime::eval_datetime_function(&upper, &eval_args)?,
        ));
    }
    if crate::execution::scalars::is_extra_scalar_function(&upper) {
        // Handle short-circuiting IIF specially when 3 args? No, evaluate eagerly only for non-IIF,
        // or evaluate IIF branches lazily here so RAISE()/subqueries/div-by-zero aren't hit unnecessarily.
        if upper == "IIF" {
            let mut idx = 0;
            while idx + 1 < args.len() {
                let cond = eval_expr_in_scope(
                    &args[idx],
                    columns,
                    row,
                    aliases,
                    aggregates,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?;
                if is_truthy_ref(cond.as_ref()) {
                    return eval_expr_in_scope(
                        &args[idx + 1],
                        columns,
                        row,
                        aliases,
                        aggregates,
                        params,
                        sq,
                    );
                }
                idx += 2;
            }
            return if idx < args.len() {
                eval_expr_in_scope(&args[idx], columns, row, aliases, aggregates, params, sq)
            } else {
                Ok(EvalVal::Borrowed(ValueRef::Null))
            };
        }
        let mut eval_args = Vec::with_capacity(args.len());
        for arg in args {
            eval_args.push(
                eval_expr_in_scope(
                    arg,
                    columns,
                    row,
                    aliases,
                    aggregates,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?
                .into_owned(),
            );
        }
        return Ok(EvalVal::Owned(
            crate::execution::scalars::eval_extra_scalar_function(&upper, &eval_args)?,
        ));
    }
    match upper.as_str() {
        "COALESCE" | "IFNULL" => {
            for arg in args {
                let v = eval_expr_in_scope(
                    arg,
                    columns,
                    row,
                    aliases,
                    aggregates,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?;
                if !matches!(v.as_ref(), ValueRef::Null) {
                    return Ok(v);
                }
            }
            Ok(EvalVal::Borrowed(ValueRef::Null))
        }
        "IIF" => {
            let cond = eval_expr_in_scope(
                &args[0],
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            if is_truthy_ref(cond.as_ref()) {
                eval_expr_in_scope(&args[1], columns, row, aliases, aggregates, params, sq)
            } else {
                eval_expr_in_scope(&args[2], columns, row, aliases, aggregates, params, sq)
            }
        }
        "NULLIF" => {
            let a = eval_expr_in_scope(
                &args[0],
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            let b = eval_expr_in_scope(&args[1], columns, row, aliases, aggregates, params, sq)?;
            if matches!(a.as_ref(), ValueRef::Null) || matches!(b.as_ref(), ValueRef::Null) {
                return Ok(a);
            }
            if a.as_ref()
                .sqlite_cmp_collation(b.as_ref(), Collation::Binary)
                == Ordering::Equal
            {
                Ok(EvalVal::Borrowed(ValueRef::Null))
            } else {
                Ok(a)
            }
        }
        "CHANGES" => {
            let (_, changes) = SESSION_COUNTERS.with(Cell::get);
            Ok(EvalVal::Owned(Value::Integer(
                i64::try_from(changes).unwrap_or(i64::MAX),
            )))
        }
        "LAST_INSERT_ROWID" => {
            let (rowid, _) = SESSION_COUNTERS.with(Cell::get);
            Ok(EvalVal::Owned(Value::Integer(rowid)))
        }
        "TYPEOF" => {
            let v = eval_expr_in_scope(&args[0], columns, row, aliases, aggregates, params, sq)?;
            let t = match v.as_ref() {
                ValueRef::Null => "null",
                ValueRef::Integer(_) => "integer",
                ValueRef::Real(_) => "real",
                ValueRef::Text(_) => "text",
                ValueRef::Blob(_) => "blob",
            };
            Ok(EvalVal::Borrowed(ValueRef::Text(t)))
        }
        "ABS" => {
            let v = eval_expr_in_scope(&args[0], columns, row, aliases, aggregates, params, sq)?;
            match v.as_ref() {
                ValueRef::Null => Ok(EvalVal::Borrowed(ValueRef::Null)),
                ValueRef::Integer(i) => i
                    .checked_abs()
                    .map(|n| EvalVal::Owned(Value::Integer(n)))
                    .ok_or_else(|| EngineError::Execution("integer overflow".to_owned())),
                ValueRef::Real(f) => Ok(EvalVal::Owned(Value::Real(f.abs()))),
                _ => {
                    let f = cast_to_f64(v.as_ref()).abs();
                    Ok(EvalVal::Owned(Value::Real(f)))
                }
            }
        }
        "ROUND" => {
            let v = eval_expr_in_scope(
                &args[0],
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            if matches!(v.as_ref(), ValueRef::Null) {
                return Ok(EvalVal::Borrowed(ValueRef::Null));
            }
            let digits = if args.len() == 2 {
                let d =
                    eval_expr_in_scope(&args[1], columns, row, aliases, aggregates, params, sq)?;
                if matches!(d.as_ref(), ValueRef::Null) {
                    return Ok(EvalVal::Borrowed(ValueRef::Null));
                }
                cast_to_i64(d.as_ref()).clamp(0, 30) as i32
            } else {
                0
            };
            let f = cast_to_f64(v.as_ref());
            let rounded = if digits == 0 {
                f.round()
            } else {
                let factor = 10_f64.powi(digits);
                (f * factor).round() / factor
            };
            Ok(EvalVal::Owned(Value::Real(rounded)))
        }
        "LENGTH" => {
            let v = eval_expr_in_scope(&args[0], columns, row, aliases, aggregates, params, sq)?;
            match v.as_ref() {
                ValueRef::Null => Ok(EvalVal::Borrowed(ValueRef::Null)),
                ValueRef::Blob(b) => Ok(EvalVal::Owned(Value::Integer(
                    i64::try_from(b.len()).unwrap_or(i64::MAX),
                ))),
                other => {
                    let s = value_to_text_cow(other);
                    Ok(EvalVal::Owned(Value::Integer(
                        i64::try_from(s.chars().count()).unwrap_or(i64::MAX),
                    )))
                }
            }
        }
        "LOWER" => {
            let v = eval_expr_in_scope(&args[0], columns, row, aliases, aggregates, params, sq)?;
            if matches!(v.as_ref(), ValueRef::Null) {
                return Ok(EvalVal::Borrowed(ValueRef::Null));
            }
            Ok(EvalVal::Owned(Value::Text(
                value_to_text_cow(v.as_ref()).to_ascii_lowercase(),
            )))
        }
        "UPPER" => {
            let v = eval_expr_in_scope(&args[0], columns, row, aliases, aggregates, params, sq)?;
            if matches!(v.as_ref(), ValueRef::Null) {
                return Ok(EvalVal::Borrowed(ValueRef::Null));
            }
            Ok(EvalVal::Owned(Value::Text(
                value_to_text_cow(v.as_ref()).to_ascii_uppercase(),
            )))
        }
        "SUBSTR" | "SUBSTRING" => {
            let v = eval_expr_in_scope(
                &args[0],
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            let start_v = eval_expr_in_scope(
                &args[1],
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            let len_v = if args.len() == 3 {
                Some(eval_expr_in_scope(
                    &args[2], columns, row, aliases, aggregates, params, sq,
                )?)
            } else {
                None
            };
            if matches!(v.as_ref(), ValueRef::Null)
                || matches!(start_v.as_ref(), ValueRef::Null)
                || len_v
                    .as_ref()
                    .is_some_and(|l| matches!(l.as_ref(), ValueRef::Null))
            {
                return Ok(EvalVal::Borrowed(ValueRef::Null));
            }
            let start = cast_to_i64(start_v.as_ref());
            let len_opt = len_v.map(|l| cast_to_i64(l.as_ref()));
            if let ValueRef::Blob(bytes) = v.as_ref() {
                let slice = sqlite_substr_range(bytes.len(), start, len_opt);
                Ok(EvalVal::Owned(Value::Blob(
                    bytes[slice.0..slice.1].to_vec(),
                )))
            } else {
                let s = value_to_text_cow(v.as_ref());
                let chars: Vec<char> = s.chars().collect();
                let (lo, hi) = sqlite_substr_range(chars.len(), start, len_opt);
                Ok(EvalVal::Owned(Value::Text(chars[lo..hi].iter().collect())))
            }
        }
        "INSTR" => {
            let hay = eval_expr_in_scope(
                &args[0],
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            let ndl = eval_expr_in_scope(&args[1], columns, row, aliases, aggregates, params, sq)?;
            if matches!(hay.as_ref(), ValueRef::Null) || matches!(ndl.as_ref(), ValueRef::Null) {
                return Ok(EvalVal::Borrowed(ValueRef::Null));
            }
            if let (ValueRef::Blob(h), ValueRef::Blob(n)) = (hay.as_ref(), ndl.as_ref()) {
                let pos = if n.is_empty() {
                    1
                } else {
                    h.windows(n.len())
                        .position(|w| w == n)
                        .map_or(0, |p| i64::try_from(p + 1).unwrap_or(i64::MAX))
                };
                return Ok(EvalVal::Owned(Value::Integer(pos)));
            }
            let h_str = value_to_text_cow(hay.as_ref());
            let n_str = value_to_text_cow(ndl.as_ref());
            let pos = if n_str.is_empty() {
                1
            } else if let Some(byte_idx) = h_str.find(n_str.as_ref()) {
                i64::try_from(h_str[..byte_idx].chars().count() + 1).unwrap_or(i64::MAX)
            } else {
                0
            };
            Ok(EvalVal::Owned(Value::Integer(pos)))
        }
        "REPLACE" => {
            let s = eval_expr_in_scope(
                &args[0],
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            let from = eval_expr_in_scope(
                &args[1],
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            let to = eval_expr_in_scope(&args[2], columns, row, aliases, aggregates, params, sq)?;
            if matches!(s.as_ref(), ValueRef::Null)
                || matches!(from.as_ref(), ValueRef::Null)
                || matches!(to.as_ref(), ValueRef::Null)
            {
                return Ok(EvalVal::Borrowed(ValueRef::Null));
            }
            let s_str = value_to_text_cow(s.as_ref());
            let from_str = value_to_text_cow(from.as_ref());
            let to_str = value_to_text_cow(to.as_ref());
            if from_str.is_empty() {
                Ok(EvalVal::Owned(Value::Text(s_str.into_owned())))
            } else {
                Ok(EvalVal::Owned(Value::Text(
                    s_str.replace(from_str.as_ref(), to_str.as_ref()),
                )))
            }
        }
        "TRIM" | "LTRIM" | "RTRIM" => {
            let s = eval_expr_in_scope(
                &args[0],
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            let chars_v = if args.len() == 2 {
                Some(eval_expr_in_scope(
                    &args[1], columns, row, aliases, aggregates, params, sq,
                )?)
            } else {
                None
            };
            if matches!(s.as_ref(), ValueRef::Null)
                || chars_v
                    .as_ref()
                    .is_some_and(|c| matches!(c.as_ref(), ValueRef::Null))
            {
                return Ok(EvalVal::Borrowed(ValueRef::Null));
            }
            let s_str = value_to_text_cow(s.as_ref());
            let trim_chars: Vec<char> = chars_v.map_or_else(
                || vec![' '],
                |c| value_to_text_cow(c.as_ref()).chars().collect(),
            );
            let trimmed = match upper.as_str() {
                "TRIM" => s_str.trim_matches(trim_chars.as_slice()),
                "LTRIM" => s_str.trim_start_matches(trim_chars.as_slice()),
                _ => s_str.trim_end_matches(trim_chars.as_slice()),
            };
            Ok(EvalVal::Owned(Value::Text(trimmed.to_owned())))
        }
        "HEX" => {
            let v = eval_expr_in_scope(&args[0], columns, row, aliases, aggregates, params, sq)?;
            if matches!(v.as_ref(), ValueRef::Null) {
                return Ok(EvalVal::Owned(Value::Text(String::new())));
            }
            let text_cow;
            let bytes: &[u8] = match v.as_ref() {
                ValueRef::Blob(b) => b,
                other => {
                    text_cow = value_to_text_cow(other);
                    text_cow.as_bytes()
                }
            };
            let mut out = String::with_capacity(bytes.len() * 2);
            for b in bytes {
                use std::fmt::Write as _;
                let _ = write!(out, "{b:02X}");
            }
            Ok(EvalVal::Owned(Value::Text(out)))
        }
        "ZEROBLOB" => {
            let v = eval_expr_in_scope(&args[0], columns, row, aliases, aggregates, params, sq)?;
            let n = if matches!(v.as_ref(), ValueRef::Null) {
                0
            } else {
                usize::try_from(cast_to_i64(v.as_ref()).max(0)).unwrap_or(usize::MAX)
            };
            if n > 100_000_000 {
                return Err(EngineError::Execution("string or blob too big".to_owned()));
            }
            Ok(EvalVal::Owned(Value::Blob(vec![0u8; n])))
        }
        "PRINTF" => {
            let fmt_v = eval_expr_in_scope(
                &args[0],
                columns,
                row,
                aliases,
                aggregates,
                params,
                sq.as_mut().map(SubqueryEnv::reborrow),
            )?;
            if matches!(fmt_v.as_ref(), ValueRef::Null) {
                return Ok(EvalVal::Borrowed(ValueRef::Null));
            }
            let fmt_str = value_to_text_cow(fmt_v.as_ref());
            let mut eval_args = Vec::with_capacity(args.len().saturating_sub(1));
            for arg in &args[1..] {
                eval_args.push(
                    eval_expr_in_scope(
                        arg,
                        columns,
                        row,
                        aliases,
                        aggregates,
                        params,
                        sq.as_mut().map(SubqueryEnv::reborrow),
                    )?
                    .into_owned(),
                );
            }
            Ok(EvalVal::Owned(Value::Text(eval_sqlite_printf(
                &fmt_str, &eval_args,
            ))))
        }
        _ => Err(EngineError::Execution(format!(
            "unsupported scalar function: {name}"
        ))),
    }
}

fn sqlite_substr_range(total_len: usize, start_1: i64, len_opt: Option<i64>) -> (usize, usize) {
    let total = total_len as i128;
    let mut p0 = match start_1.cmp(&0) {
        Ordering::Greater => i128::from(start_1) - 1,
        Ordering::Less => total + i128::from(start_1),
        Ordering::Equal => -1,
    };
    let mut len = match len_opt {
        Some(l) => i128::from(l),
        None => total.max(0),
    };
    if len < 0 {
        len = -len;
        p0 -= len;
    }
    if start_1 == 0 && len_opt.is_some() && p0 < 0 {
        len = (len + p0).max(0);
        p0 = 0;
    }
    if p0 < 0 {
        if len_opt.is_some() {
            len = (len + p0).max(0);
        }
        p0 = 0;
    }
    let lo = usize::try_from(p0.clamp(0, total)).unwrap_or(0);
    let hi = usize::try_from((p0 + len).clamp(p0, total)).unwrap_or(lo);
    (lo, hi.max(lo))
}

fn eval_sqlite_printf(fmt: &str, args: &[Value]) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let bytes = fmt.as_bytes();
    let mut i = 0;
    let mut arg_idx = 0;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            let ch = fmt[i..].chars().next().unwrap_or('\0');
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        i += 1;
        if i < bytes.len() && bytes[i] == b'%' {
            out.push('%');
            i += 1;
            continue;
        }
        while i < bytes.len() && matches!(bytes[i], b'-' | b'+' | b' ' | b'#' | b'0') {
            i += 1;
        }
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        let mut prec: Option<usize> = None;
        if i < bytes.len() && bytes[i] == b'.' {
            i += 1;
            let pstart = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            prec = fmt[pstart..i].parse::<usize>().ok();
        }
        if i >= bytes.len() {
            break;
        }
        let spec = bytes[i];
        i += 1;
        let val = args.get(arg_idx).unwrap_or(&Value::Null);
        arg_idx += 1;
        match spec {
            b'd' | b'i' => {
                let _ = write!(out, "{}", cast_to_i64(val.as_ref()));
            }
            b'u' => {
                let _ = write!(out, "{}", cast_to_i64(val.as_ref()).cast_unsigned());
            }
            b'x' => {
                let _ = write!(out, "{:x}", cast_to_i64(val.as_ref()).cast_unsigned());
            }
            b'X' => {
                let _ = write!(out, "{:X}", cast_to_i64(val.as_ref()).cast_unsigned());
            }
            b'o' => {
                let _ = write!(out, "{:o}", cast_to_i64(val.as_ref()).cast_unsigned());
            }
            b'e'..=b'g' => {
                let f = cast_to_f64(val.as_ref());
                if let Some(p) = prec {
                    let _ = write!(out, "{f:.p$}");
                } else {
                    let _ = write!(out, "{f}");
                }
            }
            b's' => {
                if !matches!(val, Value::Null) {
                    out.push_str(&value_to_text_cow(val.as_ref()));
                }
            }
            b'q' => {
                if matches!(val, Value::Null) {
                    out.push_str("(NULL)");
                } else {
                    let s = value_to_text_cow(val.as_ref());
                    out.push_str(&s.replace('\'', "''"));
                }
            }
            b'Q' => {
                if matches!(val, Value::Null) {
                    out.push_str("NULL");
                } else {
                    let s = value_to_text_cow(val.as_ref());
                    out.push('\'');
                    out.push_str(&s.replace('\'', "''"));
                    out.push('\'');
                }
            }
            _ => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use sqlite_types::{Affinity, Value};

    use super::{eval_expr, is_truthy};
    use crate::schema::ColumnSchema;
    use crate::sql::{BinaryOp, Expr, Literal, UnaryOp};

    fn sample_cols() -> Vec<ColumnSchema> {
        vec![
            ColumnSchema {
                name: "age".to_owned(),
                data_type: "INTEGER".to_owned(),
                affinity: Affinity::Integer,
                primary_key: false,
                pk_ordinal: 0,
                not_null: false,
                unique: false,
                is_rowid_alias: false,
                default_value: Value::Null,
                default_expr: None,
                default_sql: None,
                collation: sqlite_types::Collation::Binary,
                generated: None,
            },
            ColumnSchema {
                name: "note".to_owned(),
                data_type: "TEXT".to_owned(),
                affinity: Affinity::Text,
                primary_key: false,
                pk_ordinal: 0,
                not_null: false,
                unique: false,
                is_rowid_alias: false,
                default_value: Value::Null,
                default_expr: None,
                default_sql: None,
                collation: sqlite_types::Collation::Binary,
                generated: None,
            },
        ]
    }

    #[test]
    fn three_valued_boolean_logic_matches_sqlite() {
        let cols = sample_cols();
        let row = [Value::Integer(1), Value::Null];

        let null_col = Expr::Column {
            table: None,
            name: "note".to_owned(),
        };
        let one = Expr::Literal(Literal::Integer(1));
        let zero = Expr::Literal(Literal::Integer(0));

        // NULL AND 0 -> 0
        let null_and_zero = Expr::Binary {
            left: Box::new(null_col.clone()),
            op: BinaryOp::And,
            right: Box::new(zero.clone()),
        };
        assert_eq!(
            eval_expr(&null_and_zero, &cols, &row, &[]).expect("eval"),
            Value::Integer(0)
        );

        // NULL AND 1 -> NULL
        let null_and_one = Expr::Binary {
            left: Box::new(null_col.clone()),
            op: BinaryOp::And,
            right: Box::new(one.clone()),
        };
        let val = eval_expr(&null_and_one, &cols, &row, &[]).expect("eval");
        assert_eq!(val, Value::Null);
        assert!(!is_truthy(&val));

        // NULL OR 1 -> 1
        let null_or_one = Expr::Binary {
            left: Box::new(null_col.clone()),
            op: BinaryOp::Or,
            right: Box::new(one),
        };
        assert_eq!(
            eval_expr(&null_or_one, &cols, &row, &[]).expect("eval"),
            Value::Integer(1)
        );

        // NOT NULL -> NULL; NULL IS NULL -> 1; NULL IS NOT NULL -> 0
        let not_null = Expr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(null_col.clone()),
        };
        assert_eq!(
            eval_expr(&not_null, &cols, &row, &[]).expect("eval"),
            Value::Null
        );

        let is_null = Expr::Unary {
            op: UnaryOp::IsNull,
            expr: Box::new(null_col.clone()),
        };
        assert_eq!(
            eval_expr(&is_null, &cols, &row, &[]).expect("eval"),
            Value::Integer(1)
        );

        let is_not_null = Expr::Unary {
            op: UnaryOp::IsNotNull,
            expr: Box::new(null_col),
        };
        assert_eq!(
            eval_expr(&is_not_null, &cols, &row, &[]).expect("eval"),
            Value::Integer(0)
        );

        // Division by zero produces NULL in SQLite.
        let div_zero = Expr::Binary {
            left: Box::new(Expr::Literal(Literal::Integer(5))),
            op: BinaryOp::Div,
            right: Box::new(zero),
        };
        assert_eq!(
            eval_expr(&div_zero, &cols, &row, &[]).expect("eval"),
            Value::Null
        );
    }
}
