//! Expression evaluation with SQLite three-valued logic and comparison semantics.

use std::cell::Cell;
use std::cmp::Ordering;

use sqlite_types::{Affinity, BorrowedRecord, Value, ValueRef};

use crate::execution::EngineError;
use crate::schema::table::{apply_value_affinity, real_to_exact_i64};
use crate::schema::{BoundColumn, ColumnSchema};
use crate::sql::{BinaryOp, Expr, Literal, UnaryOp};

/// Borrowed or owned evaluated SQL value used to avoid allocating intermediate `Value`s.
#[derive(Debug, Clone)]
pub(crate) enum EvalVal<'a> {
    Borrowed(ValueRef<'a>),
    Owned(Value),
}

impl EvalVal<'_> {
    #[inline]
    pub(crate) fn as_ref(&self) -> ValueRef<'_> {
        match self {
            Self::Borrowed(v) => *v,
            Self::Owned(v) => v.as_ref(),
        }
    }

    #[inline]
    pub(crate) fn into_owned(self) -> Value {
        match self {
            Self::Borrowed(v) => v.to_owned(),
            Self::Owned(v) => v,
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
            Self::Owned(v) => {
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

#[derive(Clone, Copy)]
enum ColumnScope<'a> {
    Plain(&'a [ColumnSchema]),
    Bound(&'a [BoundColumn]),
}

/// Evaluates an [`Expr`] against a single-table row of column values and optional projection aliases.
///
/// # Errors
/// Returns [`EngineError::Execution`] if a referenced column name cannot be resolved.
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
    )
    .map(EvalVal::into_owned)
}

/// Evaluates an [`Expr`] against bound multi-table columns, projection aliases, and optional
/// aggregate bindings.
///
/// # Errors
/// Returns [`EngineError::Execution`] if a column reference is unresolved/ambiguous or an
/// aggregate function has no computed binding.
pub fn eval_bound_expr(
    expr: &Expr,
    columns: &[BoundColumn],
    row: &[Value],
    aliases: &[(&str, &Value)],
    aggregates: &[AggregateBinding<'_>],
) -> Result<Value, EngineError> {
    eval_bound_expr_with_params(expr, columns, row, aliases, aggregates, &[])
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
    )
}

/// Marks `needed[idx] = true` for every column in `columns` referenced by `expr`.
pub(crate) fn collect_expr_required_cols(
    expr: &Expr,
    columns: &[BoundColumn],
    needed: &mut [bool],
) -> Result<(), EngineError> {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } => Ok(()),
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
        Expr::Function { args, .. } => {
            for arg in args {
                collect_expr_required_cols(arg, columns, needed)?;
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

fn eval_expr_in_scope<'a, R: BorrowedRowAccess<'a>>(
    expr: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
) -> Result<EvalVal<'a>, EngineError> {
    match expr {
        Expr::Literal(lit) => Ok(EvalVal::Borrowed(eval_literal_ref(lit))),
        Expr::Parameter { index, .. } => Ok(EvalVal::Borrowed(
            params.get(*index).map_or(ValueRef::Null, Value::as_ref),
        )),
        Expr::Column { table, name } => {
            resolve_column_ref(table.as_deref(), name, columns, row, aliases)
        }
        Expr::Function { .. } => {
            for binding in aggregates {
                if binding.expr == expr {
                    return Ok(EvalVal::Borrowed(binding.value.as_ref()));
                }
            }
            Err(EngineError::Execution(format!(
                "unbound function/aggregate expression: {expr:?}"
            )))
        }
        Expr::Unary { op, expr } => {
            eval_unary(*op, expr, columns, row, aliases, aggregates, params)
        }
        Expr::Collate { expr, collation } => {
            let _ = crate::schema::table::parse_collation_name(
                Some(collation.as_str()),
                sqlite_types::Collation::Binary,
            )?;
            eval_expr_in_scope(expr, columns, row, aliases, aggregates, params)
        }
        Expr::Binary { left, op, right } => {
            eval_binary(left, *op, right, columns, row, aliases, aggregates, params)
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => eval_between(
            expr, low, high, *negated, columns, row, aliases, aggregates, params,
        ),
        Expr::InList {
            expr,
            list,
            negated,
        } => eval_in_list(
            expr, list, *negated, columns, row, aliases, aggregates, params,
        ),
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
        ColumnScope::Bound(cols) => {
            let idx = resolve_bound_column_index(table, name, cols)?;
            return Ok(EvalVal::Borrowed(row.col_ref(idx)?));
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

fn eval_unary<'a, R: BorrowedRowAccess<'a>>(
    op: UnaryOp,
    inner: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
) -> Result<EvalVal<'a>, EngineError> {
    let val = eval_expr_in_scope(inner, columns, row, aliases, aggregates, params)?;
    Ok(EvalVal::Borrowed(match op {
        UnaryOp::IsNull => ValueRef::Integer(i64::from(matches!(val.as_ref(), ValueRef::Null))),
        UnaryOp::IsNotNull => ValueRef::Integer(i64::from(!matches!(val.as_ref(), ValueRef::Null))),
        UnaryOp::Not => match sql_bool_ref(val.as_ref()) {
            None => ValueRef::Null,
            Some(flag) => ValueRef::Integer(i64::from(!flag)),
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
fn eval_binary<'a, R: BorrowedRowAccess<'a>>(
    left: &'a Expr,
    op: BinaryOp,
    right: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
) -> Result<EvalVal<'a>, EngineError> {
    if op == BinaryOp::And {
        return eval_and(left, right, columns, row, aliases, aggregates, params);
    }
    if op == BinaryOp::Or {
        return eval_or(left, right, columns, row, aliases, aggregates, params);
    }

    let lhs = eval_expr_in_scope(left, columns, row, aliases, aggregates, params)?;
    let rhs = eval_expr_in_scope(right, columns, row, aliases, aggregates, params)?;

    if matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::Neq
            | BinaryOp::Lt
            | BinaryOp::Lte
            | BinaryOp::Gt
            | BinaryOp::Gte
            | BinaryOp::Is
            | BinaryOp::IsNot
    ) {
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
) -> Result<EvalVal<'a>, EngineError> {
    let val = eval_expr_in_scope(subject, columns, row, aliases, aggregates, params)?;
    let low_val = eval_expr_in_scope(low, columns, row, aliases, aggregates, params)?;
    let high_val = eval_expr_in_scope(high, columns, row, aliases, aggregates, params)?;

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
) -> Result<EvalVal<'a>, EngineError> {
    let sub_val = eval_expr_in_scope(subject, columns, row, aliases, aggregates, params)?;
    if list.is_empty() {
        return Ok(EvalVal::Borrowed(ValueRef::Integer(i64::from(negated))));
    }
    if matches!(sub_val.as_ref(), ValueRef::Null) {
        return Ok(EvalVal::Borrowed(ValueRef::Null));
    }

    let aff_sub = expr_affinity(subject, columns);
    let mut saw_null = false;
    for item_expr in list {
        let item_val = eval_expr_in_scope(item_expr, columns, row, aliases, aggregates, params)?;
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
        EvalVal::Owned(v) => EvalVal::Owned(apply_value_affinity(affinity, v)),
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
            (Affinity::Text, ValueRef::Real(num)) => EvalVal::Owned(Value::Text(num.to_string())),
            (_, other) => EvalVal::Borrowed(other),
        },
    }
}

fn eval_and<'a, R: BorrowedRowAccess<'a>>(
    left: &'a Expr,
    right: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
) -> Result<EvalVal<'a>, EngineError> {
    let lhs =
        sql_bool_ref(eval_expr_in_scope(left, columns, row, aliases, aggregates, params)?.as_ref());
    if lhs == Some(false) {
        return Ok(EvalVal::Borrowed(ValueRef::Integer(0)));
    }
    let rhs = sql_bool_ref(
        eval_expr_in_scope(right, columns, row, aliases, aggregates, params)?.as_ref(),
    );
    Ok(EvalVal::Borrowed(match (lhs, rhs) {
        (Some(false), _) | (_, Some(false)) => ValueRef::Integer(0),
        (Some(true), Some(true)) => ValueRef::Integer(1),
        _ => ValueRef::Null,
    }))
}

fn eval_or<'a, R: BorrowedRowAccess<'a>>(
    left: &'a Expr,
    right: &'a Expr,
    columns: ColumnScope<'_>,
    row: &R,
    aliases: &[(&str, &'a Value)],
    aggregates: &[AggregateBinding<'a>],
    params: &'a [Value],
) -> Result<EvalVal<'a>, EngineError> {
    let lhs =
        sql_bool_ref(eval_expr_in_scope(left, columns, row, aliases, aggregates, params)?.as_ref());
    if lhs == Some(true) {
        return Ok(EvalVal::Borrowed(ValueRef::Integer(1)));
    }
    let rhs = sql_bool_ref(
        eval_expr_in_scope(right, columns, row, aliases, aggregates, params)?.as_ref(),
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

fn eval_arithmetic_ref(lhs: ValueRef<'_>, op: BinaryOp, rhs: ValueRef<'_>) -> ValueRef<'static> {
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
    match op {
        BinaryOp::Div if y == 0.0 => ValueRef::Null,
        BinaryOp::Add => ValueRef::Real(x + y),
        BinaryOp::Sub => ValueRef::Real(x - y),
        BinaryOp::Mul => ValueRef::Real(x * y),
        BinaryOp::Div => ValueRef::Real(x / y),
        _ => unreachable!("non-arithmetic op"),
    }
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
                default_sql: None,
                collation: sqlite_types::Collation::Binary,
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
                default_sql: None,
                collation: sqlite_types::Collation::Binary,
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
