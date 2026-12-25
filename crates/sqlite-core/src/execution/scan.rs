//! Row materialization from B-tree leaf cells and `TableSchema`.

use sqlite_types::{TableLeafCell, Value};

use crate::execution::EngineError;
use crate::execution::expression::eval_expr_with_params;
use crate::schema::TableSchema;

/// Evaluates `GENERATED ALWAYS AS (...)` columns in topological order on `row`.
///
/// When `only_virtual` is `true`, only `VIRTUAL` columns are computed (used on read, where
/// `STORED` columns are already present in the B-tree payload).
///
/// # Errors
/// Returns [`EngineError`] if evaluating a generated column expression fails.
pub fn populate_generated_columns(
    schema: &TableSchema,
    row: &mut [Value],
    only_virtual: bool,
) -> Result<(), EngineError> {
    for &idx in &schema.gen_eval_order {
        let col = &schema.columns[idx];
        let Some(ref gen_def) = col.generated else {
            continue;
        };
        if only_virtual && !col.is_virtual_generated() {
            continue;
        }
        let val = crate::execution::datetime::schema_eval(|| {
            eval_expr_with_params(&gen_def.expr, &schema.columns, row, &[], &[])
        })?;
        row[idx] = col.apply_affinity(val);
    }
    Ok(())
}

/// Strips `VIRTUAL` generated columns from a full logical row for Format 3 B-tree encoding.
#[must_use]
pub fn strip_virtual_columns(schema: &TableSchema, full_row: &[Value]) -> Vec<Value> {
    if !schema.has_virtual_columns() {
        return full_row.to_vec();
    }
    schema
        .columns
        .iter()
        .enumerate()
        .filter(|(_, col)| !col.is_virtual_generated())
        .map(|(idx, _)| full_row.get(idx).cloned().unwrap_or(Value::Null))
        .collect()
}

#[must_use]
fn coerce_on_read_if_strict_real(schema: &TableSchema, col_idx: usize, val: Value) -> Value {
    if schema.strict
        && schema.columns[col_idx].affinity == sqlite_types::Affinity::Real
        && let Value::Integer(n) = val
    {
        #[allow(clippy::cast_precision_loss)]
        return Value::Real(n as f64);
    }
    val
}

/// Reconstructs logical column values from a borrowed B-tree [`TableLeafCell`].
///
/// If the table defines an `INTEGER PRIMARY KEY` rowid-alias column, its slot
/// is populated with `Value::Integer(cell.rowid)`. `VIRTUAL` generated columns
/// are omitted from the on-disk record and evaluated on read.
#[must_use]
pub fn materialize_row(schema: &TableSchema, cell: &TableLeafCell) -> Vec<Value> {
    if !schema.has_virtual_columns() {
        let mut row = Vec::with_capacity(schema.columns.len());
        for (idx, col) in schema.columns.iter().enumerate() {
            if col.is_rowid_alias {
                row.push(Value::Integer(cell.rowid));
            } else {
                let raw = cell
                    .values
                    .get(idx)
                    .cloned()
                    .unwrap_or_else(|| col.default_value.clone());
                row.push(coerce_on_read_if_strict_real(schema, idx, raw));
            }
        }
        return row;
    }

    let mut row = Vec::with_capacity(schema.columns.len());
    let mut phys_idx = 0usize;
    for (idx, col) in schema.columns.iter().enumerate() {
        if col.is_virtual_generated() {
            row.push(Value::Null);
        } else if col.is_rowid_alias {
            row.push(Value::Integer(cell.rowid));
            phys_idx += 1;
        } else {
            let raw = cell
                .values
                .get(phys_idx)
                .cloned()
                .unwrap_or_else(|| col.default_value.clone());
            row.push(coerce_on_read_if_strict_real(schema, idx, raw));
            phys_idx += 1;
        }
    }
    let _ = populate_generated_columns(schema, &mut row, true);
    row
}

/// Reconstructs logical column values by taking ownership of an owned [`TableLeafCell`],
/// avoiding cloning `Text` and `Blob` values during full table scans.
#[must_use]
pub fn materialize_row_owned(schema: &TableSchema, cell: TableLeafCell) -> Vec<Value> {
    if schema.has_virtual_columns() {
        return materialize_row(schema, &cell);
    }
    let col_count = schema.columns.len();
    let rowid = cell.rowid;
    let mut values = cell.values;
    if values.len() < col_count {
        for col in &schema.columns[values.len()..col_count] {
            values.push(col.default_value.clone());
        }
    } else if values.len() > col_count {
        values.truncate(col_count);
    }
    if schema.strict {
        for (idx, val) in values.iter_mut().enumerate() {
            if schema.columns[idx].affinity == sqlite_types::Affinity::Real
                && let Value::Integer(n) = *val
            {
                #[allow(clippy::cast_precision_loss)]
                {
                    *val = Value::Real(n as f64);
                }
            }
        }
    }
    if let Some(alias_idx) = schema.rowid_alias_index() {
        values[alias_idx] = Value::Integer(rowid);
    }
    values
}
