//! Row materialization from B-tree leaf cells and `TableSchema`.

use sqlite_types::{TableLeafCell, Value};

use crate::schema::TableSchema;

/// Reconstructs logical column values from a borrowed B-tree [`TableLeafCell`].
///
/// If the table defines an `INTEGER PRIMARY KEY` rowid-alias column, its slot
/// is populated with `Value::Integer(cell.rowid)`.
#[must_use]
pub fn materialize_row(schema: &TableSchema, cell: &TableLeafCell) -> Vec<Value> {
    let mut row = Vec::with_capacity(schema.columns.len());
    for (idx, col) in schema.columns.iter().enumerate() {
        if col.is_rowid_alias {
            row.push(Value::Integer(cell.rowid));
        } else {
            row.push(
                cell.values
                    .get(idx)
                    .cloned()
                    .unwrap_or_else(|| col.default_value.clone()),
            );
        }
    }
    row
}

/// Reconstructs logical column values by taking ownership of an owned [`TableLeafCell`],
/// avoiding cloning `Text` and `Blob` values during full table scans.
#[must_use]
pub fn materialize_row_owned(schema: &TableSchema, cell: TableLeafCell) -> Vec<Value> {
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
    if let Some(alias_idx) = schema.rowid_alias_index() {
        values[alias_idx] = Value::Integer(rowid);
    }
    values
}
