//! Table functions receive evaluated SQL values once per input binding.
use super::{EngineError, expression::eval_bound_expr_with_params};
use crate::{Value, schema::BoundColumn, sql::Expr};
/// Owned output rows. The statement reader cannot escape into this iterator.
pub type TvfCursor = Box<dyn Iterator<Item = Result<Vec<Value>, EngineError>>>;
pub(crate) type Cursor = TvfCursor;
pub(crate) trait Builtin: Sync {
    fn name(&self) -> &'static str;
    fn columns(&self) -> &'static [&'static str];
    /// Index of a JSON value immediately followed by its runtime type, if present.
    fn json_value_column(&self) -> Option<usize> {
        None
    }
    fn accepts(&self, n: usize) -> bool;
    fn open(&self, args: &[Value]) -> Result<Cursor, EngineError>;
}
pub(crate) fn lookup(name: &str) -> Option<&'static dyn Builtin> {
    super::json::tvf::FUNCTIONS
        .iter()
        .copied()
        .find(|f| f.name().eq_ignore_ascii_case(name))
}
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct InputRows {
    pub name: String,
    pub columns: Vec<crate::schema::ColumnSchema>,
    pub rows: std::sync::Arc<Vec<Vec<Value>>>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Source {
    pub(crate) tables: Option<std::sync::Arc<SnapshotSchema>>,
    pub(crate) data: Option<std::sync::Arc<Vec<Vec<Value>>>>,
    pub(crate) name: Option<String>,
    pub(crate) rows: Vec<Vec<Expr>>,
}
impl Source {
    pub(super) fn open<R: QueryReader>(
        &self,
        ctx: &mut ExecutorSubqueryContext<'_, R>,
        cols: &[BoundColumn],
        row: &[Value],
        params: &[Value],
    ) -> Result<Cursor, EngineError> {
        if let Some(data) = &self.data {
            let data = data.clone();
            return Ok(Box::new((0..data.len()).map(move |i| Ok(data[i].clone()))));
        }
        let eval = |expr: &Expr| eval_bound_expr_with_params(expr, cols, row, &[], &[], params);
        if let Some(name) = &self.name {
            let args = self.rows[0]
                .iter()
                .map(eval)
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(tables) = &self.tables {
                let f = custom(name).ok_or_else(|| {
                    EngineError::Execution(format!("unknown table function: {name}"))
                })?;
                let width = f.columns().len();
                let cursor = f.open(
                    &mut TvfContext {
                        tables,
                        reader: ctx,
                    },
                    &args,
                )?;
                return Ok(Box::new(cursor.map(move |row| {
                    crate::runtime::tick()?;
                    let row = row?;
                    if row.len() != width {
                        return Err(EngineError::Execution(
                            "wrong table function row width".into(),
                        ));
                    }
                    crate::runtime::row(&row)?;
                    Ok(row)
                })));
            }
            let f = lookup(name)
                .ok_or_else(|| EngineError::Execution(format!("unknown table function: {name}")))?;
            return f.open(&args);
        }
        let mut out = Vec::new();
        for exprs in &self.rows {
            crate::runtime::tick()?;
            out.push(exprs.iter().map(eval).collect::<Result<Vec<_>, _>>()?);
        }
        Ok(Box::new(out.into_iter().map(Ok)))
    }
}

use super::executor::{ExecutorSubqueryContext, QueryReader};
use crate::schema::{IndexSchema, TableSchema};
use sqlite_types::{IndexRangeBound, ValueRef, read_single_column_ref};
#[derive(Debug, PartialEq)]
pub(crate) struct SnapshotSchema {
    pub tables: Vec<TableSchema>,
    pub indexes: Vec<IndexSchema>,
}
use sqlite_types::{ScanControl, TableLeafCell, decode_record};

/// Connection-local table function. Called once per input binding.
pub trait TableValuedFn: Send + Sync {
    /// Stable, unique output names in result order.
    fn columns(&self) -> &'static [&'static str];
    /// Whether the planner should accept this argument count.
    fn accepts(&self, argc: usize) -> bool;
    /// Evaluate arguments against the calling statement's snapshot.
    /// # Errors
    /// Argument and scan failures abort the statement.
    fn open(&self, ctx: &mut TvfContext<'_>, args: &[Value]) -> Result<TvfCursor, EngineError>;
}
pub(crate) fn custom(name: &str) -> Option<std::sync::Arc<dyn TableValuedFn>> {
    crate::runtime::extensions(|ext| {
        ext.tables
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, f)| f.clone())
    })
}

type Visitor<'a> = dyn FnMut(i64, &[Value]) -> Result<(), EngineError> + 'a;
type RawVisitor<'a> = dyn FnMut(i64, &[u8]) -> Result<(), EngineError> + 'a;
type IndexVisitor<'a> = dyn FnMut(&[Value]) -> Result<(), EngineError> + 'a;
trait Snapshot {
    fn raw(
        &mut self,
        table: &TableSchema,
        id: Option<i64>,
        visit: &mut RawVisitor<'_>,
    ) -> Result<(), EngineError>;
    fn index(
        &mut self,
        index: &IndexSchema,
        eq: &[Value],
        prefix: Option<&str>,
        visit: &mut IndexVisitor<'_>,
    ) -> Result<(), EngineError>;
    fn visit(
        &mut self,
        table: &TableSchema,
        id: Option<i64>,
        visit: &mut Visitor<'_>,
    ) -> Result<(), EngineError>;
}
impl<R: QueryReader> Snapshot for ExecutorSubqueryContext<'_, R> {
    fn raw(
        &mut self,
        table: &TableSchema,
        id: Option<i64>,
        visit: &mut RawVisitor<'_>,
    ) -> Result<(), EngineError> {
        let mut on_row = |key, payload: &[u8]| {
            visit(key, payload)?;
            Ok(ScanControl::Continue)
        };
        if id.is_some() {
            self.reader.visit_table_range_stream_with_metrics(
                table.root_page,
                id,
                id,
                false,
                self.stats,
                &mut on_row,
            )
        } else {
            self.reader
                .visit_table_stream_with_metrics(table.root_page, self.stats, &mut on_row)
        }
    }
    fn index(
        &mut self,
        index: &IndexSchema,
        eq: &[Value],
        prefix: Option<&str>,
        visit: &mut IndexVisitor<'_>,
    ) -> Result<(), EngineError> {
        let lower = prefix.map(|s| IndexRangeBound {
            value: Value::Text(s.to_owned()),
            inclusive: true,
        });
        self.reader.visit_index_range_stream_with_metrics(
            super::executor::IndexSeekRequest {
                root_page: index.root_page,
                specs: &index.specs(),
                eq_prefix: eq,
                range_lower: lower.as_ref(),
                range_upper: None,
                reverse: false,
            },
            self.stats,
            &mut |payload| {
                crate::runtime::tick()?;
                let row = decode_record(payload)
                    .map_err(|e| EngineError::Execution(format!("invalid index entry: {e}")))?;
                if let Some(s) = prefix
                    && !matches!(row.first(),Some(Value::Text(t)) if t.starts_with(s))
                {
                    return Ok(ScanControl::Stop);
                }
                crate::runtime::row(&row)?;
                visit(&row)?;
                Ok(ScanControl::Continue)
            },
        )
    }
    fn visit(
        &mut self,
        table: &TableSchema,
        id: Option<i64>,
        visit: &mut Visitor<'_>,
    ) -> Result<(), EngineError> {
        let mut emit = |cell: TableLeafCell| {
            crate::runtime::tick()?;
            let id = cell.rowid;
            let row = super::scan::materialize_row_owned(table, cell);
            crate::runtime::row(&row)?;
            visit(id, &row)
        };
        if let Some(id) = id {
            if let Some(cell) =
                self.reader
                    .lookup_table_row_with_metrics(table.root_page, id, self.stats)?
            {
                emit(cell)?;
            }
            return Ok(());
        }
        self.reader.visit_table_stream_with_metrics(
            table.root_page,
            self.stats,
            &mut |rowid, payload| {
                let values = decode_record(payload)
                    .map_err(|e| EngineError::Execution(format!("corrupt record: {e}")))?;
                emit(TableLeafCell { rowid, values })?;
                Ok(ScanControl::Continue)
            },
        )
    }
}

/// Read-only access to ordinary main-schema rowid tables in the active transaction.
#[non_exhaustive]
pub struct TvfContext<'a> {
    tables: &'a SnapshotSchema,
    reader: &'a mut dyn Snapshot,
}
impl<'a> TvfContext<'a> {
    fn table(&self, name: &str) -> Result<&'a TableSchema, EngineError> {
        self.tables
            .tables
            .iter()
            .find(|s| s.name.eq_ignore_ascii_case(name) && s.without_rowid_layout().is_none())
            .ok_or_else(|| {
                EngineError::Execution(format!("unknown or unsupported rowid table: {name}"))
            })
    }
    /// Resolve a literal column name to its zero-based slot.
    /// # Errors
    /// Unknown table or column.
    pub fn column_index(&self, table: &str, column: &str) -> Result<usize, EngineError> {
        self.table(table)?
            .column_index(column)
            .ok_or_else(|| EngineError::Execution(format!("unknown column: {column}")))
    }
    /// Stream rows in rowid order. Each visit polls interrupts and checks size limits.
    /// # Errors
    /// Propagates storage, runtime and visitor errors.
    pub fn scan(
        &mut self,
        table: &str,
        mut visit: impl FnMut(i64, &[Value]) -> Result<(), EngineError>,
    ) -> Result<(), EngineError> {
        let schema = self.table(table)?;
        self.reader.visit(schema, None, &mut visit)
    }
    /// Fetch a single row for a second-stage lookup.
    /// # Errors
    /// Propagates storage and runtime errors.
    pub fn lookup(&mut self, table: &str, id: i64) -> Result<Option<Vec<Value>>, EngineError> {
        let schema = self.table(table)?;
        let mut result = None;
        self.reader.visit(schema, Some(id), &mut |_, row| {
            result = Some(row.to_vec());
            Ok(())
        })?;
        Ok(result)
    }
}

impl<'a> TvfContext<'a> {
    /// Stream selected columns in caller order, borrowing text and BLOBs for one visit.
    /// Virtual columns use normal row evaluation.
    /// # Errors
    /// Invalid slots, storage errors, limits and visitor failures.
    pub fn scan_projected(
        &mut self,
        table: &str,
        columns: &[usize],
        visit: impl FnMut(i64, &[ValueRef<'_>]) -> Result<(), EngineError>,
    ) -> Result<(), EngineError> {
        self.project(table, None, columns, visit)
    }
    /// Visit the specified row at most once, projecting only requested slots.
    /// # Errors
    /// Invalid slots, storage errors, limits and visitor failures.
    pub fn lookup_projected(
        &mut self,
        table: &str,
        id: i64,
        columns: &[usize],
        visit: impl FnMut(i64, &[ValueRef<'_>]) -> Result<(), EngineError>,
    ) -> Result<(), EngineError> {
        self.project(table, Some(id), columns, visit)
    }
    fn project(
        &mut self,
        table: &str,
        id: Option<i64>,
        columns: &[usize],
        mut visit: impl FnMut(i64, &[ValueRef<'_>]) -> Result<(), EngineError>,
    ) -> Result<(), EngineError> {
        let schema = self.table(table)?;
        if columns.iter().any(|&i| i >= schema.columns.len()) {
            return Err(EngineError::Execution("invalid projection".into()));
        }
        if columns
            .iter()
            .any(|&i| schema.columns[i].is_virtual_generated())
        {
            return self.reader.visit(schema, id, &mut |key, row| {
                visit(
                    key,
                    &columns.iter().map(|&i| row[i].as_ref()).collect::<Vec<_>>(),
                )
            });
        }
        // Virtual fields have no serial type in the stored record.
        let physical = columns
            .iter()
            .map(|&i| {
                let column = &schema.columns[i];
                let offset = schema.columns[..i]
                    .iter()
                    .filter(|c| !c.is_virtual_generated())
                    .count();
                (column, offset)
            })
            .collect::<Vec<_>>();
        let limit = crate::runtime::limits().max_row_bytes;
        self.reader.raw(schema, id, &mut |key, payload| {
            crate::runtime::tick()?;
            let mut stack = [ValueRef::Null; 4];
            let mut heap;
            let out = if columns.len() <= 4 {
                &mut stack[..columns.len()]
            } else {
                heap = vec![ValueRef::Null; columns.len()];
                &mut heap[..]
            };
            let mut remaining = limit;
            for (slot, &(col, i)) in out.iter_mut().zip(&physical) {
                *slot = if col.is_rowid_alias {
                    ValueRef::Integer(key)
                } else {
                    read_single_column_ref(payload, i)
                        .map_err(|e| EngineError::Execution(format!("invalid record: {e}")))?
                        .unwrap_or_else(|| col.default_value.as_ref())
                };
                if schema.strict
                    && col.affinity == sqlite_types::Affinity::Real
                    && let ValueRef::Integer(n) = *slot
                {
                    #[allow(clippy::cast_precision_loss)]
                    {
                        *slot = ValueRef::Real(n as f64);
                    }
                }
                let size = match slot {
                    ValueRef::Blob(b) => b.len(),
                    ValueRef::Text(s) => s.len(),
                    ValueRef::Null => 0,
                    _ => 8,
                };
                remaining = remaining.checked_sub(size).ok_or(EngineError::TooBig)?;
            }
            visit(key, out)
        })
    }
    fn index(&self, name: &str) -> Result<&'a IndexSchema, EngineError> {
        self.tables
            .indexes
            .iter()
            .find(|idx| idx.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| EngineError::Execution(format!("unknown index: {name}")))
    }
    /// Seek a nonempty leading tuple. Each entry includes its trailing rowid.
    /// # Errors
    /// Unknown index, invalid key width, storage or callback error.
    pub fn scan_index_eq(
        &mut self,
        name: &str,
        key: &[Value],
        mut visit: impl FnMut(&[Value]) -> Result<(), EngineError>,
    ) -> Result<(), EngineError> {
        let index = self.index(name)?;
        self.table(&index.table_name)?;
        if key.is_empty() || key.len() > index.columns.len() {
            return Err(EngineError::Execution("invalid index key".into()));
        }
        self.reader.index(index, key, None, &mut visit)
    }
    /// Seek an ascending BINARY text prefix and stop at the first nonmatch.
    /// # Errors
    /// Unsupported index, storage or callback error.
    pub fn scan_index_prefix(
        &mut self,
        name: &str,
        prefix: &str,
        mut visit: impl FnMut(&[Value]) -> Result<(), EngineError>,
    ) -> Result<(), EngineError> {
        let index = self.index(name)?;
        self.table(&index.table_name)?;
        if !index
            .columns
            .first()
            .is_some_and(|c| !c.descending && c.collation == sqlite_types::Collation::Binary)
        {
            return Err(EngineError::Execution(
                "expected ascending BINARY index".into(),
            ));
        }
        self.reader.index(index, &[], Some(prefix), &mut visit)
    }
}
