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
    pub(crate) tables: Option<std::sync::Arc<[TableSchema]>>,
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
use crate::schema::TableSchema;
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
trait Snapshot {
    fn visit(
        &mut self,
        table: &TableSchema,
        id: Option<i64>,
        visit: &mut Visitor<'_>,
    ) -> Result<(), EngineError>;
}
impl<R: QueryReader> Snapshot for ExecutorSubqueryContext<'_, R> {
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
    tables: &'a [TableSchema],
    reader: &'a mut dyn Snapshot,
}
impl<'a> TvfContext<'a> {
    fn table(&self, name: &str) -> Result<&'a TableSchema, EngineError> {
        self.tables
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
