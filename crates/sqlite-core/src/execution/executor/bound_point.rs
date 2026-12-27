//! Pre-resolved projection for a prepared, covering equality seek.
//! The containing compiled plan owns the schema stamp and invalidation.
use super::{
    Affinity, EngineError, ExecutionStats, Expr, IndexColumnSpec, IndexSeekRequest, PageId,
    PhysicalOperator, PhysicalPlan, QueryReader, QueryResult, RecordScratch, ScanControl, Value,
    apply_value_affinity, resolve_bound_column_index, unwrap_index_scan_with_filter,
};
use crate::execution::expression::EvalVal;
use sqlite_types::ValueRef;

#[derive(Debug, Clone)]
pub(crate) struct BoundPoint {
    root_page: PageId,
    specs: Vec<IndexColumnSpec>,
    reverse: bool,
    parameter: usize,
    affinity: Affinity,
    headers: Vec<String>,
    positions: Vec<usize>,
    prefix: usize,
    scratch: RecordScratch,
}

impl BoundPoint {
    pub(super) fn compile(plan: &PhysicalPlan) -> Option<Box<Self>> {
        let PhysicalPlan::Query(PhysicalOperator::Projection {
            input,
            row_columns,
            columns,
        }) = plan
        else {
            return None;
        };
        let (scan, None) = unwrap_index_scan_with_filter(input)? else {
            return None;
        };
        let [
            Expr::Parameter {
                index: parameter, ..
            },
        ] = scan.eq_prefix
        else {
            return None;
        };
        if !scan.covering
            || scan.schema.strict
            || scan.schema.has_virtual_columns()
            || scan.in_list.is_some()
            || scan.range_lower.is_some()
            || scan.range_upper.is_some()
            || scan.index.columns.iter().any(|c| c.column_index.is_none())
        {
            return None;
        }
        let key = scan.index.columns.first()?.column_index?;
        let alias = scan.schema.rowid_alias_index();
        let mut positions = Vec::with_capacity(columns.len());
        for projection in columns {
            let Expr::Column { table, name } = &projection.expr else {
                return None;
            };
            let col = resolve_bound_column_index(table.as_deref(), name, row_columns).ok()?;
            positions.push(if Some(col) == alias {
                scan.index.columns.len()
            } else {
                scan.index
                    .columns
                    .iter()
                    .rposition(|c| c.column_index == Some(col))?
            });
        }
        Some(Box::new(Self {
            root_page: scan.index.root_page,
            specs: scan.index.specs(),
            reverse: scan.reverse,
            parameter: *parameter,
            affinity: scan.schema.columns[key].affinity,
            headers: columns.iter().map(|c| c.name.clone()).collect(),
            prefix: positions.iter().max()? + 1,
            positions,
            scratch: RecordScratch::new(),
        }))
    }

    pub(super) fn execute<R: QueryReader>(
        &mut self,
        reader: &mut R,
        params: &[Value],
        last: &mut ExecutionStats,
    ) -> Result<QueryResult, EngineError> {
        let mut rows = Vec::new();
        let mut owned = 0;
        self.each(reader, params, last, |row| {
            let mut values = Vec::with_capacity(row.len());
            for i in 0..row.len() {
                values.push(EvalVal::Borrowed(row.get(i)?).into_owned_counted(&mut owned));
            }
            rows.push(values);
            Ok(ControlFlow::Continue(()))
        })?;
        last.owned_values_allocated += owned;
        Ok(QueryResult {
            columns: self.headers.clone(),
            rows,
        })
    }

    pub(super) fn each<R: QueryReader>(
        &mut self,
        reader: &mut R,
        params: &[Value],
        last: &mut ExecutionStats,
        mut callback: impl FnMut(RowRef<'_>) -> Result<ControlFlow<()>, EngineError>,
    ) -> Result<(), EngineError> {
        let before = reader.cache_stats();
        let mut stats = ExecutionStats::default();
        let mut count = 0;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| p.covering_lookups += 1);
        let coerced;
        let key = match params.get(self.parameter) {
            None | Some(Value::Null) => {
                *last = stats;
                return Ok(());
            }
            Some(value @ Value::Integer(_))
                if matches!(
                    self.affinity,
                    Affinity::Integer | Affinity::Numeric | Affinity::Blob
                ) =>
            {
                value
            }
            Some(value @ Value::Blob(_)) => value,
            Some(value @ Value::Text(_))
                if matches!(self.affinity, Affinity::Text | Affinity::Blob) =>
            {
                value
            }
            Some(value) => {
                coerced = apply_value_affinity(self.affinity, value.clone());
                &coerced
            }
        };

        #[cfg(feature = "write-profile")]
        let index_at = std::time::Instant::now();
        let mut poll = crate::runtime::Poll::new();
        reader.visit_index_range_stream_with_metrics(
            IndexSeekRequest {
                root_page: self.root_page,
                specs: &self.specs,
                eq_prefix: std::slice::from_ref(key),
                range_lower: None,
                range_upper: None,
                reverse: self.reverse,
            },
            &mut stats,
            &mut |payload| {
                poll.check()?;
                #[cfg(feature = "write-profile")]
                let decode_at = std::time::Instant::now();
                let record = self
                    .scratch
                    .parse(payload, Some(self.prefix))
                    .map_err(|e| EngineError::Execution(format!("corrupt index record: {e}")))?;
                #[cfg(feature = "write-profile")]
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.read_path.decode_ns += decode_at.elapsed().as_nanos();
                });
                #[cfg(feature = "write-profile")]
                let output_at = std::time::Instant::now();
                count += 1;
                let flow = callback(RowRef {
                    columns: &self.headers,
                    source: Source::Index(record, &self.positions),
                })?;
                #[cfg(feature = "write-profile")]
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.read_path.output_ns += output_at.elapsed().as_nanos();
                });
                Ok(if flow.is_break() {
                    ScanControl::Stop
                } else {
                    ScanControl::Continue
                })
            },
        )?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.read_path.index_ns += index_at.elapsed().as_nanos();
        });
        stats.rows_returned = count;
        stats.values_decoded = count.saturating_mul(self.positions.len() as u64);
        let after = reader.cache_stats();
        stats.cache_hits = after.hits.saturating_sub(before.hits);
        stats.cache_misses = after.misses.saturating_sub(before.misses);
        crate::execution::flush_spill_stats(&mut stats);
        *last = stats;
        Ok(())
    }
}

use std::ops::ControlFlow;

/// One projected row, valid only for the duration of a lending callback.
pub struct RowRef<'a> {
    columns: &'a [String],
    source: Source<'a>,
}
enum Source<'a> {
    Index(sqlite_types::BorrowedRecord<'a, 'a>, &'a [usize]),
    Owned(&'a [Value]),
}
impl<'a> RowRef<'a> {
    pub(super) fn owned(columns: &'a [String], values: &'a [Value]) -> Self {
        Self {
            columns,
            source: Source::Owned(values),
        }
    }
    /// Projection names in SQL order.
    #[must_use]
    pub fn columns(&self) -> &'a [String] {
        self.columns
    }
    /// Number of projected values.
    #[must_use]
    pub fn len(&self) -> usize {
        self.columns.len()
    }
    /// Whether the projection is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }
    /// Borrows a zero-based column without copying text or binary data.
    ///
    /// # Errors
    /// Returns an error for an invalid index or malformed record.
    pub fn get(&self, index: usize) -> Result<ValueRef<'a>, EngineError> {
        let bounds = || EngineError::ColumnOutOfBounds {
            index,
            len: self.len(),
        };
        match &self.source {
            Source::Owned(values) => values.get(index).map(Value::as_ref).ok_or_else(bounds),
            Source::Index(record, positions) => Ok(record
                .get_column(*positions.get(index).ok_or_else(bounds)?)
                .map_err(|e| EngineError::Execution(format!("corrupt index record: {e}")))?
                .unwrap_or(ValueRef::Null)),
        }
    }
}
