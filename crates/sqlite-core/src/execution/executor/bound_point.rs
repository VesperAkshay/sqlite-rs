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
        let (result, stats) =
            super::reader::measure_query(reader, |reader, stats| self.seek(reader, params, stats))?;
        *last = stats;
        Ok(result)
    }

    fn seek<R: QueryReader>(
        &mut self,
        reader: &mut R,
        params: &[Value],
        stats: &mut ExecutionStats,
    ) -> Result<QueryResult, EngineError> {
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| p.covering_lookups += 1);
        let mut output = QueryResult {
            columns: self.headers.clone(),
            rows: Vec::new(),
        };
        let coerced;
        let key = match params.get(self.parameter) {
            None | Some(Value::Null) => return Ok(output),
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
        let mut owned = 0;
        #[cfg(feature = "write-profile")]
        let index_at = std::time::Instant::now();
        reader.visit_index_range_stream_with_metrics(
            IndexSeekRequest {
                root_page: self.root_page,
                specs: &self.specs,
                eq_prefix: std::slice::from_ref(key),
                range_lower: None,
                range_upper: None,
                reverse: self.reverse,
            },
            stats,
            &mut |payload| {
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
                let mut row = Vec::with_capacity(self.positions.len());
                for &pos in &self.positions {
                    let v = record
                        .get_column(pos)
                        .map_err(|e| {
                            EngineError::Execution(format!("corrupt index record {pos}: {e}"))
                        })?
                        .unwrap_or(ValueRef::Null);
                    row.push(EvalVal::Borrowed(v).into_owned_counted(&mut owned));
                }
                output.rows.push(row);
                #[cfg(feature = "write-profile")]
                sqlite_types::write_profile::with_write_profile_mut(|p| {
                    p.read_path.output_ns += output_at.elapsed().as_nanos();
                });
                Ok(ScanControl::Continue)
            },
        )?;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.read_path.index_ns += index_at.elapsed().as_nanos();
        });
        stats.values_decoded = stats
            .values_decoded
            .saturating_add(output.rows.len().saturating_mul(self.positions.len()) as u64);
        stats.owned_values_allocated = stats.owned_values_allocated.saturating_add(owned);
        Ok(output)
    }
}
