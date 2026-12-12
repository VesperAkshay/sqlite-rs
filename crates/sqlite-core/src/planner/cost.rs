//! Cost model and cardinality estimation for physical plan selection.

use crate::planner::SelectPlan;
use crate::schema::{DatabaseStats, IndexSchema, IndexStats, TableSchema};
use crate::sql::{Expr, Literal};

/// Default assumed row count when no `ANALYZE` statistics exist for a table.
pub const DEFAULT_UNANALYZED_ROWS: f64 = 1000.0;

const PAGE_SEQ_COST: f64 = 1.0;
const CPU_ROW_COST: f64 = 0.25;
const INDEX_TREE_DESCENT_COST: f64 = 2.0;
const INDEX_ENTRY_COST: f64 = 0.15;
const RANDOM_TABLE_LOOKUP_COST: f64 = 0.85;
const RESIDUAL_FILTER_COST: f64 = 0.05;
const SORT_COST_FACTOR: f64 = 0.08;
const OPEN_RANGE_SELECTIVITY: f64 = 0.40;
const CLOSED_RANGE_SELECTIVITY: f64 = 0.15;
const UNANALYZED_EQ_SELECTIVITY: f64 = 0.10;
const RESIDUAL_CONJUNCT_SELECTIVITY: f64 = 0.50;

/// Cardinality and cost estimate for a candidate physical access path.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AccessPathCost {
    /// Estimated number of rows touched by the scan operator.
    pub scan_rows: f64,
    /// Estimated total execution cost (I/O + CPU + optional lookups/filter/sort).
    pub total_cost: f64,
}

/// Rule-and-statistics cost model used by [`crate::planner::PhysicalPlanner`].
pub struct CostModel;

impl CostModel {
    /// Returns `(estimated_rows, estimated_pages)` for `schema` given `stats`.
    #[must_use]
    pub fn estimate_table_size(schema: &TableSchema, stats: &DatabaseStats) -> (f64, f64) {
        if let Some(table_stats) = stats.table(&schema.name) {
            #[allow(clippy::cast_precision_loss)]
            let rows = (table_stats.row_count.max(1)) as f64;
            #[allow(clippy::cast_precision_loss)]
            let pages = (table_stats.page_count.max(1)) as f64;
            return (rows, pages);
        }

        #[allow(clippy::cast_precision_loss)]
        let est_bytes_per_row = ((schema.columns.len() as f64) * 10.0).max(16.0);
        let est_pages = ((DEFAULT_UNANALYZED_ROWS * est_bytes_per_row) / 4096.0)
            .ceil()
            .max(1.0);
        (DEFAULT_UNANALYZED_ROWS, est_pages)
    }

    /// Estimates the number of rows matched by an index scan with `eq_prefix` and optional range bounds.
    #[must_use]
    #[allow(clippy::fn_params_excessive_bools)]
    pub fn estimate_index_rows(
        table_rows: f64,
        index_stats: Option<&IndexStats>,
        eq_prefix: &[Expr],
        has_lower: bool,
        has_upper: bool,
        lower_is_null: bool,
        upper_is_null: bool,
    ) -> f64 {
        let eq_has_null = eq_prefix
            .iter()
            .any(|e| matches!(e, Expr::Literal(Literal::Null)));
        if eq_has_null || lower_is_null || upper_is_null {
            return 1.0;
        }

        let eq_len = eq_prefix.len();
        let prefix_rows = if eq_len == 0 {
            table_rows
        } else if let Some(ist) = index_stats {
            #[allow(clippy::cast_precision_loss)]
            let avg = ist.expected_rows_for_prefix(eq_len) as f64;
            avg.min(table_rows).max(1.0)
        } else {
            let exponent = i32::try_from(eq_len).unwrap_or(i32::MAX);
            (table_rows * UNANALYZED_EQ_SELECTIVITY.powi(exponent)).max(1.0)
        };

        if has_lower && has_upper {
            (prefix_rows * CLOSED_RANGE_SELECTIVITY).clamp(1.0, prefix_rows)
        } else if has_lower || has_upper {
            (prefix_rows * OPEN_RANGE_SELECTIVITY).clamp(1.0, prefix_rows)
        } else {
            prefix_rows
        }
    }

    /// Estimates total cost of a sequential [`PhysicalOperator::TableScan`](crate::planner::PhysicalOperator::TableScan) plan.
    #[must_use]
    pub fn estimate_table_scan_cost(
        select: &SelectPlan,
        stats: &DatabaseStats,
        total_conjuncts: usize,
    ) -> AccessPathCost {
        let (table_rows, table_pages) = Self::estimate_table_size(&select.schema, stats);
        let mut cost = table_pages * PAGE_SEQ_COST + table_rows * CPU_ROW_COST;
        if total_conjuncts > 0 {
            cost += table_rows * RESIDUAL_FILTER_COST;
        }
        let sort_rows = apply_residual_selectivity(table_rows, total_conjuncts);
        if !select.order_by.is_empty() {
            cost += estimate_sort_cost(sort_rows);
        }
        AccessPathCost {
            scan_rows: table_rows,
            total_cost: cost,
        }
    }

    /// Estimates total cost of an [`PhysicalOperator::IndexRangeScan`](crate::planner::PhysicalOperator::IndexRangeScan) plan.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn estimate_index_scan_cost(
        select: &SelectPlan,
        table_rows: f64,
        candidate_rows: f64,
        residual_count: usize,
        covering: bool,
        order_by_eliminated: bool,
    ) -> AccessPathCost {
        let per_row = INDEX_ENTRY_COST
            + if covering {
                0.0
            } else {
                RANDOM_TABLE_LOOKUP_COST
            };
        let effective_scan_rows = if order_by_eliminated
            && residual_count == 0
            && let Some(limit_rows) = constant_limit(select.limit.as_ref(), select.offset.as_ref())
        {
            candidate_rows.min(limit_rows).max(1.0)
        } else {
            candidate_rows
        };

        let mut cost = INDEX_TREE_DESCENT_COST + effective_scan_rows * per_row;
        if residual_count > 0 {
            cost += candidate_rows * RESIDUAL_FILTER_COST;
        }
        if !select.order_by.is_empty() && !order_by_eliminated {
            let sort_rows = apply_residual_selectivity(candidate_rows, residual_count);
            cost += estimate_sort_cost(sort_rows);
        }
        // Subtle deterministic preference for covering / cleaner plans on exact cost ties.
        if covering {
            cost -= 0.01;
        }
        if residual_count == 0 {
            cost -= 0.005;
        }
        let _ = table_rows;
        AccessPathCost {
            scan_rows: candidate_rows,
            total_cost: cost.max(0.0),
        }
    }

    /// Estimates incremental cost and output cardinality for joining `outer_rows` with `inner_schema`,
    /// optionally probing `inner_index` (using prefix length `prefix_len` or rowid lookup).
    #[must_use]
    pub fn estimate_join_step_cost(
        outer_rows: f64,
        inner_schema: &TableSchema,
        stats: &DatabaseStats,
        inner_index: Option<(&IndexSchema, usize)>,
        is_rowid_lookup: bool,
    ) -> AccessPathCost {
        let (inner_rows, inner_pages) = Self::estimate_table_size(inner_schema, stats);
        let safe_outer = outer_rows.max(1.0);

        if is_rowid_lookup {
            let cost = safe_outer
                * (INDEX_TREE_DESCENT_COST + INDEX_ENTRY_COST + RANDOM_TABLE_LOOKUP_COST);
            return AccessPathCost {
                scan_rows: safe_outer,
                total_cost: cost,
            };
        }

        if let Some((index, prefix_len)) = inner_index {
            let ist = stats.index(&inner_schema.name, &index.name);
            let matches_per_probe = if let Some(idx_stats) = ist {
                #[allow(clippy::cast_precision_loss)]
                let avg = idx_stats.expected_rows_for_prefix(prefix_len) as f64;
                avg.min(inner_rows).max(1.0)
            } else {
                let exponent = i32::try_from(prefix_len).unwrap_or(i32::MAX);
                (inner_rows * UNANALYZED_EQ_SELECTIVITY.powi(exponent)).max(1.0)
            };
            let per_probe = INDEX_TREE_DESCENT_COST
                + matches_per_probe * (INDEX_ENTRY_COST + RANDOM_TABLE_LOOKUP_COST);
            let out_rows = (safe_outer * matches_per_probe).max(1.0);
            return AccessPathCost {
                scan_rows: out_rows,
                total_cost: safe_outer * per_probe,
            };
        }

        // Materialized nested-loop join: scan inner table once + compare pairs.
        let inner_scan = inner_pages * PAGE_SEQ_COST + inner_rows * CPU_ROW_COST;
        let pair_cost = safe_outer * inner_rows * 0.05;
        // Prefer smaller outer driving table slightly on ties (reduces intermediate buffering).
        let tie_bias = safe_outer * 0.001;
        let out_rows = (safe_outer * inner_rows * UNANALYZED_EQ_SELECTIVITY).max(1.0);
        AccessPathCost {
            scan_rows: out_rows,
            total_cost: inner_scan + pair_cost + tie_bias,
        }
    }

    /// Estimates incremental cost and output cardinality for an in-memory hash join building on
    /// `inner_schema` and probing with `outer_rows`.
    #[must_use]
    pub fn estimate_hash_join_cost(
        outer_rows: f64,
        inner_schema: &TableSchema,
        stats: &DatabaseStats,
        inner_rows: f64,
    ) -> AccessPathCost {
        let (_, inner_pages) = Self::estimate_table_size(inner_schema, stats);
        let safe_outer = outer_rows.max(1.0);
        let safe_inner = inner_rows.max(1.0);
        let inner_scan = inner_pages * PAGE_SEQ_COST + safe_inner * CPU_ROW_COST;
        let build_setup = 50.0;
        let build_cost = safe_inner * 0.80;
        let probe_cost = safe_outer * 0.25;
        let out_rows = (safe_outer * safe_inner * UNANALYZED_EQ_SELECTIVITY).max(1.0);
        AccessPathCost {
            scan_rows: out_rows,
            total_cost: build_setup + inner_scan + build_cost + probe_cost,
        }
    }
}

fn apply_residual_selectivity(input_rows: f64, residual_conjuncts: usize) -> f64 {
    if residual_conjuncts == 0 {
        return input_rows;
    }
    let exponent = i32::try_from(residual_conjuncts).unwrap_or(8).min(8);
    (input_rows * RESIDUAL_CONJUNCT_SELECTIVITY.powi(exponent)).max(1.0)
}

fn estimate_sort_cost(rows: f64) -> f64 {
    let n = rows.max(1.0);
    n * n.max(2.0).log2() * SORT_COST_FACTOR
}

fn constant_limit(limit: Option<&Expr>, offset: Option<&Expr>) -> Option<f64> {
    let lim = match limit? {
        Expr::Literal(Literal::Integer(n)) if *n >= 0 => *n,
        _ => return None,
    };
    let off = match offset {
        Some(Expr::Literal(Literal::Integer(n))) if *n > 0 => *n,
        Some(_) => return None,
        None => 0,
    };
    #[allow(clippy::cast_precision_loss)]
    Some(lim.saturating_add(off) as f64)
}
