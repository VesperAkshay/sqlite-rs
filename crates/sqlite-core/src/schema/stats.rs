//! Table and index statistics for cost-based optimization, backed by `sqlite_stat1`.

use std::collections::BTreeMap;

use sqlite_types::Value;

use crate::schema::{Catalog, TableSchema};

/// Internal table name used by SQLite to store index/table cardinality statistics.
pub const SQLITE_STAT1_TABLE: &str = "sqlite_stat1";

/// DDL stored in `sqlite_schema` when `sqlite_stat1` is created by `ANALYZE`.
pub const SQLITE_STAT1_SQL: &str = "CREATE TABLE sqlite_stat1(tbl,idx,stat)";

/// Per-table physical and logical statistics.
#[derive(Debug, Clone, PartialEq)]
pub struct TableStats {
    /// Total number of rows in the table.
    pub row_count: u64,
    /// Estimated or measured number of leaf/data pages occupied by the table.
    pub page_count: u64,
    /// Average encoded record size in bytes.
    pub avg_row_bytes: f64,
}

impl TableStats {
    /// Derives deterministic [`TableStats`] from a `row_count`, schema width, and usable page size.
    #[must_use]
    pub fn from_row_count(row_count: u64, schema: &TableSchema, usable_size: usize) -> Self {
        let est_bytes_per_row = (schema.columns.len() as u64).saturating_mul(10).max(16);
        let usable = u64::try_from(usable_size.max(64)).unwrap_or(4096);
        let total_bytes = row_count.saturating_mul(est_bytes_per_row);
        let page_count = if row_count == 0 {
            1
        } else {
            total_bytes.div_ceil(usable).max(1)
        };
        #[allow(clippy::cast_precision_loss)]
        let avg_row_bytes = est_bytes_per_row as f64;
        Self {
            row_count,
            page_count,
            avg_row_bytes,
        }
    }
}

/// Per-index cardinality statistics matching SQLite's `sqlite_stat1` representation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexStats {
    /// Owner table name.
    pub table_name: String,
    /// Index name.
    pub index_name: String,
    /// Total indexed entries (`stat1_counts[0]`).
    pub row_count: u64,
    /// `stat1` integers: `[total_rows, avg_rows_per_1_col_prefix, avg_rows_per_2_col_prefix, ...]`.
    pub stat1_counts: Vec<u64>,
}

impl IndexStats {
    /// Parses a space-separated SQLite `sqlite_stat1.stat` string into integer counts.
    #[must_use]
    pub fn parse_stat1(stat: &str) -> Option<Vec<u64>> {
        let mut counts = Vec::new();
        for part in stat.split_whitespace() {
            let num = part.parse::<u64>().ok()?;
            counts.push(num);
        }
        if counts.is_empty() {
            None
        } else {
            Some(counts)
        }
    }

    /// Formats total row count and per-prefix average row counts into a `sqlite_stat1.stat` string.
    #[must_use]
    pub fn format_stat1(row_count: u64, prefix_averages: &[u64]) -> String {
        let mut out = row_count.to_string();
        for avg in prefix_averages {
            out.push(' ');
            out.push_str(&avg.to_string());
        }
        out
    }

    /// Estimated number of matching rows for an equality lookup on the first `prefix_len` columns.
    #[must_use]
    pub fn expected_rows_for_prefix(&self, prefix_len: usize) -> u64 {
        if prefix_len == 0 {
            return self.row_count;
        }
        self.stat1_counts
            .get(prefix_len)
            .copied()
            .or_else(|| self.stat1_counts.last().copied())
            .unwrap_or(self.row_count)
            .max(1)
    }
}

/// Collection of table and index statistics for a database.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct DatabaseStats {
    tables: BTreeMap<String, TableStats>,
    indexes: BTreeMap<(String, String), IndexStats>,
}

impl DatabaseStats {
    /// Returns `true` if no statistics have been loaded or collected.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty() && self.indexes.is_empty()
    }

    /// Looks up [`TableStats`] by table name (case-insensitive).
    #[must_use]
    pub fn table(&self, table_name: &str) -> Option<&TableStats> {
        self.tables.get(&table_name.to_ascii_lowercase())
    }

    /// Looks up [`IndexStats`] by table and index name (case-insensitive).
    #[must_use]
    pub fn index(&self, table_name: &str, index_name: &str) -> Option<&IndexStats> {
        self.indexes.get(&(
            table_name.to_ascii_lowercase(),
            index_name.to_ascii_lowercase(),
        ))
    }

    /// Inserts or replaces [`TableStats`] for `table_name`.
    pub fn set_table(&mut self, table_name: &str, stats: TableStats) {
        self.tables.insert(table_name.to_ascii_lowercase(), stats);
    }

    /// Inserts or replaces [`IndexStats`] for `(table_name, index_name)`.
    pub fn set_index(&mut self, table_name: &str, index_name: &str, stats: IndexStats) {
        self.indexes.insert(
            (
                table_name.to_ascii_lowercase(),
                index_name.to_ascii_lowercase(),
            ),
            stats,
        );
    }

    /// Builds [`DatabaseStats`] from raw `sqlite_stat1` rows `(tbl, idx, stat)` and [`Catalog`].
    #[must_use]
    pub fn from_stat1_rows(rows: &[Vec<Value>], catalog: &Catalog, usable_size: usize) -> Self {
        let mut stats = Self::default();
        for row in rows {
            let Some(Value::Text(tbl)) = row.first() else {
                continue;
            };
            let idx_name = match row.get(1) {
                Some(Value::Text(s)) => Some(s.as_str()),
                _ => None,
            };
            let stat_str = match row.get(2) {
                Some(Value::Text(s)) => s.clone(),
                Some(Value::Integer(n)) => n.to_string(),
                _ => continue,
            };
            let Some(counts) = IndexStats::parse_stat1(&stat_str) else {
                continue;
            };
            let row_count = counts[0];
            if let Some(table_schema) = catalog.get_table(tbl) {
                stats.set_table(
                    &table_schema.name,
                    TableStats::from_row_count(row_count, table_schema, usable_size),
                );
            }
            if let Some(idx) = idx_name {
                stats.set_index(
                    tbl,
                    idx,
                    IndexStats {
                        table_name: tbl.clone(),
                        index_name: idx.to_owned(),
                        row_count,
                        stat1_counts: counts,
                    },
                );
            }
        }
        stats
    }
}
