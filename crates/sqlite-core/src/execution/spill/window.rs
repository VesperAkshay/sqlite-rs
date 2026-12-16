//! Spillable `Window` partitioning and multi-spec `row_id` re-alignment.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use sqlite_types::{Collation, Value};

use crate::execution::aggregate::compare_sort_keys;
use crate::execution::spill::{
    MIN_SPILL_WORK_MEM_BYTES, SpillConfig, SpillReader, SpillTracker, TempSpillFile,
};
use crate::execution::{EngineError, ExecutionStats, estimate_row_bytes};
use crate::sql::OrderByItem;

const MERGE_FAN_IN: usize = 32;

/// Entry stored per row during window partitioning:
/// `(row_id, row, part_keys, order_keys)`.
pub(crate) type WindowEntry = (u64, Vec<Value>, Vec<Value>, Vec<Value>);

/// Compares partition keys in `ASC NULLS FIRST` order with SQLite `IS`-equality
/// (`NULL == NULL`, `1 == 1.0`).
fn compare_partition_keys(a: &[Value], b: &[Value]) -> Ordering {
    for (va, vb) in a.iter().zip(b.iter()) {
        let cmp = match (matches!(va, Value::Null), matches!(vb, Value::Null)) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => va.sqlite_cmp(vb),
        };
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    a.len().cmp(&b.len())
}

fn compare_window_entries(
    a: &WindowEntry,
    b: &WindowEntry,
    order_by: &[OrderByItem],
    order_collations: &[Collation],
) -> Ordering {
    let p_cmp = compare_partition_keys(&a.2, &b.2);
    if p_cmp != Ordering::Equal {
        return p_cmp;
    }
    let o_cmp = compare_sort_keys(&a.3, &b.3, order_by, order_collations);
    if o_cmp != Ordering::Equal {
        return o_cmp;
    }
    a.0.cmp(&b.0)
}

fn estimate_entry_bytes(entry: &WindowEntry) -> usize {
    std::mem::size_of::<u64>()
        .saturating_add(estimate_row_bytes(&entry.1))
        .saturating_add(estimate_row_bytes(&entry.2))
        .saturating_add(estimate_row_bytes(&entry.3))
}

fn write_window_entry(
    writer: &mut crate::execution::spill::SpillWriter,
    entry: &WindowEntry,
) -> Result<(), EngineError> {
    writer.write_keyed_row(entry.0, &entry.1)?;
    writer.write_row_pair(&entry.2, &entry.3)
}

fn read_window_entry(reader: &mut SpillReader) -> Result<Option<WindowEntry>, EngineError> {
    let Some((row_id, row)) = reader.read_keyed_row()? else {
        return Ok(None);
    };
    let Some((part_keys, order_keys)) = reader.read_row_pair()? else {
        return Err(EngineError::Execution(
            "truncated window spill entry".to_owned(),
        ));
    };
    Ok(Some((row_id, row, part_keys, order_keys)))
}

struct HeapWindowItem<'a> {
    entry: WindowEntry,
    run_idx: usize,
    order_by: &'a [OrderByItem],
    order_collations: &'a [Collation],
}

impl PartialEq for HeapWindowItem<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapWindowItem<'_> {}

impl PartialOrd for HeapWindowItem<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapWindowItem<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse order for min-heap behavior in BinaryHeap.
        compare_window_entries(
            &other.entry,
            &self.entry,
            self.order_by,
            self.order_collations,
        )
        .then_with(|| other.run_idx.cmp(&self.run_idx))
    }
}

/// Spillable partition sorter for SQL `OVER (PARTITION BY ... ORDER BY ...)` evaluation.
pub(crate) struct SpillableWindowPartitions {
    config: SpillConfig,
    tracker: SpillTracker,
}

impl SpillableWindowPartitions {
    pub(crate) fn new(config: SpillConfig, tracker: SpillTracker) -> Self {
        Self { config, tracker }
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(crate) fn sort_and_partition<F>(
        &self,
        mut entries: Vec<WindowEntry>,
        _part_len: usize,
        order_by: &[OrderByItem],
        order_collations: &[Collation],
        stats: &mut ExecutionStats,
        mut on_partition: F,
    ) -> Result<(), EngineError>
    where
        F: FnMut(&[(u64, Vec<Value>, Vec<Value>)]) -> Result<(), EngineError>,
    {
        if entries.is_empty() {
            return Ok(());
        }

        let total_bytes: usize = entries
            .iter()
            .fold(0usize, |acc, e| acc.saturating_add(estimate_entry_bytes(e)));

        if !self.config.check_or_should_spill("Window", total_bytes)? {
            let mut comparisons = 0u64;
            entries.sort_by(|a, b| {
                comparisons = comparisons.saturating_add(1);
                compare_window_entries(a, b, order_by, order_collations)
            });
            stats.sort_comparisons = stats.sort_comparisons.saturating_add(comparisons);

            let mut iter = entries.into_iter();
            let first = iter.next().expect("non-empty entries");
            let mut current_part_keys = first.2;
            let mut current_partition = vec![(first.0, first.1, first.3)];

            for (row_id, row, part_keys, order_keys) in iter {
                if compare_partition_keys(&current_part_keys, &part_keys) == Ordering::Equal {
                    current_partition.push((row_id, row, order_keys));
                } else {
                    on_partition(&current_partition)?;
                    current_partition.clear();
                    current_part_keys = part_keys;
                    current_partition.push((row_id, row, order_keys));
                }
            }
            if !current_partition.is_empty() {
                on_partition(&current_partition)?;
            }
            return Ok(());
        }

        // Spill path: split into work_mem-sized sorted runs on disk, then K-way merge.
        let run_budget = self.config.work_mem_bytes.max(MIN_SPILL_WORK_MEM_BYTES);
        let mut readers: Vec<SpillReader> = Vec::new();
        let mut run_buf: Vec<WindowEntry> = Vec::new();
        let mut run_bytes = 0usize;

        for entry in entries {
            let entry_bytes = estimate_entry_bytes(&entry);
            if !run_buf.is_empty() && run_bytes.saturating_add(entry_bytes) > run_budget {
                let reader =
                    self.spill_sorted_run(&mut run_buf, order_by, order_collations, stats)?;
                readers.push(reader);
                run_bytes = 0;
            }
            run_bytes = run_bytes.saturating_add(entry_bytes);
            run_buf.push(entry);
        }
        if !run_buf.is_empty() {
            let reader = self.spill_sorted_run(&mut run_buf, order_by, order_collations, stats)?;
            readers.push(reader);
        }

        // Reduce fan-in if there are more runs than MERGE_FAN_IN.
        while readers.len() > MERGE_FAN_IN {
            let mut next_readers = Vec::with_capacity(readers.len().div_ceil(MERGE_FAN_IN));
            while !readers.is_empty() {
                let take_n = readers.len().min(MERGE_FAN_IN);
                let batch: Vec<SpillReader> = readers.drain(..take_n).collect();
                if batch.len() == 1 {
                    next_readers.extend(batch);
                } else {
                    let merged =
                        self.merge_runs_to_spill(batch, order_by, order_collations, stats)?;
                    next_readers.push(merged);
                }
            }
            readers = next_readers;
        }

        self.merge_and_emit_partitions(
            readers,
            order_by,
            order_collations,
            stats,
            &mut on_partition,
        )
    }

    fn spill_sorted_run(
        &self,
        run_buf: &mut Vec<WindowEntry>,
        order_by: &[OrderByItem],
        order_collations: &[Collation],
        stats: &mut ExecutionStats,
    ) -> Result<SpillReader, EngineError> {
        let mut comparisons = 0u64;
        run_buf.sort_by(|a, b| {
            comparisons = comparisons.saturating_add(1);
            compare_window_entries(a, b, order_by, order_collations)
        });
        stats.sort_comparisons = stats.sort_comparisons.saturating_add(comparisons);

        let file = TempSpillFile::create("win_run", self.tracker.clone())?;
        let mut writer = file.into_writer()?;
        self.tracker.record_spill_unit();
        for entry in run_buf.drain(..) {
            write_window_entry(&mut writer, &entry)?;
        }
        writer.finish_and_rewind()
    }

    fn merge_runs_to_spill(
        &self,
        mut readers: Vec<SpillReader>,
        order_by: &[OrderByItem],
        order_collations: &[Collation],
        stats: &mut ExecutionStats,
    ) -> Result<SpillReader, EngineError> {
        let mut heap: BinaryHeap<HeapWindowItem<'_>> = BinaryHeap::with_capacity(readers.len());
        for (run_idx, reader) in readers.iter_mut().enumerate() {
            if let Some(entry) = read_window_entry(reader)? {
                heap.push(HeapWindowItem {
                    entry,
                    run_idx,
                    order_by,
                    order_collations,
                });
            }
        }

        let out_file = TempSpillFile::create("win_merge", self.tracker.clone())?;
        let mut writer = out_file.into_writer()?;
        self.tracker.record_spill_unit();

        let mut comparisons = 0u64;
        while let Some(item) = heap.pop() {
            comparisons = comparisons.saturating_add(1);
            write_window_entry(&mut writer, &item.entry)?;
            if let Some(next_entry) = read_window_entry(&mut readers[item.run_idx])? {
                heap.push(HeapWindowItem {
                    entry: next_entry,
                    run_idx: item.run_idx,
                    order_by,
                    order_collations,
                });
            }
        }
        stats.sort_comparisons = stats.sort_comparisons.saturating_add(comparisons);
        writer.finish_and_rewind()
    }

    #[allow(clippy::unused_self)]
    fn merge_and_emit_partitions<F>(
        &self,
        mut readers: Vec<SpillReader>,
        order_by: &[OrderByItem],
        order_collations: &[Collation],
        stats: &mut ExecutionStats,
        on_partition: &mut F,
    ) -> Result<(), EngineError>
    where
        F: FnMut(&[(u64, Vec<Value>, Vec<Value>)]) -> Result<(), EngineError>,
    {
        let mut heap: BinaryHeap<HeapWindowItem<'_>> = BinaryHeap::with_capacity(readers.len());
        for (run_idx, reader) in readers.iter_mut().enumerate() {
            if let Some(entry) = read_window_entry(reader)? {
                heap.push(HeapWindowItem {
                    entry,
                    run_idx,
                    order_by,
                    order_collations,
                });
            }
        }

        let mut current_part_keys: Option<Vec<Value>> = None;
        let mut current_partition: Vec<(u64, Vec<Value>, Vec<Value>)> = Vec::new();
        let mut comparisons = 0u64;

        while let Some(item) = heap.pop() {
            comparisons = comparisons.saturating_add(1);
            let run_idx = item.run_idx;
            let (row_id, row, part_keys, order_keys) = item.entry;

            match &current_part_keys {
                Some(cur_keys)
                    if compare_partition_keys(cur_keys, &part_keys) == Ordering::Equal =>
                {
                    current_partition.push((row_id, row, order_keys));
                }
                Some(_) => {
                    on_partition(&current_partition)?;
                    current_partition.clear();
                    current_part_keys = Some(part_keys);
                    current_partition.push((row_id, row, order_keys));
                }
                None => {
                    current_part_keys = Some(part_keys);
                    current_partition.push((row_id, row, order_keys));
                }
            }

            if let Some(next_entry) = read_window_entry(&mut readers[run_idx])? {
                heap.push(HeapWindowItem {
                    entry: next_entry,
                    run_idx,
                    order_by,
                    order_collations,
                });
            }
        }

        stats.sort_comparisons = stats.sort_comparisons.saturating_add(comparisons);

        if !current_partition.is_empty() {
            on_partition(&current_partition)?;
        }
        Ok(())
    }
}

#[derive(Debug)]
#[allow(dead_code)]
pub(crate) struct RealignHeapItem {
    row_id: u64,
    seq: u64,
    values: Vec<Value>,
    run_idx: usize,
}

impl PartialEq for RealignHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.row_id == other.row_id && self.seq == other.seq && self.run_idx == other.run_idx
    }
}

impl Eq for RealignHeapItem {}

impl PartialOrd for RealignHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RealignHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .row_id
            .cmp(&self.row_id)
            .then_with(|| other.run_idx.cmp(&self.run_idx))
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

/// External sorter for re-aligning `(row_id, Vec<Value>)` window outputs across multiple
/// distinct `OVER (...)` specifications when total outputs exceed `work_mem_bytes`.
#[allow(dead_code)]
pub(crate) struct SpillableWindowResultRealigner {
    config: SpillConfig,
    tracker: SpillTracker,
    buffer: Vec<(u64, u64, Vec<Value>)>,
    buffered_bytes: usize,
    next_seq: u64,
    runs: Vec<SpillReader>,
}

#[allow(dead_code)]
impl SpillableWindowResultRealigner {
    pub(crate) fn new(config: SpillConfig, tracker: SpillTracker) -> Self {
        Self {
            config,
            tracker,
            buffer: Vec::new(),
            buffered_bytes: 0,
            next_seq: 0,
            runs: Vec::new(),
        }
    }

    /// Pushes a `(row_id, values)` window output entry, spilling sorted runs when the
    /// configured memory budget is exceeded.
    pub(crate) fn push(&mut self, row_id: u64, values: Vec<Value>) -> Result<(), EngineError> {
        let entry_bytes = std::mem::size_of::<u64>()
            .saturating_mul(2)
            .saturating_add(estimate_row_bytes(&values));
        let next_bytes = self.buffered_bytes.saturating_add(entry_bytes);

        if !self.buffer.is_empty() && self.config.check_or_should_spill("Window", next_bytes)? {
            self.spill_buffer()?;
        } else if self.buffer.is_empty() {
            // Still enforce MemoryLimitExceeded if a single entry exceeds a memory-only limit.
            let _ = self.config.check_or_should_spill("Window", next_bytes)?;
        }

        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        self.buffered_bytes = self.buffered_bytes.saturating_add(entry_bytes);
        self.buffer.push((row_id, seq, values));
        Ok(())
    }

    fn spill_buffer(&mut self) -> Result<(), EngineError> {
        self.buffer
            .sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let file = TempSpillFile::create("win_realign", self.tracker.clone())?;
        let mut writer = file.into_writer()?;
        self.tracker.record_spill_unit();
        for (row_id, _seq, values) in self.buffer.drain(..) {
            writer.write_keyed_row(row_id, &values)?;
        }
        self.buffered_bytes = 0;
        self.runs.push(writer.finish_and_rewind()?);
        Ok(())
    }

    /// Consumes the realigner and returns an iterator yielding `(row_id, values)` in
    /// ascending `row_id` order.
    pub(crate) fn finish_into_iter(mut self) -> Result<WindowRealignIter, EngineError> {
        if self.runs.is_empty() {
            self.buffer
                .sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            let rows: Vec<(u64, Vec<Value>)> = self
                .buffer
                .into_iter()
                .map(|(row_id, _, values)| (row_id, values))
                .collect();
            return Ok(WindowRealignIter::InMemory(rows.into_iter()));
        }

        if !self.buffer.is_empty() {
            self.spill_buffer()?;
        }

        let mut runs = self.runs;
        while runs.len() > MERGE_FAN_IN {
            let mut next_runs = Vec::with_capacity(runs.len().div_ceil(MERGE_FAN_IN));
            while !runs.is_empty() {
                let take_n = runs.len().min(MERGE_FAN_IN);
                let batch: Vec<SpillReader> = runs.drain(..take_n).collect();
                if batch.len() == 1 {
                    next_runs.extend(batch);
                } else {
                    next_runs.push(merge_realign_runs(&self.tracker, batch)?);
                }
            }
            runs = next_runs;
        }

        let mut heap = BinaryHeap::with_capacity(runs.len());
        let mut seq = 0u64;
        for (run_idx, reader) in runs.iter_mut().enumerate() {
            if let Some((row_id, values)) = reader.read_keyed_row()? {
                heap.push(RealignHeapItem {
                    row_id,
                    seq,
                    values,
                    run_idx,
                });
                seq = seq.saturating_add(1);
            }
        }

        Ok(WindowRealignIter::Spilled {
            runs,
            heap,
            next_seq: seq,
        })
    }

    /// Consumes the realigner and collects all `(row_id, values)` entries in ascending
    /// `row_id` order.
    pub(crate) fn finish_into_rows(self) -> Result<Vec<(u64, Vec<Value>)>, EngineError> {
        self.finish_into_iter()?.collect()
    }
}

#[allow(dead_code)]
fn merge_realign_runs(
    tracker: &SpillTracker,
    mut readers: Vec<SpillReader>,
) -> Result<SpillReader, EngineError> {
    let mut heap = BinaryHeap::with_capacity(readers.len());
    let mut seq = 0u64;
    for (run_idx, reader) in readers.iter_mut().enumerate() {
        if let Some((row_id, values)) = reader.read_keyed_row()? {
            heap.push(RealignHeapItem {
                row_id,
                seq,
                values,
                run_idx,
            });
            seq = seq.saturating_add(1);
        }
    }

    let file = TempSpillFile::create("win_realign_merge", tracker.clone())?;
    let mut writer = file.into_writer()?;
    tracker.record_spill_unit();

    while let Some(item) = heap.pop() {
        writer.write_keyed_row(item.row_id, &item.values)?;
        if let Some((row_id, values)) = readers[item.run_idx].read_keyed_row()? {
            heap.push(RealignHeapItem {
                row_id,
                seq,
                values,
                run_idx: item.run_idx,
            });
            seq = seq.saturating_add(1);
        }
    }

    writer.finish_and_rewind()
}

/// Iterator yielding `(row_id, Vec<Value>)` in ascending `row_id` order.
#[allow(dead_code)]
pub(crate) enum WindowRealignIter {
    InMemory(std::vec::IntoIter<(u64, Vec<Value>)>),
    Spilled {
        runs: Vec<SpillReader>,
        heap: BinaryHeap<RealignHeapItem>,
        next_seq: u64,
    },
}

impl Iterator for WindowRealignIter {
    type Item = Result<(u64, Vec<Value>), EngineError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::InMemory(iter) => iter.next().map(Ok),
            Self::Spilled {
                runs,
                heap,
                next_seq,
            } => {
                let item = heap.pop()?;
                let run_idx = item.run_idx;
                match runs[run_idx].read_keyed_row() {
                    Ok(Some((row_id, values))) => {
                        let seq = *next_seq;
                        *next_seq = next_seq.saturating_add(1);
                        heap.push(RealignHeapItem {
                            row_id,
                            seq,
                            values,
                            run_idx,
                        });
                    }
                    Ok(None) => {}
                    Err(err) => return Some(Err(err)),
                }
                Some(Ok((item.row_id, item.values)))
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_wrap, clippy::cast_possible_truncation)]
mod tests {
    use super::*;
    use crate::execution::spill::TempStore;
    use crate::sql::{Expr, SortDirection};

    fn make_order_item(dir: SortDirection) -> OrderByItem {
        OrderByItem {
            expr: Expr::Literal(crate::sql::Literal::Integer(1)),
            direction: dir,
            nulls: None,
        }
    }

    fn count_files(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(Result::ok)
            .count()
    }

    #[test]
    fn in_memory_fast_path_creates_zero_spill_files() {
        let dir = std::env::temp_dir().join(format!("sqlite_rs_win_mem_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = SpillConfig {
            work_mem_bytes: 1024 * 1024,
            max_spill_bytes: None,
            temp_store: TempStore::File,
            is_memory_db: false,
            temp_dir: Some(dir.clone()),
        };
        let tracker = SpillTracker::new(&cfg);
        let partitioner = SpillableWindowPartitions::new(cfg, tracker.clone());

        let entries = vec![
            (
                2,
                vec![Value::Text("b2".to_owned())],
                vec![Value::Text("B".to_owned())],
                vec![Value::Integer(20)],
            ),
            (
                0,
                vec![Value::Text("a1".to_owned())],
                vec![Value::Text("A".to_owned())],
                vec![Value::Integer(10)],
            ),
            (
                1,
                vec![Value::Text("b1".to_owned())],
                vec![Value::Text("B".to_owned())],
                vec![Value::Integer(5)],
            ),
        ];

        let order_by = vec![make_order_item(SortDirection::Asc)];
        let order_collations = vec![Collation::Binary];
        let mut stats = ExecutionStats::default();
        let mut partitions = Vec::new();

        partitioner
            .sort_and_partition(
                entries,
                1,
                &order_by,
                &order_collations,
                &mut stats,
                |part| {
                    partitions.push(part.to_vec());
                    Ok(())
                },
            )
            .unwrap();

        assert_eq!(tracker.stats().files_created, 0);
        assert_eq!(count_files(&dir), 0);
        assert_eq!(partitions.len(), 2);
        assert_eq!(partitions[0].len(), 1);
        assert_eq!(partitions[0][0].0, 0);
        assert_eq!(partitions[1].len(), 2);
        assert_eq!(partitions[1][0].0, 1);
        assert_eq!(partitions[1][1].0, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn spilled_multi_partition_sorting_and_cleanup() {
        let dir = std::env::temp_dir().join(format!("sqlite_rs_win_spill_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = SpillConfig {
            work_mem_bytes: 8 * 1024,
            max_spill_bytes: None,
            temp_store: TempStore::File,
            is_memory_db: false,
            temp_dir: Some(dir.clone()),
        };
        let tracker = SpillTracker::new(&cfg);
        let partitioner = SpillableWindowPartitions::new(cfg, tracker.clone());

        // 500 rows across 10 partitions, each row has a ~100 byte payload -> ~50 KiB total.
        let mut entries = Vec::with_capacity(500);
        for i in 0..500u64 {
            let rev = 499 - i;
            let part = (rev % 10) as i64;
            let ord = (rev / 10) as i64;
            entries.push((
                rev,
                vec![Value::Integer(rev as i64), Value::Text("x".repeat(80))],
                vec![Value::Integer(part)],
                vec![Value::Integer(ord)],
            ));
        }

        let order_by = vec![make_order_item(SortDirection::Desc)];
        let order_collations = vec![Collation::Binary];
        let mut stats = ExecutionStats::default();
        let mut partitions_seen = 0usize;
        let mut total_rows = 0usize;

        partitioner
            .sort_and_partition(
                entries,
                1,
                &order_by,
                &order_collations,
                &mut stats,
                |part| {
                    partitions_seen += 1;
                    total_rows += part.len();
                    // Verify descending order within each partition.
                    for win in part.windows(2) {
                        let a = &win[0].2[0];
                        let b = &win[1].2[0];
                        assert_ne!(a.sqlite_cmp(b), Ordering::Less);
                    }
                    Ok(())
                },
            )
            .unwrap();

        assert!(tracker.stats().files_created > 0);
        assert_eq!(partitions_seen, 10);
        assert_eq!(total_rows, 500);
        assert_eq!(count_files(&dir), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sqlite_is_equality_groups_int_real_and_null_partitions() {
        let dir = std::env::temp_dir().join(format!("sqlite_rs_win_eq_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = SpillConfig {
            work_mem_bytes: 8 * 1024,
            max_spill_bytes: None,
            temp_store: TempStore::File,
            is_memory_db: false,
            temp_dir: Some(dir.clone()),
        };
        let tracker = SpillTracker::new(&cfg);
        let partitioner = SpillableWindowPartitions::new(cfg, tracker.clone());

        // Force spill with 200 rows: half with NULL, half alternating Integer(1) and Real(1.0).
        let mut entries = Vec::new();
        for i in 0..200u64 {
            let pkey = if i % 2 == 0 {
                Value::Null
            } else if (i / 2) % 2 == 0 {
                Value::Integer(1)
            } else {
                Value::Real(1.0)
            };
            entries.push((
                i,
                vec![Value::Text("payload".repeat(12))],
                vec![pkey],
                vec![Value::Integer(i as i64)],
            ));
        }

        let order_by = vec![make_order_item(SortDirection::Asc)];
        let order_collations = vec![Collation::Binary];
        let mut stats = ExecutionStats::default();
        let mut part_sizes = Vec::new();

        partitioner
            .sort_and_partition(
                entries,
                1,
                &order_by,
                &order_collations,
                &mut stats,
                |part| {
                    part_sizes.push(part.len());
                    Ok(())
                },
            )
            .unwrap();

        assert!(tracker.stats().files_created > 0);
        assert_eq!(part_sizes, vec![100, 100]);
        assert_eq!(count_files(&dir), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn temp_store_memory_returns_memory_limit_exceeded() {
        let cfg = SpillConfig {
            work_mem_bytes: 8 * 1024,
            max_spill_bytes: None,
            temp_store: TempStore::Memory,
            is_memory_db: false,
            temp_dir: None,
        };
        let tracker = SpillTracker::new(&cfg);
        let partitioner = SpillableWindowPartitions::new(cfg.clone(), tracker.clone());

        let mut entries = Vec::new();
        for i in 0..200u64 {
            entries.push((
                i,
                vec![Value::Text("a".repeat(80))],
                vec![Value::Integer(i as i64)],
                vec![Value::Integer(i as i64)],
            ));
        }

        let mut stats = ExecutionStats::default();
        let err = partitioner
            .sort_and_partition(entries, 1, &[], &[], &mut stats, |_| Ok(()))
            .unwrap_err();
        assert!(matches!(
            err,
            EngineError::MemoryLimitExceeded {
                operator: "Window",
                ..
            }
        ));

        // Also verify SpillableWindowResultRealigner respects TempStore::Memory.
        let mut realigner = SpillableWindowResultRealigner::new(cfg, tracker);
        let mut realign_err = None;
        for i in 0..200u64 {
            if let Err(e) = realigner.push(i, vec![Value::Text("b".repeat(80))]) {
                realign_err = Some(e);
                break;
            }
        }
        assert!(matches!(
            realign_err,
            Some(EngineError::MemoryLimitExceeded {
                operator: "Window",
                ..
            })
        ));
    }

    #[test]
    fn window_result_realigner_spills_and_realigns_by_row_id() {
        let dir =
            std::env::temp_dir().join(format!("sqlite_rs_win_realign_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = SpillConfig {
            work_mem_bytes: 8 * 1024,
            max_spill_bytes: None,
            temp_store: TempStore::File,
            is_memory_db: false,
            temp_dir: Some(dir.clone()),
        };
        let tracker = SpillTracker::new(&cfg);
        let mut realigner = SpillableWindowResultRealigner::new(cfg, tracker.clone());

        // Push out-of-order row_ids across 2 simulated OVER specs.
        for i in (0..300u64).rev() {
            realigner
                .push(
                    i,
                    vec![
                        Value::Integer(0),
                        Value::Integer((i * 10) as i64),
                        Value::Text("pad".repeat(20)),
                    ],
                )
                .unwrap();
        }
        for i in 0..300u64 {
            realigner
                .push(
                    i,
                    vec![
                        Value::Integer(1),
                        Value::Integer((i * 100) as i64),
                        Value::Text("pad".repeat(20)),
                    ],
                )
                .unwrap();
        }

        let rows = realigner.finish_into_rows().unwrap();
        assert!(tracker.stats().files_created > 0);
        assert_eq!(rows.len(), 600);
        for i in 0..300u64 {
            let first = &rows[(i * 2) as usize];
            let second = &rows[(i * 2 + 1) as usize];
            assert_eq!(first.0, i);
            assert_eq!(second.0, i);
            assert_eq!(first.1[0], Value::Integer(0));
            assert_eq!(second.1[0], Value::Integer(1));
        }
        assert_eq!(count_files(&dir), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
