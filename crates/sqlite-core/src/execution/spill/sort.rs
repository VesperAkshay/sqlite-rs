//! External K-way merge sort (`Sort` / `ORDER BY` / compound `ORDER BY`).

use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::rc::Rc;

use sqlite_types::{Collation, Value};

use crate::execution::aggregate::{TopNCollector, compare_sort_keys, sort_entries};
use crate::execution::spill::{SpillConfig, SpillReader, SpillTracker, TempSpillFile};
use crate::execution::{EngineError, ExecutionStats, estimate_row_bytes};
use crate::sql::OrderByItem;

/// Maximum number of sorted run files merged simultaneously in a single K-way pass.
///
/// Caps open file descriptors well below typical OS per-process limits.
pub(crate) const MAX_MERGE_FAN_IN: usize = 32;

struct SortMeta {
    order_by: Vec<OrderByItem>,
    collations: Vec<Collation>,
    comparisons: Cell<u64>,
}

struct HeapEntry {
    row: Vec<Value>,
    keys: Vec<Value>,
    source_idx: usize,
    meta: Rc<SortMeta>,
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapEntry {}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.meta
            .comparisons
            .set(self.meta.comparisons.get().saturating_add(1));
        // BinaryHeap is a max-heap; reverse key ordering so the smallest key pops first.
        compare_sort_keys(
            &other.keys,
            &self.keys,
            &self.meta.order_by,
            &self.meta.collations,
        )
        .then_with(|| other.source_idx.cmp(&self.source_idx))
    }
}

enum RunSource {
    Disk(SpillReader),
    Memory(std::vec::IntoIter<(Vec<Value>, Vec<Value>)>),
}

impl RunSource {
    #[allow(clippy::type_complexity)]
    fn next_pair(&mut self) -> Result<Option<(Vec<Value>, Vec<Value>)>, EngineError> {
        match self {
            Self::Disk(reader) => reader.read_row_pair(),
            Self::Memory(iter) => Ok(iter.next()),
        }
    }
}

enum SorterState {
    Empty,
    TopN {
        collector: TopNCollector,
        limit_k: usize,
        pushed_count: usize,
        mem_bytes: usize,
    },
    Buffered {
        buf: Vec<(Vec<Value>, Vec<Value>)>,
        mem_bytes: usize,
        runs: Vec<SpillReader>,
        sort_comparisons: u64,
    },
}

/// External K-way merge sorter with in-memory fast path and `TopNCollector` support.
pub(crate) struct ExternalSorter {
    order_by: Vec<OrderByItem>,
    collations: Vec<Collation>,
    top_n: Option<usize>,
    config: SpillConfig,
    tracker: SpillTracker,
    state: SorterState,
}

impl ExternalSorter {
    pub(crate) fn new(
        order_by: Vec<OrderByItem>,
        collations: Vec<Collation>,
        top_n: Option<usize>,
        config: SpillConfig,
        tracker: SpillTracker,
    ) -> Self {
        let state = match top_n {
            Some(0) => SorterState::Empty,
            Some(k) => SorterState::TopN {
                collector: TopNCollector::new(k, &order_by, &collations),
                limit_k: k,
                pushed_count: 0,
                mem_bytes: 0,
            },
            None => SorterState::Buffered {
                buf: Vec::new(),
                mem_bytes: 0,
                runs: Vec::new(),
                sort_comparisons: 0,
            },
        };
        Self {
            order_by,
            collations,
            top_n,
            config,
            tracker,
            state,
        }
    }

    pub(crate) fn push(
        &mut self,
        row: Vec<Value>,
        sort_keys: Vec<Value>,
    ) -> Result<(), EngineError> {
        crate::runtime::tick()?;
        match &mut self.state {
            SorterState::Empty => Ok(()),
            SorterState::TopN {
                collector,
                limit_k,
                pushed_count,
                mem_bytes,
            } => {
                if *pushed_count < *limit_k {
                    let row_bytes =
                        estimate_row_bytes(&row).saturating_add(estimate_row_bytes(&sort_keys));
                    *mem_bytes = mem_bytes.saturating_add(row_bytes);
                    if self.config.check_or_should_spill("Sort", *mem_bytes)? {
                        // Top-N buffer exceeded work_mem; transition to external merge sort.
                        let old_state = std::mem::replace(
                            &mut self.state,
                            SorterState::Buffered {
                                buf: Vec::new(),
                                mem_bytes: 0,
                                runs: Vec::new(),
                                sort_comparisons: 0,
                            },
                        );
                        if let SorterState::TopN { collector, .. } = old_state {
                            let mut tmp_stats = ExecutionStats::default();
                            let mut entries = collector.into_entries(&mut tmp_stats);
                            entries.push((row, sort_keys));
                            if let SorterState::Buffered {
                                buf,
                                mem_bytes: bmem,
                                runs,
                                sort_comparisons,
                            } = &mut self.state
                            {
                                *sort_comparisons =
                                    sort_comparisons.saturating_add(tmp_stats.sort_comparisons);
                                *buf = entries;
                                sort_entries_counted(
                                    buf,
                                    &self.order_by,
                                    &self.collations,
                                    sort_comparisons,
                                );
                                let file = TempSpillFile::create("sort-run", self.tracker.clone())?;
                                let mut writer = file.into_writer()?;
                                for (r, k) in buf.iter() {
                                    writer.write_row_pair(r, k)?;
                                }
                                self.tracker.record_spill_unit();
                                let reader = writer.finish_and_rewind()?;
                                runs.push(reader);
                                buf.clear();
                                *bmem = 0;
                            }
                        }
                        return Ok(());
                    }
                }
                *pushed_count = pushed_count.saturating_add(1);
                collector.push(row, sort_keys);
                Ok(())
            }
            SorterState::Buffered {
                buf,
                mem_bytes,
                runs,
                sort_comparisons,
            } => {
                let row_bytes =
                    estimate_row_bytes(&row).saturating_add(estimate_row_bytes(&sort_keys));
                buf.push((row, sort_keys));
                *mem_bytes = mem_bytes.saturating_add(row_bytes);

                if self.config.check_or_should_spill("Sort", *mem_bytes)? {
                    sort_entries_counted(buf, &self.order_by, &self.collations, sort_comparisons);
                    let file = TempSpillFile::create("sort-run", self.tracker.clone())?;
                    let mut writer = file.into_writer()?;
                    for (r, k) in buf.iter() {
                        writer.write_row_pair(r, k)?;
                    }
                    self.tracker.record_spill_unit();
                    let reader = writer.finish_and_rewind()?;
                    runs.push(reader);
                    buf.clear();
                    *mem_bytes = 0;
                }
                Ok(())
            }
        }
    }

    pub(crate) fn into_iter(
        self,
        stats: &mut ExecutionStats,
    ) -> Result<ExternalSortIter, EngineError> {
        match self.state {
            SorterState::Empty => Ok(ExternalSortIter::empty()),
            SorterState::TopN { collector, .. } => {
                let rows = collector.into_sorted_rows(stats);
                Ok(ExternalSortIter::from_rows(rows))
            }
            SorterState::Buffered {
                mut buf,
                mut runs,
                sort_comparisons,
                ..
            } => {
                stats.sort_comparisons = stats.sort_comparisons.saturating_add(sort_comparisons);

                if runs.is_empty() {
                    if buf.is_empty() {
                        return Ok(ExternalSortIter::empty());
                    }
                    sort_entries(&mut buf, &self.order_by, &self.collations, stats);
                    return Ok(ExternalSortIter::from_pairs(buf, self.top_n));
                }

                let mut merge_comparisons = 0u64;
                while runs.len() > MAX_MERGE_FAN_IN {
                    let mut next_runs = Vec::with_capacity(runs.len().div_ceil(MAX_MERGE_FAN_IN));
                    while !runs.is_empty() {
                        let take = runs.len().min(MAX_MERGE_FAN_IN);
                        let batch: Vec<SpillReader> = runs.drain(..take).collect();
                        if batch.len() == 1 {
                            next_runs.extend(batch);
                        } else {
                            let merged = merge_runs_to_file(
                                batch,
                                &self.order_by,
                                &self.collations,
                                &self.tracker,
                                &mut merge_comparisons,
                            )?;
                            next_runs.push(merged);
                        }
                    }
                    runs = next_runs;
                }
                stats.sort_comparisons = stats.sort_comparisons.saturating_add(merge_comparisons);

                let mut sources: Vec<Option<RunSource>> =
                    runs.into_iter().map(|r| Some(RunSource::Disk(r))).collect();
                if !buf.is_empty() {
                    sort_entries(&mut buf, &self.order_by, &self.collations, stats);
                    sources.push(Some(RunSource::Memory(buf.into_iter())));
                }

                ExternalSortIter::new_merge(sources, self.order_by, self.collations, self.top_n)
            }
        }
    }

    pub(crate) fn finish_into_rows(
        self,
        stats: &mut ExecutionStats,
    ) -> Result<Vec<Vec<Value>>, EngineError> {
        let mut iter = self.into_iter(stats)?;
        let rows: Result<Vec<Vec<Value>>, EngineError> = iter.by_ref().collect();
        stats.sort_comparisons = stats.sort_comparisons.saturating_add(iter.comparisons());
        rows
    }
}

fn sort_entries_counted(
    entries: &mut [(Vec<Value>, Vec<Value>)],
    order_by: &[OrderByItem],
    collations: &[Collation],
    comparisons: &mut u64,
) {
    let mut local = 0u64;
    entries.sort_by(|(_, keys_a), (_, keys_b)| {
        local = local.saturating_add(1);
        compare_sort_keys(keys_a, keys_b, order_by, collations)
    });
    *comparisons = comparisons.saturating_add(local);
}

fn merge_runs_to_file(
    batch: Vec<SpillReader>,
    order_by: &[OrderByItem],
    collations: &[Collation],
    tracker: &SpillTracker,
    comparisons: &mut u64,
) -> Result<SpillReader, EngineError> {
    let meta = Rc::new(SortMeta {
        order_by: order_by.to_vec(),
        collations: collations.to_vec(),
        comparisons: Cell::new(0),
    });
    let mut readers: Vec<Option<SpillReader>> = batch.into_iter().map(Some).collect();
    let mut heap = BinaryHeap::with_capacity(readers.len());

    for (idx, slot) in readers.iter_mut().enumerate() {
        if let Some(reader) = slot.as_mut() {
            match reader.read_row_pair()? {
                Some((row, keys)) => heap.push(HeapEntry {
                    row,
                    keys,
                    source_idx: idx,
                    meta: Rc::clone(&meta),
                }),
                None => {
                    *slot = None;
                }
            }
        }
    }

    let file = TempSpillFile::create("sort-merge", tracker.clone())?;
    let mut writer = file.into_writer()?;

    while let Some(HeapEntry {
        row,
        keys,
        source_idx,
        meta: _,
    }) = heap.pop()
    {
        writer.write_row_pair(&row, &keys)?;
        if let Some(reader) = readers[source_idx].as_mut() {
            match reader.read_row_pair()? {
                Some((next_row, next_keys)) => heap.push(HeapEntry {
                    row: next_row,
                    keys: next_keys,
                    source_idx,
                    meta: Rc::clone(&meta),
                }),
                None => {
                    // Drop finished reader immediately to close & unlink its temp file.
                    readers[source_idx] = None;
                }
            }
        }
    }

    tracker.record_spill_unit();
    *comparisons = comparisons.saturating_add(meta.comparisons.get());
    writer.finish_and_rewind()
}

enum IterInner {
    Empty,
    InMemoryRows(std::vec::IntoIter<Vec<Value>>),
    InMemoryPairs {
        iter: std::vec::IntoIter<(Vec<Value>, Vec<Value>)>,
        remaining: Option<usize>,
    },
    Merge {
        sources: Vec<Option<RunSource>>,
        heap: BinaryHeap<HeapEntry>,
        meta: Rc<SortMeta>,
        remaining: Option<usize>,
        errored: bool,
    },
}

/// Lazy streaming iterator yielding sorted rows and cleaning up spill files on drop.
pub(crate) struct ExternalSortIter {
    inner: IterInner,
}

impl ExternalSortIter {
    fn empty() -> Self {
        Self {
            inner: IterInner::Empty,
        }
    }

    fn from_rows(rows: Vec<Vec<Value>>) -> Self {
        Self {
            inner: IterInner::InMemoryRows(rows.into_iter()),
        }
    }

    fn from_pairs(pairs: Vec<(Vec<Value>, Vec<Value>)>, limit: Option<usize>) -> Self {
        Self {
            inner: IterInner::InMemoryPairs {
                iter: pairs.into_iter(),
                remaining: limit,
            },
        }
    }

    fn new_merge(
        mut sources: Vec<Option<RunSource>>,
        order_by: Vec<OrderByItem>,
        collations: Vec<Collation>,
        limit: Option<usize>,
    ) -> Result<Self, EngineError> {
        let meta = Rc::new(SortMeta {
            order_by,
            collations,
            comparisons: Cell::new(0),
        });
        let mut heap = BinaryHeap::with_capacity(sources.len());
        for (idx, slot) in sources.iter_mut().enumerate() {
            if let Some(source) = slot.as_mut() {
                match source.next_pair()? {
                    Some((row, keys)) => heap.push(HeapEntry {
                        row,
                        keys,
                        source_idx: idx,
                        meta: Rc::clone(&meta),
                    }),
                    None => {
                        *slot = None;
                    }
                }
            }
        }
        Ok(Self {
            inner: IterInner::Merge {
                sources,
                heap,
                meta,
                remaining: limit,
                errored: false,
            },
        })
    }

    /// Returns the number of sort key comparisons performed lazily by this iterator.
    #[must_use]
    pub(crate) fn comparisons(&self) -> u64 {
        match &self.inner {
            IterInner::Merge { meta, .. } => meta.comparisons.get(),
            _ => 0,
        }
    }
}

impl Iterator for ExternalSortIter {
    type Item = Result<Vec<Value>, EngineError>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            IterInner::Empty => None,
            IterInner::InMemoryRows(iter) => iter.next().map(Ok),
            IterInner::InMemoryPairs { iter, remaining } => {
                if let Some(rem) = remaining {
                    if *rem == 0 {
                        return None;
                    }
                    *rem -= 1;
                }
                iter.next().map(|(row, _)| Ok(row))
            }
            IterInner::Merge {
                sources,
                heap,
                meta,
                remaining,
                errored,
            } => {
                if *errored {
                    return None;
                }
                if let Some(rem) = remaining
                    && *rem == 0
                {
                    sources.clear();
                    heap.clear();
                    return None;
                }
                let entry = heap.pop()?;
                let HeapEntry {
                    row,
                    keys: _,
                    source_idx,
                    meta: _,
                } = entry;

                if let Some(source) = sources[source_idx].as_mut() {
                    match source.next_pair() {
                        Ok(Some((next_row, next_keys))) => {
                            heap.push(HeapEntry {
                                row: next_row,
                                keys: next_keys,
                                source_idx,
                                meta: Rc::clone(meta),
                            });
                        }
                        Ok(None) => {
                            sources[source_idx] = None;
                        }
                        Err(err) => {
                            *errored = true;
                            sources.clear();
                            heap.clear();
                            return Some(Err(err));
                        }
                    }
                }

                if let Some(rem) = remaining {
                    *rem -= 1;
                }
                Some(Ok(row))
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::execution::spill::{MIN_SPILL_WORK_MEM_BYTES, TempStore};
    use crate::sql::{Expr, Literal, NullsOrder, SortDirection};

    fn order_item(direction: SortDirection, nulls: Option<NullsOrder>) -> OrderByItem {
        OrderByItem {
            expr: Expr::Literal(Literal::Null),
            direction,
            nulls,
        }
    }

    struct TempDirGuard(PathBuf);

    impl TempDirGuard {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "sqlite_rs_sort_test_{}_{}_{}",
                name,
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos())
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn count_files(&self) -> usize {
            std::fs::read_dir(&self.0).unwrap().count()
        }
    }

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn spill_config(dir: &TempDirGuard, work_mem_bytes: usize) -> SpillConfig {
        SpillConfig {
            work_mem_bytes,
            max_spill_bytes: None,
            temp_store: TempStore::File,
            is_memory_db: false,
            temp_dir: Some(dir.0.clone()),
        }
    }

    #[test]
    fn in_memory_fast_path_creates_zero_spill_files() {
        let dir = TempDirGuard::new("fast_path");
        let cfg = spill_config(&dir, 64 * 1024);
        let tracker = SpillTracker::new(&cfg);
        let order_by = vec![order_item(SortDirection::Asc, None)];
        let collations = vec![Collation::Binary];

        let mut sorter = ExternalSorter::new(order_by, collations, None, cfg, tracker.clone());
        for v in [5_i64, 1, 4, 2, 3] {
            sorter
                .push(vec![Value::Integer(v)], vec![Value::Integer(v)])
                .unwrap();
        }

        let mut stats = ExecutionStats::default();
        let rows = sorter.finish_into_rows(&mut stats).unwrap();
        tracker.flush_into_execution_stats(&mut stats);

        assert_eq!(
            rows,
            vec![
                vec![Value::Integer(1)],
                vec![Value::Integer(2)],
                vec![Value::Integer(3)],
                vec![Value::Integer(4)],
                vec![Value::Integer(5)],
            ]
        );
        assert_eq!(stats.spill_files_created, 0);
        assert_eq!(tracker.stats().files_created, 0);
        assert!(stats.sort_comparisons > 0);
        assert_eq!(dir.count_files(), 0);
    }

    #[test]
    fn top_n_fast_path_and_zero_limit() {
        let dir = TempDirGuard::new("top_n");
        let cfg = spill_config(&dir, 8 * 1024);
        let tracker = SpillTracker::new(&cfg);
        let order_by = vec![order_item(SortDirection::Asc, None)];
        let collations = vec![Collation::Binary];

        // top_n = Some(0) yields 0 rows and creates 0 files.
        let mut zero_sorter = ExternalSorter::new(
            order_by.clone(),
            collations.clone(),
            Some(0),
            cfg.clone(),
            tracker.clone(),
        );
        for v in [3_i64, 1, 2] {
            zero_sorter
                .push(vec![Value::Integer(v)], vec![Value::Integer(v)])
                .unwrap();
        }
        let mut stats = ExecutionStats::default();
        let zero_rows = zero_sorter.finish_into_rows(&mut stats).unwrap();
        assert_eq!(zero_rows.len(), 0);
        assert_eq!(tracker.stats().files_created, 0);

        // top_n = Some(3) uses TopNCollector and yields smallest 3 with 0 files even for many rows.
        let mut top_sorter =
            ExternalSorter::new(order_by, collations, Some(3), cfg, tracker.clone());
        for v in (0..500_i64).rev() {
            let payload = format!("row-{v:04}-payload-padding-for-size");
            top_sorter
                .push(
                    vec![Value::Integer(v), Value::Text(payload)],
                    vec![Value::Integer(v)],
                )
                .unwrap();
        }
        let mut top_stats = ExecutionStats::default();
        let top_rows = top_sorter.finish_into_rows(&mut top_stats).unwrap();
        let ids: Vec<i64> = top_rows
            .into_iter()
            .map(|r| match r[0] {
                Value::Integer(i) => i,
                _ => panic!("expected integer"),
            })
            .collect();
        assert_eq!(ids, vec![0, 1, 2]);
        assert_eq!(tracker.stats().files_created, 0);
        assert!(top_stats.sort_comparisons > 0);
        assert_eq!(dir.count_files(), 0);
    }

    #[test]
    fn single_pass_spill_sorts_correctly_and_cleans_up() {
        let dir = TempDirGuard::new("single_pass");
        let cfg = spill_config(&dir, MIN_SPILL_WORK_MEM_BYTES);
        let tracker = SpillTracker::new(&cfg);
        let order_by = vec![order_item(SortDirection::Asc, None)];
        let collations = vec![Collation::Binary];

        let mut sorter = ExternalSorter::new(order_by, collations, None, cfg, tracker.clone());
        let total = 300_i64;
        for i in 0..total {
            // Deterministic pseudo-shuffled keys.
            let key = (i * 97 + 13) % total;
            let payload = "x".repeat(120);
            sorter
                .push(
                    vec![Value::Integer(key), Value::Text(payload)],
                    vec![Value::Integer(key)],
                )
                .unwrap();
        }

        let mut stats = ExecutionStats::default();
        let rows = sorter.finish_into_rows(&mut stats).unwrap();
        tracker.flush_into_execution_stats(&mut stats);

        let spill_stats = tracker.stats();
        assert!(
            spill_stats.files_created >= 2 && spill_stats.files_created <= MAX_MERGE_FAN_IN as u64,
            "expected single-pass spill (2..=32 files), got {}",
            spill_stats.files_created
        );
        assert!(spill_stats.bytes_written > 0);
        assert!(spill_stats.bytes_read > 0);
        assert!(stats.sort_comparisons > 0);

        let keys: Vec<i64> = rows
            .into_iter()
            .map(|r| match r[0] {
                Value::Integer(k) => k,
                _ => panic!("expected integer"),
            })
            .collect();
        let expected: Vec<i64> = (0..total).collect();
        assert_eq!(keys, expected);
        assert_eq!(dir.count_files(), 0);
    }

    #[test]
    fn multi_pass_spill_exceeding_fan_in_merges_and_cleans_up() {
        let dir = TempDirGuard::new("multi_pass");
        let cfg = spill_config(&dir, MIN_SPILL_WORK_MEM_BYTES);
        let tracker = SpillTracker::new(&cfg);
        let order_by = vec![order_item(SortDirection::Desc, None)];
        let collations = vec![Collation::Binary];

        let mut sorter = ExternalSorter::new(order_by, collations, None, cfg, tracker.clone());
        // Each row (~220 bytes * 2 = ~440 bytes) forces a spill every ~19 rows -> >45 runs for 900 rows.
        let total = 900_i64;
        for i in 0..total {
            let key = (i * 193 + 7) % total;
            let payload = format!("payload-{key:04}-{}", "a".repeat(160));
            sorter
                .push(
                    vec![Value::Integer(key), Value::Text(payload)],
                    vec![Value::Integer(key)],
                )
                .unwrap();
        }

        let initial_runs = tracker.stats().runs_or_partitions_spilled;
        assert!(
            initial_runs > MAX_MERGE_FAN_IN as u64,
            "expected > {MAX_MERGE_FAN_IN} initial runs for multi-pass test, got {initial_runs}"
        );

        let mut stats = ExecutionStats::default();
        let rows = sorter.finish_into_rows(&mut stats).unwrap();
        tracker.flush_into_execution_stats(&mut stats);

        // Multi-pass creates intermediate merge runs on top of the initial runs.
        assert!(tracker.stats().files_created > initial_runs);
        assert_eq!(rows.len(), total as usize);
        let keys: Vec<i64> = rows
            .into_iter()
            .map(|r| match r[0] {
                Value::Integer(k) => k,
                _ => panic!("expected integer"),
            })
            .collect();
        let expected: Vec<i64> = (0..total).rev().collect();
        assert_eq!(keys, expected);
        assert_eq!(dir.count_files(), 0);
    }

    #[test]
    fn ordering_asc_desc_nulls_and_collations_across_spill() {
        let dir = TempDirGuard::new("collations");
        let cfg = spill_config(&dir, MIN_SPILL_WORK_MEM_BYTES);
        let tracker = SpillTracker::new(&cfg);

        // Sort by (col0 ASC NULLS LAST, col1 DESC NULLS FIRST) with (NoCase, Rtrim).
        let order_by = vec![
            order_item(SortDirection::Asc, Some(NullsOrder::Last)),
            order_item(SortDirection::Desc, Some(NullsOrder::First)),
        ];
        let collations = vec![Collation::NoCase, Collation::Rtrim];

        let mut sorter = ExternalSorter::new(order_by, collations, None, cfg, tracker.clone());
        let pad = "p".repeat(1200);
        let inputs = vec![
            (
                Value::Text("b".to_owned()),
                Value::Text("x   ".to_owned()),
                1,
            ),
            (Value::Null, Value::Text("z".to_owned()), 2),
            (Value::Text("A".to_owned()), Value::Text("a".to_owned()), 3),
            (Value::Text("a".to_owned()), Value::Null, 4),
            (
                Value::Text("a".to_owned()),
                Value::Text("b  ".to_owned()),
                5,
            ),
            (Value::Text("B".to_owned()), Value::Text("y".to_owned()), 6),
            (Value::Null, Value::Null, 7),
        ];

        for (k0, k1, id) in inputs {
            sorter
                .push(
                    vec![Value::Integer(id), Value::Text(pad.clone())],
                    vec![k0, k1],
                )
                .unwrap();
        }
        // Force at least one spill with extra padding rows that sort after "b" (e.g. "z").
        for i in 0..10_i64 {
            sorter
                .push(
                    vec![Value::Integer(100 + i), Value::Text(pad.clone())],
                    vec![Value::Text(format!("z{i}")), Value::Text("m".to_owned())],
                )
                .unwrap();
        }
        assert!(tracker.stats().files_created >= 1);

        let mut stats = ExecutionStats::default();
        let rows = sorter.finish_into_rows(&mut stats).unwrap();
        let ids: Vec<i64> = rows
            .into_iter()
            .map(|r| match r[0] {
                Value::Integer(id) => id,
                _ => panic!("expected integer"),
            })
            .collect();

        // Expected order:
        // "a"/"A" group (ASC): NULLS FIRST -> id 4 (Null), then DESC: "b  " (5) > "a" (3)
        // "b"/"B" group (ASC): DESC: "y" (6) > "x   " (1)
        // "z0".."z9": 100..109
        // NULLS LAST group: NULLS FIRST -> id 7 (Null), then "z" (2)
        let mut expected = vec![4, 5, 3, 6, 1];
        expected.extend(100..110);
        expected.extend([7, 2]);
        assert_eq!(ids, expected);
        assert_eq!(dir.count_files(), 0);
    }

    #[test]
    fn early_drop_for_limit_cleans_up_remaining_spill_files() {
        let dir = TempDirGuard::new("early_drop");
        let cfg = spill_config(&dir, MIN_SPILL_WORK_MEM_BYTES);
        let tracker = SpillTracker::new(&cfg);
        let order_by = vec![order_item(SortDirection::Asc, None)];
        let collations = vec![Collation::Binary];

        let mut sorter = ExternalSorter::new(order_by, collations, None, cfg, tracker.clone());
        for i in (0..400_i64).rev() {
            let payload = "y".repeat(120);
            sorter
                .push(
                    vec![Value::Integer(i), Value::Text(payload)],
                    vec![Value::Integer(i)],
                )
                .unwrap();
        }
        assert!(tracker.stats().files_created >= 2);

        let mut stats = ExecutionStats::default();
        {
            let iter = sorter.into_iter(&mut stats).unwrap();
            // Spill files are still open on disk while iterator is alive.
            assert!(dir.count_files() >= 2);
            let first_five: Vec<i64> = iter
                .take(5)
                .map(|res| match res.unwrap()[0] {
                    Value::Integer(v) => v,
                    _ => panic!("expected integer"),
                })
                .collect();
            assert_eq!(first_five, vec![0, 1, 2, 3, 4]);
        }
        // Dropping ExternalSortIter early immediately closes and deletes all temp files.
        assert_eq!(dir.count_files(), 0);
    }

    #[test]
    fn temp_store_memory_returns_memory_limit_exceeded() {
        let dir = TempDirGuard::new("mem_limit");
        let cfg = SpillConfig {
            work_mem_bytes: MIN_SPILL_WORK_MEM_BYTES,
            max_spill_bytes: None,
            temp_store: TempStore::Memory,
            is_memory_db: false,
            temp_dir: Some(dir.0.clone()),
        };
        let tracker = SpillTracker::new(&cfg);
        let order_by = vec![order_item(SortDirection::Asc, None)];
        let collations = vec![Collation::Binary];

        let mut sorter = ExternalSorter::new(order_by, collations, None, cfg, tracker.clone());
        let mut err = None;
        for i in 0..500_i64 {
            let payload = "z".repeat(120);
            if let Err(e) = sorter.push(
                vec![Value::Integer(i), Value::Text(payload)],
                vec![Value::Integer(i)],
            ) {
                err = Some(e);
                break;
            }
        }
        assert!(matches!(
            err,
            Some(EngineError::MemoryLimitExceeded {
                operator: "Sort",
                limit_bytes: MIN_SPILL_WORK_MEM_BYTES,
            })
        ));
        assert_eq!(tracker.stats().files_created, 0);
        assert_eq!(dir.count_files(), 0);
    }
}
