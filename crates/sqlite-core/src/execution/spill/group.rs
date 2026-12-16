//! Spillable hash-partitioned `GROUP BY` and `DISTINCT` execution.

use std::cmp::Ordering;
use std::collections::{BTreeSet, BinaryHeap};

use sqlite_types::{Collation, Value};

use crate::execution::aggregate::SqliteGroupKey;
use crate::execution::spill::{
    SpillConfig, SpillReader, SpillTracker, SpillWriter, TempSpillFile, hash_sqlite_key,
};
use crate::execution::{EngineError, estimate_row_bytes};

const NUM_PARTITIONS: usize = 16;
const MAX_PARTITION_DEPTH: u8 = 4;
const INITIAL_SEED: u64 = 0;

pub(crate) type GroupRowIter<'a> =
    &'a mut dyn Iterator<Item = Result<(Vec<Value>, Vec<Value>), EngineError>>;

struct PartitionSink {
    writer: SpillWriter,
    bytes: usize,
}

fn open_partition_sink<'a>(
    slots: &'a mut [Option<PartitionSink>],
    idx: usize,
    tag: &str,
    tracker: &SpillTracker,
) -> Result<&'a mut PartitionSink, EngineError> {
    if slots[idx].is_none() {
        let file = TempSpillFile::create(tag, tracker.clone())?;
        let writer = file.into_writer()?;
        tracker.record_spill_unit();
        slots[idx] = Some(PartitionSink { writer, bytes: 0 });
    }
    slots[idx]
        .as_mut()
        .ok_or_else(|| EngineError::Execution("missing partition sink".to_owned()))
}

fn new_partition_slots() -> Vec<Option<PartitionSink>> {
    (0..NUM_PARTITIONS).map(|_| None).collect()
}

#[allow(clippy::cast_possible_truncation)]
fn spill_pair_to_partition(
    slots: &mut [Option<PartitionSink>],
    collations: &[Collation],
    seed: u64,
    tracker: &SpillTracker,
    group_keys: &[Value],
    row: &[Value],
) -> Result<(), EngineError> {
    let h = hash_sqlite_key(group_keys, collations, seed);
    let idx = (h as usize) % NUM_PARTITIONS;
    let sink = open_partition_sink(slots, idx, "agg-part", tracker)?;
    sink.writer.write_row_pair(group_keys, row)?;
    sink.bytes = sink
        .bytes
        .saturating_add(estimate_row_bytes(group_keys))
        .saturating_add(estimate_row_bytes(row));
    Ok(())
}

enum GroupMode {
    InMemory(Vec<(Vec<Value>, Vec<Value>)>),
    Spilled(Vec<Option<PartitionSink>>),
}

/// Hash-partitioned spillable buffer for `GROUP BY` aggregation.
///
/// Buffers `(group_keys, row)` pairs in memory up to `config.work_mem_bytes`, then
/// hash-partitions into 16 temporary spill files when the budget is exceeded.
pub(crate) struct SpillableGroupPartitioner {
    collations: Vec<Collation>,
    config: SpillConfig,
    tracker: SpillTracker,
    mem_bytes: usize,
    mode: GroupMode,
}

impl SpillableGroupPartitioner {
    pub(crate) fn new(
        collations: Vec<Collation>,
        config: SpillConfig,
        tracker: SpillTracker,
    ) -> Self {
        Self {
            collations,
            config,
            tracker,
            mem_bytes: 0,
            mode: GroupMode::InMemory(Vec::new()),
        }
    }

    pub(crate) fn push_row(
        &mut self,
        group_keys: Vec<Value>,
        row: Vec<Value>,
    ) -> Result<(), EngineError> {
        let row_bytes = estimate_row_bytes(&group_keys).saturating_add(estimate_row_bytes(&row));
        self.mem_bytes = self.mem_bytes.saturating_add(row_bytes);

        match &mut self.mode {
            GroupMode::InMemory(rows) => {
                if self
                    .config
                    .check_or_should_spill("Aggregate", self.mem_bytes)?
                {
                    let buffered = std::mem::take(rows);
                    let mut slots = new_partition_slots();
                    for (gk, r) in buffered {
                        spill_pair_to_partition(
                            &mut slots,
                            &self.collations,
                            INITIAL_SEED,
                            &self.tracker,
                            &gk,
                            &r,
                        )?;
                    }
                    spill_pair_to_partition(
                        &mut slots,
                        &self.collations,
                        INITIAL_SEED,
                        &self.tracker,
                        &group_keys,
                        &row,
                    )?;
                    self.mode = GroupMode::Spilled(slots);
                } else {
                    rows.push((group_keys, row));
                }
            }
            GroupMode::Spilled(slots) => {
                spill_pair_to_partition(
                    slots,
                    &self.collations,
                    INITIAL_SEED,
                    &self.tracker,
                    &group_keys,
                    &row,
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn for_each_partition<F>(self, mut f: F) -> Result<(), EngineError>
    where
        F: FnMut(GroupRowIter<'_>) -> Result<(), EngineError>,
    {
        match self.mode {
            GroupMode::InMemory(rows) => {
                let mut iter = rows.into_iter().map(Ok);
                f(&mut iter)
            }
            GroupMode::Spilled(slots) => {
                for sink in slots.into_iter().flatten() {
                    process_group_partition(
                        sink,
                        &self.collations,
                        INITIAL_SEED,
                        0,
                        &self.config,
                        &self.tracker,
                        &mut f,
                    )?;
                }
                Ok(())
            }
        }
    }
}

fn process_group_partition<F>(
    sink: PartitionSink,
    collations: &[Collation],
    seed: u64,
    depth: u8,
    config: &SpillConfig,
    tracker: &SpillTracker,
    f: &mut F,
) -> Result<(), EngineError>
where
    F: FnMut(GroupRowIter<'_>) -> Result<(), EngineError>,
{
    let mut reader = sink.writer.finish_and_rewind()?;
    let should_subpartition = config.work_mem_bytes > 0
        && sink.bytes > config.work_mem_bytes
        && depth < MAX_PARTITION_DEPTH;

    if should_subpartition {
        let next_seed = seed.wrapping_add(1);
        let mut sub_slots = new_partition_slots();
        while let Some((gk, row)) = reader.read_row_pair()? {
            spill_pair_to_partition(&mut sub_slots, collations, next_seed, tracker, &gk, &row)?;
        }
        // Close and unlink the parent spill file before recursing into sub-partitions.
        drop(reader);

        for sub in sub_slots.into_iter().flatten() {
            process_group_partition(sub, collations, next_seed, depth + 1, config, tracker, f)?;
        }
        return Ok(());
    }

    let res = {
        let mut done = false;
        let mut iter = std::iter::from_fn(|| {
            if done {
                return None;
            }
            match reader.read_row_pair() {
                Ok(Some(pair)) => Some(Ok(pair)),
                Ok(None) => {
                    done = true;
                    None
                }
                Err(e) => {
                    done = true;
                    Some(Err(e))
                }
            }
        });
        f(&mut iter)
    };
    drop(reader);
    res
}

#[allow(clippy::cast_possible_truncation)]
fn spill_row_to_partition(
    slots: &mut [Option<PartitionSink>],
    seed: u64,
    tracker: &SpillTracker,
    row: &[Value],
) -> Result<(), EngineError> {
    let h = hash_sqlite_key(row, &[], seed);
    let idx = (h as usize) % NUM_PARTITIONS;
    let sink = open_partition_sink(slots, idx, "distinct-part", tracker)?;
    sink.writer.write_row(row)?;
    sink.bytes = sink.bytes.saturating_add(estimate_row_bytes(row));
    Ok(())
}

enum DistinctMode {
    InMemory {
        seen: BTreeSet<SqliteGroupKey>,
        ordered: Vec<Vec<Value>>,
    },
    Spilled(Vec<Option<PartitionSink>>),
}

/// Hash-partitioned spillable deduplicator for `DISTINCT`.
///
/// Deduplicates rows in a `BTreeSet<SqliteGroupKey>` up to `config.work_mem_bytes`,
/// then hash-partitions into 16 temporary spill files when the budget is exceeded.
pub(crate) struct SpillableDistinct {
    config: SpillConfig,
    tracker: SpillTracker,
    mem_bytes: usize,
    preserve_order: bool,
    next_row_id: u64,
    mode: DistinctMode,
}

impl SpillableDistinct {
    pub(crate) fn new(config: SpillConfig, tracker: SpillTracker) -> Self {
        Self {
            config,
            tracker,
            mem_bytes: 0,
            preserve_order: false,
            next_row_id: 0,
            mode: DistinctMode::InMemory {
                seen: BTreeSet::new(),
                ordered: Vec::new(),
            },
        }
    }

    pub(crate) fn new_ordered(config: SpillConfig, tracker: SpillTracker) -> Self {
        let mut s = Self::new(config, tracker);
        s.preserve_order = true;
        s
    }

    pub(crate) fn push_row(&mut self, row: Vec<Value>) -> Result<(), EngineError> {
        let row_id = self.next_row_id;
        self.next_row_id = self.next_row_id.saturating_add(1);
        let preserve_order = self.preserve_order;
        match &mut self.mode {
            DistinctMode::InMemory { seen, ordered } => {
                let row_bytes = estimate_row_bytes(&row);
                let inserted = if preserve_order {
                    if seen.insert(SqliteGroupKey(row.clone())) {
                        ordered.push(row);
                        true
                    } else {
                        false
                    }
                } else {
                    seen.insert(SqliteGroupKey(row))
                };
                if inserted {
                    let mult = if preserve_order { 2 } else { 1 };
                    self.mem_bytes = self
                        .mem_bytes
                        .saturating_add(row_bytes.saturating_mul(mult));
                    if self
                        .config
                        .check_or_should_spill("Distinct", self.mem_bytes)?
                    {
                        let buffered_seen = std::mem::take(seen);
                        let buffered_ordered = std::mem::take(ordered);
                        let mut slots = new_partition_slots();
                        if preserve_order {
                            for (idx, r) in buffered_ordered.into_iter().enumerate() {
                                spill_keyed_row_to_partition(
                                    &mut slots,
                                    INITIAL_SEED,
                                    &self.tracker,
                                    idx as u64,
                                    &r,
                                )?;
                            }
                        } else {
                            for key in buffered_seen {
                                spill_row_to_partition(
                                    &mut slots,
                                    INITIAL_SEED,
                                    &self.tracker,
                                    &key.0,
                                )?;
                            }
                        }
                        self.mode = DistinctMode::Spilled(slots);
                    }
                }
            }
            DistinctMode::Spilled(slots) => {
                if preserve_order {
                    spill_keyed_row_to_partition(slots, INITIAL_SEED, &self.tracker, row_id, &row)?;
                } else {
                    spill_row_to_partition(slots, INITIAL_SEED, &self.tracker, &row)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish_into_rows(self) -> Result<Vec<Vec<Value>>, EngineError> {
        let preserve_order = self.preserve_order;
        match self.mode {
            DistinctMode::InMemory { seen, ordered } => {
                if preserve_order {
                    Ok(ordered)
                } else {
                    Ok(seen.into_iter().map(|k| k.0).collect())
                }
            }
            DistinctMode::Spilled(slots) => {
                if preserve_order {
                    let mut sorter = crate::execution::spill::sort::ExternalSorter::new(
                        vec![crate::sql::OrderByItem {
                            expr: crate::sql::Expr::Literal(crate::sql::Literal::Integer(1)),
                            direction: crate::sql::SortDirection::Asc,
                            nulls: None,
                        }],
                        vec![Collation::Binary],
                        None,
                        self.config.clone(),
                        self.tracker.clone(),
                    );
                    for sink in slots.into_iter().flatten() {
                        dedup_partition_ordered(
                            sink,
                            INITIAL_SEED,
                            0,
                            &self.config,
                            &self.tracker,
                            &mut sorter,
                        )?;
                    }
                    let mut dummy_stats = crate::execution::ExecutionStats::default();
                    sorter.finish_into_rows(&mut dummy_stats)
                } else {
                    let mut out = Vec::new();
                    for sink in slots.into_iter().flatten() {
                        dedup_partition(
                            sink,
                            INITIAL_SEED,
                            0,
                            &self.config,
                            &self.tracker,
                            &mut out,
                        )?;
                    }
                    Ok(out)
                }
            }
        }
    }
}

#[allow(clippy::cast_possible_truncation)]
fn spill_keyed_row_to_partition(
    slots: &mut [Option<PartitionSink>],
    seed: u64,
    tracker: &SpillTracker,
    row_id: u64,
    row: &[Value],
) -> Result<(), EngineError> {
    let hash = hash_sqlite_key(row, &[], seed);
    let idx = (hash as usize) % NUM_PARTITIONS;
    if slots[idx].is_none() {
        let file = TempSpillFile::create("distinct-ord", tracker.clone())?;
        let writer = file.into_writer()?;
        tracker.record_spill_unit();
        slots[idx] = Some(PartitionSink { writer, bytes: 0 });
    }
    let sink = slots[idx].as_mut().expect("slot initialized");
    sink.writer.write_keyed_row(row_id, row)?;
    sink.bytes = sink
        .bytes
        .saturating_add(estimate_row_bytes(row))
        .saturating_add(8);
    Ok(())
}

#[allow(clippy::similar_names)]
fn dedup_partition_ordered(
    sink: PartitionSink,
    seed: u64,
    depth: u8,
    config: &SpillConfig,
    tracker: &SpillTracker,
    sorter: &mut crate::execution::spill::sort::ExternalSorter,
) -> Result<(), EngineError> {
    let mut reader = sink.writer.finish_and_rewind()?;

    if config.work_mem_bytes == 0
        || sink.bytes <= config.work_mem_bytes
        || depth >= MAX_PARTITION_DEPTH
    {
        let mut seen: std::collections::BTreeMap<SqliteGroupKey, u64> =
            std::collections::BTreeMap::new();
        while let Some((row_id, row)) = reader.read_keyed_row()? {
            let key = SqliteGroupKey(row);
            seen.entry(key)
                .and_modify(|min_id| {
                    if row_id < *min_id {
                        *min_id = row_id;
                    }
                })
                .or_insert(row_id);
        }
        drop(reader);
        for (key, row_id) in seen {
            let sort_key = i64::try_from(row_id).unwrap_or(i64::MAX);
            sorter.push(key.0, vec![Value::Integer(sort_key)])?;
        }
        return Ok(());
    }

    let next_seed = seed.wrapping_add(1);
    let mut sub_slots = new_partition_slots();
    while let Some((row_id, row)) = reader.read_keyed_row()? {
        spill_keyed_row_to_partition(&mut sub_slots, next_seed, tracker, row_id, &row)?;
    }
    drop(reader);

    for sub in sub_slots.into_iter().flatten() {
        dedup_partition_ordered(sub, next_seed, depth + 1, config, tracker, sorter)?;
    }
    Ok(())
}

#[allow(clippy::similar_names)]
fn dedup_partition(
    sink: PartitionSink,
    seed: u64,
    depth: u8,
    config: &SpillConfig,
    tracker: &SpillTracker,
    out: &mut Vec<Vec<Value>>,
) -> Result<(), EngineError> {
    let mut reader = sink.writer.finish_and_rewind()?;

    if config.work_mem_bytes == 0 || sink.bytes <= config.work_mem_bytes {
        let mut seen = BTreeSet::new();
        while let Some(row) = reader.read_row()? {
            seen.insert(SqliteGroupKey(row));
        }
        drop(reader);
        out.extend(seen.into_iter().map(|k| k.0));
        return Ok(());
    }

    if depth < MAX_PARTITION_DEPTH {
        let next_seed = seed.wrapping_add(1);
        let mut sub_slots = new_partition_slots();
        while let Some(row) = reader.read_row()? {
            spill_row_to_partition(&mut sub_slots, next_seed, tracker, &row)?;
        }
        drop(reader);

        for sub in sub_slots.into_iter().flatten() {
            dedup_partition(sub, next_seed, depth + 1, config, tracker, out)?;
        }
        return Ok(());
    }

    external_sort_dedup(reader, config, tracker, out)
}

struct MergeItem {
    key: SqliteGroupKey,
    run_idx: usize,
}

impl PartialEq for MergeItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.run_idx == other.run_idx
    }
}

impl Eq for MergeItem {}

impl PartialOrd for MergeItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MergeItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse order for min-heap behavior in BinaryHeap.
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.run_idx.cmp(&self.run_idx))
    }
}

fn flush_sorted_run(
    seen: &mut BTreeSet<SqliteGroupKey>,
    tracker: &SpillTracker,
) -> Result<SpillReader, EngineError> {
    let file = TempSpillFile::create("distinct-run", tracker.clone())?;
    let mut writer = file.into_writer()?;
    tracker.record_spill_unit();
    for key in std::mem::take(seen) {
        writer.write_row(&key.0)?;
    }
    writer.finish_and_rewind()
}

fn external_sort_dedup(
    mut reader: SpillReader,
    config: &SpillConfig,
    tracker: &SpillTracker,
    out: &mut Vec<Vec<Value>>,
) -> Result<(), EngineError> {
    let mut seen: BTreeSet<SqliteGroupKey> = BTreeSet::new();
    let mut run_bytes = 0usize;
    let mut runs: Vec<SpillReader> = Vec::new();

    while let Some(row) = reader.read_row()? {
        let row_bytes = estimate_row_bytes(&row);
        if seen.insert(SqliteGroupKey(row)) {
            run_bytes = run_bytes.saturating_add(row_bytes);
            if run_bytes > config.work_mem_bytes {
                runs.push(flush_sorted_run(&mut seen, tracker)?);
                run_bytes = 0;
            }
        }
    }
    drop(reader);

    if runs.is_empty() {
        out.extend(seen.into_iter().map(|k| k.0));
        return Ok(());
    }

    if !seen.is_empty() {
        runs.push(flush_sorted_run(&mut seen, tracker)?);
    }

    let mut heap = BinaryHeap::with_capacity(runs.len());
    for (idx, run) in runs.iter_mut().enumerate() {
        if let Some(row) = run.read_row()? {
            heap.push(MergeItem {
                key: SqliteGroupKey(row),
                run_idx: idx,
            });
        }
    }

    let mut prev: Option<SqliteGroupKey> = None;
    while let Some(item) = heap.pop() {
        if let Some(next_row) = runs[item.run_idx].read_row()? {
            heap.push(MergeItem {
                key: SqliteGroupKey(next_row),
                run_idx: item.run_idx,
            });
        }
        if prev.as_ref() != Some(&item.key) {
            prev = Some(item.key.clone());
            out.push(item.key.0);
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::too_many_lines,
    clippy::float_cmp,
    clippy::collapsible_if
)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use super::*;
    use crate::execution::spill::TempStore;

    struct TempDirGuard {
        path: PathBuf,
    }

    impl TempDirGuard {
        fn new(name: &str) -> Self {
            static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
            let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "sqlite_rs_group_test_{}_{}_{}",
                name,
                std::process::id(),
                id
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn assert_empty(&self) {
            let remaining: Vec<_> = std::fs::read_dir(&self.path)
                .unwrap()
                .filter_map(Result::ok)
                .collect();
            assert!(
                remaining.is_empty(),
                "leaked temp spill files in {}: {remaining:?}",
                self.path.display()
            );
        }
    }

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn spill_config(work_mem_bytes: usize, dir: &TempDirGuard) -> SpillConfig {
        SpillConfig {
            work_mem_bytes,
            max_spill_bytes: None,
            temp_store: TempStore::File,
            is_memory_db: false,
            temp_dir: Some(dir.path.clone()),
        }
    }

    #[test]
    fn group_partitioner_fast_path_creates_zero_spill_files() {
        let dir = TempDirGuard::new("group_fast");
        let cfg = spill_config(64 * 1024, &dir);
        let tracker = SpillTracker::new(&cfg);
        let mut part =
            SpillableGroupPartitioner::new(vec![Collation::Binary], cfg, tracker.clone());

        for i in 0..50_i64 {
            part.push_row(
                vec![Value::Integer(i % 10)],
                vec![Value::Integer(i), Value::Text("row".to_owned())],
            )
            .unwrap();
        }

        let mut invocations = 0usize;
        let mut total_rows = 0usize;
        part.for_each_partition(|iter| {
            invocations += 1;
            for item in iter {
                let _ = item?;
                total_rows += 1;
            }
            Ok(())
        })
        .unwrap();

        assert_eq!(invocations, 1);
        assert_eq!(total_rows, 50);
        assert_eq!(tracker.stats().files_created, 0);
        dir.assert_empty();
    }

    #[test]
    fn distinct_fast_path_creates_zero_spill_files() {
        let dir = TempDirGuard::new("distinct_fast");
        let cfg = spill_config(64 * 1024, &dir);
        let tracker = SpillTracker::new(&cfg);
        let mut distinct = SpillableDistinct::new(cfg, tracker.clone());

        for i in 0..100_i64 {
            distinct
                .push_row(vec![Value::Integer(i % 15), Value::Text("v".to_owned())])
                .unwrap();
        }

        let rows = distinct.finish_into_rows().unwrap();
        assert_eq!(rows.len(), 15);
        assert_eq!(tracker.stats().files_created, 0);
        dir.assert_empty();
    }

    #[test]
    fn group_partitioner_spills_high_cardinality_under_16k_budget() {
        let dir = TempDirGuard::new("group_high_card");
        let cfg = spill_config(16 * 1024, &dir);
        let tracker = SpillTracker::new(&cfg);
        let mut part =
            SpillableGroupPartitioner::new(vec![Collation::Binary], cfg, tracker.clone());

        let total = 5_500_i64;
        for i in 0..total {
            part.push_row(
                vec![Value::Integer(i)],
                vec![Value::Integer(i), Value::Text(format!("payload-{i:05}"))],
            )
            .unwrap();
        }

        let mut seen_counts: BTreeMap<i64, usize> = BTreeMap::new();
        let mut partition_count = 0usize;
        part.for_each_partition(|iter| {
            partition_count += 1;
            // Verify each distinct key appears in at most one partition by tracking per-partition keys.
            let mut local_keys = BTreeSet::new();
            for item in iter {
                let (gk, row) = item?;
                let Value::Integer(k) = gk[0] else {
                    panic!("expected integer key");
                };
                assert_eq!(row[0], Value::Integer(k));
                local_keys.insert(k);
                *seen_counts.entry(k).or_insert(0) += 1;
            }
            assert!(!local_keys.is_empty());
            Ok(())
        })
        .unwrap();

        assert!(partition_count > 1);
        assert!(tracker.stats().files_created > 0);
        assert_eq!(seen_counts.len(), total as usize);
        assert!(seen_counts.values().all(|&c| c == 1));
        dir.assert_empty();
    }

    #[test]
    fn distinct_spills_high_cardinality_under_16k_budget() {
        let dir = TempDirGuard::new("distinct_high_card");
        let cfg = spill_config(16 * 1024, &dir);
        let tracker = SpillTracker::new(&cfg);
        let mut distinct = SpillableDistinct::new(cfg, tracker.clone());

        let unique_count = 5_200_i64;
        for dup in 0..2 {
            for i in 0..unique_count {
                distinct
                    .push_row(vec![
                        Value::Integer(i),
                        Value::Text(format!("distinct-val-{i:05}")),
                    ])
                    .unwrap();
            }
            let _ = dup;
        }

        let rows = distinct.finish_into_rows().unwrap();
        assert_eq!(rows.len(), unique_count as usize);
        assert!(tracker.stats().files_created > 0);
        dir.assert_empty();
    }

    #[test]
    fn numeric_equivalence_null_grouping_and_collation_parity() {
        let dir = TempDirGuard::new("parity");
        let cfg = spill_config(8 * 1024, &dir);

        // 1) SpillableGroupPartitioner: 1 == 1.0, NULL == NULL, NoCase, Rtrim
        let tracker = SpillTracker::new(&cfg);
        let mut part = SpillableGroupPartitioner::new(
            vec![Collation::Binary, Collation::NoCase, Collation::Rtrim],
            cfg.clone(),
            tracker.clone(),
        );
        // Push enough padding rows to force spilling.
        for i in 0..400_i64 {
            part.push_row(
                vec![
                    Value::Integer(i + 100),
                    Value::Text("x".to_owned()),
                    Value::Text("y".to_owned()),
                ],
                vec![Value::Text("a".repeat(32))],
            )
            .unwrap();
        }
        // Equivalent keys that must land in the SAME partition.
        part.push_row(
            vec![
                Value::Integer(1),
                Value::Text("AbC".to_owned()),
                Value::Text("pad  ".to_owned()),
            ],
            vec![Value::Integer(10)],
        )
        .unwrap();
        part.push_row(
            vec![
                Value::Real(1.0),
                Value::Text("aBc".to_owned()),
                Value::Text("pad".to_owned()),
            ],
            vec![Value::Integer(20)],
        )
        .unwrap();
        part.push_row(
            vec![
                Value::Null,
                Value::Null,
                Value::Text("null-group".to_owned()),
            ],
            vec![Value::Integer(30)],
        )
        .unwrap();
        part.push_row(
            vec![
                Value::Null,
                Value::Null,
                Value::Text("null-group   ".to_owned()),
            ],
            vec![Value::Integer(40)],
        )
        .unwrap();

        let mut eq_partition_rows: Vec<i64> = Vec::new();
        let mut null_partition_rows: Vec<i64> = Vec::new();
        part.for_each_partition(|iter| {
            let mut local_eq = Vec::new();
            let mut local_null = Vec::new();
            for item in iter {
                let (gk, row) = item?;
                if matches!(gk[0], Value::Integer(1)) || matches!(gk[0], Value::Real(f) if f == 1.0)
                {
                    if let Value::Integer(v) = row[0] {
                        local_eq.push(v);
                    }
                } else if matches!(gk[0], Value::Null) && matches!(gk[1], Value::Null) {
                    if let Value::Integer(v) = row[0] {
                        local_null.push(v);
                    }
                }
            }
            if !local_eq.is_empty() {
                assert!(
                    eq_partition_rows.is_empty(),
                    "1 and 1.0 split across partitions!"
                );
                eq_partition_rows = local_eq;
            }
            if !local_null.is_empty() {
                assert!(
                    null_partition_rows.is_empty(),
                    "NULLs split across partitions!"
                );
                null_partition_rows = local_null;
            }
            Ok(())
        })
        .unwrap();

        eq_partition_rows.sort_unstable();
        null_partition_rows.sort_unstable();
        assert_eq!(eq_partition_rows, vec![10, 20]);
        assert_eq!(null_partition_rows, vec![30, 40]);

        // 2) SpillableDistinct: 1 == 1.0, 0 == -0.0, NULL == NULL across spill boundary
        let d_tracker = SpillTracker::new(&cfg);
        let mut distinct = SpillableDistinct::new(cfg, d_tracker.clone());
        for i in 0..400_i64 {
            distinct
                .push_row(vec![Value::Integer(i + 1000), Value::Text("z".repeat(32))])
                .unwrap();
        }
        distinct.push_row(vec![Value::Integer(1)]).unwrap();
        distinct.push_row(vec![Value::Real(1.0)]).unwrap();
        distinct.push_row(vec![Value::Integer(0)]).unwrap();
        distinct.push_row(vec![Value::Real(-0.0)]).unwrap();
        distinct.push_row(vec![Value::Null]).unwrap();
        distinct.push_row(vec![Value::Null]).unwrap();

        let rows = distinct.finish_into_rows().unwrap();
        assert_eq!(rows.len(), 403);
        assert!(d_tracker.stats().files_created > 0);
        dir.assert_empty();
    }

    #[test]
    fn skewed_single_group_and_identical_rows_fallback() {
        let dir = TempDirGuard::new("skew");
        let cfg = spill_config(8 * 1024, &dir);

        // Skewed GROUP BY: 1,000 rows all with the exact same group key (exceeds 8 KiB).
        let g_tracker = SpillTracker::new(&cfg);
        let mut part =
            SpillableGroupPartitioner::new(vec![Collation::Binary], cfg.clone(), g_tracker.clone());
        for i in 0..1_000_i64 {
            part.push_row(
                vec![Value::Integer(42)],
                vec![Value::Integer(i), Value::Text("same-group".to_owned())],
            )
            .unwrap();
        }
        let mut total_rows = 0usize;
        part.for_each_partition(|iter| {
            for item in iter {
                let (gk, _) = item?;
                assert_eq!(gk, vec![Value::Integer(42)]);
                total_rows += 1;
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(total_rows, 1_000);
        assert!(g_tracker.stats().files_created > 0);

        // Skewed DISTINCT: force spill with unique rows, then push 1,000 identical rows
        // into one partition so it exceeds 8 KiB and hits depth 4 / sort-dedup fallback.
        let d_tracker = SpillTracker::new(&cfg);
        let mut distinct = SpillableDistinct::new(cfg, d_tracker.clone());
        for i in 0..300_i64 {
            distinct
                .push_row(vec![Value::Integer(i), Value::Text("u".repeat(32))])
                .unwrap();
        }
        let skewed_row = vec![Value::Integer(999_999), Value::Text("skew".repeat(16))];
        for _ in 0..1_000 {
            distinct.push_row(skewed_row.clone()).unwrap();
        }
        let rows = distinct.finish_into_rows().unwrap();
        assert_eq!(rows.len(), 301);
        assert!(d_tracker.stats().files_created > 0);
        dir.assert_empty();
    }

    #[test]
    fn memory_limit_enforced_when_spilling_disabled() {
        let cfg = SpillConfig::memory_only(4 * 1024);
        let g_tracker = SpillTracker::new(&cfg);
        let mut part =
            SpillableGroupPartitioner::new(vec![Collation::Binary], cfg.clone(), g_tracker);
        let mut g_err = None;
        for i in 0..500_i64 {
            if let Err(e) = part.push_row(
                vec![Value::Integer(i)],
                vec![Value::Text("payload".repeat(8))],
            ) {
                g_err = Some(e);
                break;
            }
        }
        assert!(matches!(
            g_err,
            Some(EngineError::MemoryLimitExceeded {
                operator: "Aggregate",
                ..
            })
        ));

        let d_tracker = SpillTracker::new(&cfg);
        let mut distinct = SpillableDistinct::new(cfg, d_tracker);
        let mut d_err = None;
        for i in 0..500_i64 {
            if let Err(e) =
                distinct.push_row(vec![Value::Integer(i), Value::Text("payload".repeat(8))])
            {
                d_err = Some(e);
                break;
            }
        }
        assert!(matches!(
            d_err,
            Some(EngineError::MemoryLimitExceeded {
                operator: "Distinct",
                ..
            })
        ));
    }
}
