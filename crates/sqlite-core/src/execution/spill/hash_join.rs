//! Grace hash join with per-partition outer-row tracking.

use std::collections::HashMap;

use sqlite_types::{Affinity, Collation, Value};

use crate::execution::expression::apply_optional_value_affinity;
use crate::execution::spill::{
    SpillConfig, SpillReader, SpillTracker, SpillWriter, TempSpillFile, hash_sqlite_key,
};
use crate::execution::{EngineError, estimate_row_bytes};
use crate::planner::HashJoinKey;
use crate::sql::JoinType;

const NUM_PARTITIONS: usize = 16;
const MAX_RECURSION_DEPTH: usize = 4;
const ENTRY_OVERHEAD_BYTES: usize = 32;

struct HashBuildEntry {
    row_idx: usize,
    keys: Vec<Value>,
    next: Option<usize>,
    matched: bool,
}

struct InMemoryHashTable {
    build_rows: Vec<Vec<Value>>,
    heads: HashMap<u64, usize>,
    entries: Vec<HashBuildEntry>,
}

impl InMemoryHashTable {
    fn build(
        rows_with_keys: Vec<(Vec<Value>, Vec<Value>)>,
        collations: &[Collation],
        seed: u64,
    ) -> Self {
        let mut build_rows = Vec::with_capacity(rows_with_keys.len());
        let mut heads = HashMap::with_capacity(rows_with_keys.len());
        let mut entries = Vec::with_capacity(rows_with_keys.len());

        for (keys, row) in rows_with_keys {
            let row_idx = build_rows.len();
            build_rows.push(row);
            let hash = hash_sqlite_key(&keys, collations, seed);
            let entry_idx = entries.len();
            let prev = heads.insert(hash, entry_idx);
            entries.push(HashBuildEntry {
                row_idx,
                keys,
                next: prev,
                matched: false,
            });
        }

        Self {
            build_rows,
            heads,
            entries,
        }
    }

    fn finish(self, left_width: Option<usize>, out: &mut Vec<Vec<Value>>) {
        if let Some(width) = left_width {
            for (row, entry) in self.build_rows.into_iter().zip(self.entries) {
                if !entry.matched {
                    out.push(null_pad_left(row, width));
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn probe_row<F>(
        &mut self,
        probe_keys: &[Value],
        probe_row: &[Value],
        collations: &[Collation],
        seed: u64,
        build_on_left: bool,
        residual_match: &mut F,
        out: &mut Vec<Vec<Value>>,
    ) -> Result<bool, EngineError>
    where
        F: FnMut(&[Value]) -> Result<bool, EngineError>,
    {
        let hash = hash_sqlite_key(probe_keys, collations, seed);
        let mut next_entry = self.heads.get(&hash).copied();
        let mut matched = false;

        while let Some(entry_idx) = next_entry {
            let entry = &mut self.entries[entry_idx];
            next_entry = entry.next;
            if keys_equal_collated(probe_keys, &entry.keys, collations) {
                let brow = &self.build_rows[entry.row_idx];
                let (lrow, rrow) = if build_on_left {
                    (brow.as_slice(), probe_row)
                } else {
                    (probe_row, brow.as_slice())
                };
                let mut combined = Vec::with_capacity(lrow.len() + rrow.len());
                combined.extend_from_slice(lrow);
                combined.extend_from_slice(rrow);
                if residual_match(&combined)? {
                    matched = true;
                    entry.matched = true;
                    out.push(combined);
                }
            }
        }

        Ok(matched)
    }
}

enum JoinMode {
    InMemory {
        build_rows: Vec<(Vec<Value>, Vec<Value>)>,
        probe_rows: Vec<(Vec<Value>, Vec<Value>)>,
        build_mem_bytes: usize,
    },
    Spilled {
        build_writers: Vec<Option<SpillWriter>>,
        probe_writers: Vec<Option<SpillWriter>>,
    },
}

pub(crate) struct SpillableHashJoin {
    join_type: JoinType,
    build_on_left: bool,
    left_col_count: usize,
    right_col_count: usize,
    collations: Vec<Collation>,
    side_affs: Vec<(Option<Affinity>, Option<Affinity>)>,
    config: SpillConfig,
    tracker: SpillTracker,
    mode: JoinMode,
    null_left_results: Vec<Vec<Value>>,
}

impl SpillableHashJoin {
    #[allow(clippy::too_many_arguments, clippy::needless_pass_by_value)]
    pub(crate) fn new(
        join_type: JoinType,
        build_on_left: bool,
        left_col_count: usize,
        right_col_count: usize,
        hash_keys: Vec<HashJoinKey>,
        side_affs: Vec<(Option<Affinity>, Option<Affinity>)>,
        config: SpillConfig,
        tracker: SpillTracker,
    ) -> Self {
        let collations = hash_keys.iter().map(|hk| hk.collation).collect();
        Self {
            join_type,
            build_on_left,
            left_col_count,
            right_col_count,
            collations,
            side_affs,
            config,
            tracker,
            mode: JoinMode::InMemory {
                build_rows: Vec::new(),
                probe_rows: Vec::new(),
                build_mem_bytes: 0,
            },
            null_left_results: Vec::new(),
        }
    }

    pub(crate) fn push_build_row(
        &mut self,
        row: Vec<Value>,
        mut keys: Vec<Value>,
    ) -> Result<(), EngineError> {
        if self.normalize_keys_has_null(&mut keys, true) && !self.join_type.preserves_right() {
            return Ok(());
        }

        match &mut self.mode {
            JoinMode::InMemory {
                build_rows,
                probe_rows,
                build_mem_bytes,
            } => {
                let row_mem = estimate_pair_bytes(&keys, &row);
                let next_mem = build_mem_bytes.saturating_add(row_mem);
                if self.config.check_or_should_spill("HashJoin", next_mem)? {
                    let buffered_build = std::mem::take(build_rows);
                    let buffered_probe = std::mem::take(probe_rows);
                    let mut build_writers = empty_writers();
                    let mut probe_writers = empty_writers();
                    self.tracker.record_spill_unit();

                    for (b_keys, b_row) in buffered_build {
                        write_partitioned_pair(
                            &mut build_writers,
                            &b_keys,
                            &b_row,
                            &self.collations,
                            0,
                            "join-build-p",
                            &self.tracker,
                        )?;
                    }
                    for (p_keys, p_row) in buffered_probe {
                        write_partitioned_pair(
                            &mut probe_writers,
                            &p_keys,
                            &p_row,
                            &self.collations,
                            0,
                            "join-probe-p",
                            &self.tracker,
                        )?;
                    }
                    write_partitioned_pair(
                        &mut build_writers,
                        &keys,
                        &row,
                        &self.collations,
                        0,
                        "join-build-p",
                        &self.tracker,
                    )?;
                    self.mode = JoinMode::Spilled {
                        build_writers,
                        probe_writers,
                    };
                } else {
                    *build_mem_bytes = next_mem;
                    build_rows.push((keys, row));
                }
            }
            JoinMode::Spilled { build_writers, .. } => {
                write_partitioned_pair(
                    build_writers,
                    &keys,
                    &row,
                    &self.collations,
                    0,
                    "join-build-p",
                    &self.tracker,
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn push_probe_row(
        &mut self,
        row: Vec<Value>,
        mut keys: Vec<Value>,
    ) -> Result<(), EngineError> {
        if self.normalize_keys_has_null(&mut keys, false) {
            if self.is_left_join_on_probe() {
                self.null_left_results
                    .push(null_pad_right(row, self.right_col_count));
            }
            return Ok(());
        }

        match &mut self.mode {
            JoinMode::InMemory { probe_rows, .. } => {
                probe_rows.push((keys, row));
            }
            JoinMode::Spilled { probe_writers, .. } => {
                write_partitioned_pair(
                    probe_writers,
                    &keys,
                    &row,
                    &self.collations,
                    0,
                    "join-probe-p",
                    &self.tracker,
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn finish_with_residual<F>(
        self,
        mut residual_match: F,
    ) -> Result<Vec<Vec<Value>>, EngineError>
    where
        F: FnMut(&[Value]) -> Result<bool, EngineError>,
    {
        let mut out = self.null_left_results;
        let is_left_on_probe = self.join_type.preserves_left() && !self.build_on_left;
        let pad_left = self
            .join_type
            .preserves_right()
            .then_some(self.left_col_count);

        match self.mode {
            JoinMode::InMemory {
                build_rows,
                probe_rows,
                ..
            } => {
                let mut table = InMemoryHashTable::build(build_rows, &self.collations, 0);
                for (probe_keys, probe_row) in probe_rows {
                    let matched = table.probe_row(
                        &probe_keys,
                        &probe_row,
                        &self.collations,
                        0,
                        self.build_on_left,
                        &mut residual_match,
                        &mut out,
                    )?;
                    if !matched && is_left_on_probe {
                        out.push(null_pad_right(probe_row, self.right_col_count));
                    }
                }
                table.finish(pad_left, &mut out);
            }
            JoinMode::Spilled {
                build_writers,
                probe_writers,
            } => {
                let mut build_readers = finalize_writers(build_writers)?;
                let mut probe_readers = finalize_writers(probe_writers)?;
                let ctx = PartitionCtx {
                    is_left_on_probe,
                    pad_left,
                    build_on_left: self.build_on_left,
                    right_col_count: self.right_col_count,
                    collations: &self.collations,
                    config: &self.config,
                    tracker: &self.tracker,
                };

                for p in 0..NUM_PARTITIONS {
                    let br = build_readers[p].take();
                    let pr = probe_readers[p].take();
                    dispatch_partition(&ctx, br, pr, 0, 0, &mut residual_match, &mut out)?;
                }
            }
        }

        Ok(out)
    }

    fn normalize_keys_has_null(&self, keys: &mut [Value], is_build: bool) -> bool {
        for (idx, val) in keys.iter_mut().enumerate() {
            if let Some(&(left_aff, right_aff)) = self.side_affs.get(idx) {
                let aff = if (is_build && self.build_on_left) || (!is_build && !self.build_on_left)
                {
                    left_aff
                } else {
                    right_aff
                };
                let taken = std::mem::replace(val, Value::Null);
                *val = apply_optional_value_affinity(aff, taken);
            }
            if matches!(val, Value::Null) {
                return true;
            }
        }
        false
    }

    #[inline]
    const fn is_left_join_on_probe(&self) -> bool {
        self.join_type.preserves_left() && !self.build_on_left
    }
}

struct PartitionCtx<'a> {
    is_left_on_probe: bool,
    pad_left: Option<usize>,
    build_on_left: bool,
    right_col_count: usize,
    collations: &'a [Collation],
    config: &'a SpillConfig,
    tracker: &'a SpillTracker,
}

fn dispatch_partition<F>(
    ctx: &PartitionCtx<'_>,
    build_reader: Option<SpillReader>,
    probe_reader: Option<SpillReader>,
    depth: usize,
    seed: u64,
    residual_match: &mut F,
    out: &mut Vec<Vec<Value>>,
) -> Result<(), EngineError>
where
    F: FnMut(&[Value]) -> Result<bool, EngineError>,
{
    match (build_reader, probe_reader) {
        (None, None) => Ok(()),
        (Some(mut br), None) => {
            if let Some(width) = ctx.pad_left {
                while let Some((_, row)) = br.read_row_pair()? {
                    out.push(null_pad_left(row, width));
                }
            }
            Ok(())
        }
        (None, Some(mut pr)) => {
            if ctx.is_left_on_probe {
                while let Some((_, prow)) = pr.read_row_pair()? {
                    out.push(null_pad_right(prow, ctx.right_col_count));
                }
            }
            drop(pr);
            Ok(())
        }
        (Some(br), Some(pr)) => process_partition(ctx, br, pr, depth, seed, residual_match, out),
    }
}

fn process_partition<F>(
    ctx: &PartitionCtx<'_>,
    mut build_reader: SpillReader,
    mut probe_reader: SpillReader,
    depth: usize,
    seed: u64,
    residual_match: &mut F,
    out: &mut Vec<Vec<Value>>,
) -> Result<(), EngineError>
where
    F: FnMut(&[Value]) -> Result<bool, EngineError>,
{
    let work_mem = ctx.config.work_mem_bytes;
    let mut build_rows = Vec::new();
    let mut mem_bytes = 0usize;
    let mut overflowed = false;

    while let Some((keys, row)) = build_reader.read_row_pair()? {
        mem_bytes = mem_bytes.saturating_add(estimate_pair_bytes(&keys, &row));
        build_rows.push((keys, row));
        if work_mem > 0 && mem_bytes > work_mem {
            overflowed = true;
            break;
        }
    }

    if !overflowed {
        drop(build_reader);
        let mut table = InMemoryHashTable::build(build_rows, ctx.collations, seed);
        while let Some((probe_keys, probe_row)) = probe_reader.read_row_pair()? {
            let matched = table.probe_row(
                &probe_keys,
                &probe_row,
                ctx.collations,
                seed,
                ctx.build_on_left,
                residual_match,
                out,
            )?;
            if !matched && ctx.is_left_on_probe {
                out.push(null_pad_right(probe_row, ctx.right_col_count));
            }
        }
        table.finish(ctx.pad_left, out);
        drop(probe_reader);
        return Ok(());
    }

    if depth < MAX_RECURSION_DEPTH {
        let next_seed = seed.wrapping_add(1);
        let mut build_sub_writers = empty_writers();
        let mut probe_sub_writers = empty_writers();
        ctx.tracker.record_spill_unit();

        for (b_keys, b_row) in build_rows {
            write_partitioned_pair(
                &mut build_sub_writers,
                &b_keys,
                &b_row,
                ctx.collations,
                next_seed,
                "join-repart-b",
                ctx.tracker,
            )?;
        }
        while let Some((b_keys, b_row)) = build_reader.read_row_pair()? {
            write_partitioned_pair(
                &mut build_sub_writers,
                &b_keys,
                &b_row,
                ctx.collations,
                next_seed,
                "join-repart-b",
                ctx.tracker,
            )?;
        }
        drop(build_reader);

        while let Some((p_keys, p_row)) = probe_reader.read_row_pair()? {
            write_partitioned_pair(
                &mut probe_sub_writers,
                &p_keys,
                &p_row,
                ctx.collations,
                next_seed,
                "join-repart-p",
                ctx.tracker,
            )?;
        }
        drop(probe_reader);

        let mut build_sub_readers = finalize_writers(build_sub_writers)?;
        let mut probe_sub_readers = finalize_writers(probe_sub_writers)?;
        for p in 0..NUM_PARTITIONS {
            let br = build_sub_readers[p].take();
            let pr = probe_sub_readers[p].take();
            dispatch_partition(ctx, br, pr, depth + 1, next_seed, residual_match, out)?;
        }
        return Ok(());
    }

    // Max recursion depth reached (extreme duplicate-key skew):
    // Execute bounded block-nested-loop join over `work_mem_bytes`-sized build chunks.
    block_nested_loop_join(
        ctx,
        build_rows,
        build_reader,
        probe_reader,
        seed,
        residual_match,
        out,
    )
}

fn block_nested_loop_join<F>(
    ctx: &PartitionCtx<'_>,
    mut current_chunk: Vec<(Vec<Value>, Vec<Value>)>,
    mut build_reader: SpillReader,
    mut probe_reader: SpillReader,
    seed: u64,
    residual_match: &mut F,
    out: &mut Vec<Vec<Value>>,
) -> Result<(), EngineError>
where
    F: FnMut(&[Value]) -> Result<bool, EngineError>,
{
    let work_mem = ctx.config.work_mem_bytes;
    let mut next_build_row = build_reader.read_row_pair()?;
    let mut matched_bits: Vec<u64> = Vec::new();

    loop {
        let is_last_chunk = next_build_row.is_none();
        let mut table =
            InMemoryHashTable::build(std::mem::take(&mut current_chunk), ctx.collations, seed);
        let mut next_probe_writer = if is_last_chunk {
            None
        } else {
            Some(TempSpillFile::create("join-probe-bnl", ctx.tracker.clone())?.into_writer()?)
        };

        let mut probe_idx = 0usize;
        while let Some((probe_keys, probe_row)) = probe_reader.read_row_pair()? {
            let matched_here = table.probe_row(
                &probe_keys,
                &probe_row,
                ctx.collations,
                seed,
                ctx.build_on_left,
                residual_match,
                out,
            )?;

            if let Some(writer) = next_probe_writer.as_mut() {
                if ctx.is_left_on_probe && matched_here {
                    set_matched_bit(&mut matched_bits, probe_idx);
                }
                writer.write_row_pair(&probe_keys, &probe_row)?;
            } else if ctx.is_left_on_probe {
                let was_matched = matched_here || get_matched_bit(&matched_bits, probe_idx);
                if !was_matched {
                    out.push(null_pad_right(probe_row, ctx.right_col_count));
                }
            }
            probe_idx += 1;
        }
        table.finish(ctx.pad_left, out);
        drop(probe_reader);

        let Some(writer) = next_probe_writer else {
            drop(build_reader);
            break;
        };
        probe_reader = writer.finish_and_rewind()?;

        let mut chunk_bytes = 0usize;
        if let Some((k, r)) = next_build_row.take() {
            chunk_bytes = chunk_bytes.saturating_add(estimate_pair_bytes(&k, &r));
            current_chunk.push((k, r));
        }
        while chunk_bytes <= work_mem || work_mem == 0 {
            match build_reader.read_row_pair()? {
                Some((k, r)) => {
                    chunk_bytes = chunk_bytes.saturating_add(estimate_pair_bytes(&k, &r));
                    current_chunk.push((k, r));
                    if work_mem > 0 && chunk_bytes > work_mem {
                        break;
                    }
                }
                None => break,
            }
        }
        next_build_row = build_reader.read_row_pair()?;
    }

    Ok(())
}

#[inline]
fn set_matched_bit(bits: &mut Vec<u64>, idx: usize) {
    let word = idx / 64;
    if word >= bits.len() {
        bits.resize(word + 1, 0);
    }
    bits[word] |= 1u64 << (idx % 64);
}

#[inline]
fn get_matched_bit(bits: &[u64], idx: usize) -> bool {
    let word = idx / 64;
    bits.get(word)
        .is_some_and(|w| (*w & (1u64 << (idx % 64))) != 0)
}

#[inline]
fn keys_equal_collated(lhs: &[Value], rhs: &[Value], collations: &[Collation]) -> bool {
    lhs.iter().zip(rhs.iter()).enumerate().all(|(idx, (l, r))| {
        let col = collations.get(idx).copied().unwrap_or(Collation::Binary);
        l.as_ref().sqlite_cmp_collation(r.as_ref(), col) == std::cmp::Ordering::Equal
    })
}

#[inline]
fn estimate_pair_bytes(keys: &[Value], row: &[Value]) -> usize {
    estimate_row_bytes(keys)
        .saturating_add(estimate_row_bytes(row))
        .saturating_add(ENTRY_OVERHEAD_BYTES)
}

#[inline]
fn null_pad_left(row: Vec<Value>, width: usize) -> Vec<Value> {
    let mut result = vec![Value::Null; width];
    result.extend(row);
    result
}

fn null_pad_right(mut left_row: Vec<Value>, right_col_count: usize) -> Vec<Value> {
    left_row.resize(left_row.len() + right_col_count, Value::Null);
    left_row
}

fn empty_writers() -> Vec<Option<SpillWriter>> {
    (0..NUM_PARTITIONS).map(|_| None).collect()
}

fn finalize_writers(
    writers: Vec<Option<SpillWriter>>,
) -> Result<Vec<Option<SpillReader>>, EngineError> {
    let mut readers = Vec::with_capacity(writers.len());
    for opt_w in writers {
        readers.push(match opt_w {
            Some(w) => Some(w.finish_and_rewind()?),
            None => None,
        });
    }
    Ok(readers)
}

#[allow(clippy::cast_possible_truncation)]
fn write_partitioned_pair(
    writers: &mut [Option<SpillWriter>],
    keys: &[Value],
    row: &[Value],
    collations: &[Collation],
    seed: u64,
    tag: &str,
    tracker: &SpillTracker,
) -> Result<(), EngineError> {
    let part = (hash_sqlite_key(keys, collations, seed) as usize) % NUM_PARTITIONS;
    if writers[part].is_none() {
        writers[part] = Some(TempSpillFile::create(tag, tracker.clone())?.into_writer()?);
    }
    writers[part]
        .as_mut()
        .expect("writer initialized")
        .write_row_pair(keys, row)
}

#[cfg(test)]
#[allow(clippy::cast_possible_wrap)]
mod tests {
    use super::*;
    use crate::execution::spill::TempStore;
    use crate::sql::ast::{Expr, Literal};

    fn make_key(collation: Collation) -> HashJoinKey {
        HashJoinKey {
            left_expr: Expr::Literal(Literal::Null),
            right_expr: Expr::Literal(Literal::Null),
            left_affinity: None,
            right_affinity: None,
            collation,
        }
    }

    fn temp_spill_config(dir: std::path::PathBuf, work_mem_bytes: usize) -> SpillConfig {
        SpillConfig {
            work_mem_bytes,
            max_spill_bytes: None,
            temp_store: TempStore::File,
            is_memory_db: false,
            temp_dir: Some(dir),
        }
    }

    fn assert_dir_empty(dir: &std::path::Path) {
        let remaining: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        assert!(remaining.is_empty(), "leaked spill files: {remaining:?}");
    }

    #[test]
    fn in_memory_fast_path_creates_zero_files() {
        let cfg = SpillConfig::memory_only(1024 * 1024);
        let tracker = SpillTracker::new(&cfg);
        let mut join = SpillableHashJoin::new(
            JoinType::Inner,
            false,
            2,
            2,
            vec![make_key(Collation::Binary)],
            vec![(None, None)],
            cfg,
            tracker.clone(),
        );

        join.push_build_row(
            vec![Value::Integer(1), Value::Text("b1".to_owned())],
            vec![Value::Integer(1)],
        )
        .unwrap();
        join.push_build_row(
            vec![Value::Integer(2), Value::Text("b2".to_owned())],
            vec![Value::Integer(2)],
        )
        .unwrap();
        join.push_probe_row(
            vec![Value::Integer(1), Value::Text("p1".to_owned())],
            vec![Value::Integer(1)],
        )
        .unwrap();
        join.push_probe_row(
            vec![Value::Integer(3), Value::Text("p3".to_owned())],
            vec![Value::Integer(3)],
        )
        .unwrap();

        let rows = join.finish_with_residual(|_| Ok(true)).unwrap();
        assert_eq!(tracker.stats().files_created, 0);
        assert_eq!(
            rows,
            vec![vec![
                Value::Integer(1),
                Value::Text("p1".to_owned()),
                Value::Integer(1),
                Value::Text("b1".to_owned()),
            ]]
        );
    }

    #[test]
    fn memory_limit_exceeded_when_spill_disallowed() {
        let cfg = SpillConfig::memory_only(64);
        let tracker = SpillTracker::new(&cfg);
        let mut join = SpillableHashJoin::new(
            JoinType::Inner,
            false,
            2,
            2,
            vec![make_key(Collation::Binary)],
            vec![(None, None)],
            cfg,
            tracker,
        );

        let err = join
            .push_build_row(
                vec![
                    Value::Integer(1),
                    Value::Text("exceeds-64-bytes-budget".to_owned()),
                ],
                vec![Value::Integer(1)],
            )
            .unwrap_err();
        assert!(matches!(
            err,
            EngineError::MemoryLimitExceeded {
                operator: "HashJoin",
                limit_bytes: 64
            }
        ));
    }

    #[test]
    fn grace_spill_inner_and_left_joins() {
        let dir =
            std::env::temp_dir().join(format!("sqlite_rs_hash_join_spill_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        for join_type in [JoinType::Inner, JoinType::Left] {
            let cfg = temp_spill_config(dir.clone(), 8 * 1024);
            let tracker = SpillTracker::new(&cfg);
            let mut join = SpillableHashJoin::new(
                join_type,
                false,
                2,
                2,
                vec![make_key(Collation::Binary)],
                vec![(None, None)],
                cfg,
                tracker.clone(),
            );

            // Push enough build rows (~300 bytes each) to exceed 8 KiB and trigger Grace spill.
            let payload = "x".repeat(256);
            for i in 0..80_i64 {
                join.push_build_row(
                    vec![Value::Integer(i), Value::Text(format!("b{i}_{payload}"))],
                    vec![Value::Integer(i)],
                )
                .unwrap();
            }
            for i in 0..100_i64 {
                join.push_probe_row(
                    vec![Value::Integer(i), Value::Text(format!("p{i}"))],
                    vec![Value::Integer(i)],
                )
                .unwrap();
            }

            let mut rows = join.finish_with_residual(|_| Ok(true)).unwrap();
            assert!(
                tracker.stats().files_created > 0,
                "expected Grace spill to create temp files"
            );
            rows.sort_by_key(|r| match r[0] {
                Value::Integer(v) => v,
                _ => -1,
            });

            if join_type == JoinType::Inner {
                assert_eq!(rows.len(), 80);
                for (i, r) in rows.iter().enumerate() {
                    assert_eq!(r[0], Value::Integer(i as i64));
                    assert_eq!(r[2], Value::Integer(i as i64));
                }
            } else {
                assert_eq!(rows.len(), 100);
                for (i, r) in rows.iter().enumerate() {
                    assert_eq!(r[0], Value::Integer(i as i64));
                    if i < 80 {
                        assert_eq!(r[2], Value::Integer(i as i64));
                    } else {
                        assert_eq!(r[2], Value::Null);
                        assert_eq!(r[3], Value::Null);
                    }
                }
            }
            assert_dir_empty(&dir);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn numeric_equivalence_and_collation_matching() {
        let cfg = SpillConfig::memory_only(1024 * 1024);
        let tracker = SpillTracker::new(&cfg);
        let mut join = SpillableHashJoin::new(
            JoinType::Inner,
            false,
            2,
            2,
            vec![make_key(Collation::Binary), make_key(Collation::NoCase)],
            vec![(None, None), (None, None)],
            cfg,
            tracker,
        );

        join.push_build_row(
            vec![Value::Real(1.0), Value::Text("AbC".to_owned())],
            vec![Value::Real(1.0), Value::Text("AbC".to_owned())],
        )
        .unwrap();
        join.push_probe_row(
            vec![Value::Integer(1), Value::Text("aBc".to_owned())],
            vec![Value::Integer(1), Value::Text("aBc".to_owned())],
        )
        .unwrap();

        let rows = join.finish_with_residual(|_| Ok(true)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Integer(1));
        assert_eq!(rows[0][2], Value::Real(1.0));
    }

    #[test]
    fn null_keys_in_inner_vs_left_joins() {
        for join_type in [JoinType::Inner, JoinType::Left] {
            let cfg = SpillConfig::memory_only(1024 * 1024);
            let tracker = SpillTracker::new(&cfg);
            let mut join = SpillableHashJoin::new(
                join_type,
                false,
                1,
                1,
                vec![make_key(Collation::Binary)],
                vec![(None, None)],
                cfg,
                tracker,
            );

            join.push_build_row(vec![Value::Null], vec![Value::Null])
                .unwrap();
            join.push_build_row(vec![Value::Integer(1)], vec![Value::Integer(1)])
                .unwrap();

            join.push_probe_row(vec![Value::Null], vec![Value::Null])
                .unwrap();
            join.push_probe_row(vec![Value::Integer(1)], vec![Value::Integer(1)])
                .unwrap();

            let rows = join.finish_with_residual(|_| Ok(true)).unwrap();
            if join_type == JoinType::Inner {
                assert_eq!(rows, vec![vec![Value::Integer(1), Value::Integer(1)]]);
            } else {
                assert_eq!(
                    rows,
                    vec![
                        vec![Value::Null, Value::Null],
                        vec![Value::Integer(1), Value::Integer(1)],
                    ]
                );
            }
        }
    }

    #[test]
    fn residual_predicate_filtering_in_left_join_emits_null_padded_row() {
        let cfg = SpillConfig::memory_only(1024 * 1024);
        let tracker = SpillTracker::new(&cfg);
        let mut join = SpillableHashJoin::new(
            JoinType::Left,
            false,
            2,
            2,
            vec![make_key(Collation::Binary)],
            vec![(None, None)],
            cfg,
            tracker,
        );

        // Key matches (1 == 1), but residual checks left_val > right_val.
        join.push_build_row(
            vec![Value::Integer(1), Value::Integer(100)],
            vec![Value::Integer(1)],
        )
        .unwrap();
        join.push_probe_row(
            vec![Value::Integer(1), Value::Integer(50)],
            vec![Value::Integer(1)],
        )
        .unwrap();
        join.push_probe_row(
            vec![Value::Integer(1), Value::Integer(200)],
            vec![Value::Integer(1)],
        )
        .unwrap();

        let rows = join
            .finish_with_residual(|combined| {
                let lval = match combined[1] {
                    Value::Integer(v) => v,
                    _ => 0,
                };
                let rval = match combined[3] {
                    Value::Integer(v) => v,
                    _ => 0,
                };
                Ok(lval > rval)
            })
            .unwrap();

        assert_eq!(
            rows,
            vec![
                vec![
                    Value::Integer(1),
                    Value::Integer(50),
                    Value::Null,
                    Value::Null,
                ],
                vec![
                    Value::Integer(1),
                    Value::Integer(200),
                    Value::Integer(1),
                    Value::Integer(100),
                ],
            ]
        );
    }

    #[test]
    fn extreme_key_skew_triggers_bounded_bnl_with_residual_left_join_and_zero_leaks() {
        let dir =
            std::env::temp_dir().join(format!("sqlite_rs_hash_join_skew_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = temp_spill_config(dir.clone(), 8 * 1024);
        let tracker = SpillTracker::new(&cfg);
        let mut join = SpillableHashJoin::new(
            JoinType::Left,
            false,
            2,
            2,
            vec![make_key(Collation::Binary)],
            vec![(None, None)],
            cfg,
            tracker.clone(),
        );

        // All build rows share the exact same join key `7`, forcing max-depth recursion
        // and multi-chunk block-nested-loop fallback.
        let payload = "s".repeat(256);
        for b_id in 0..80_i64 {
            join.push_build_row(
                vec![Value::Integer(b_id), Value::Text(payload.clone())],
                vec![Value::Integer(7)],
            )
            .unwrap();
        }

        // Probe row 0: matches build row 75 (in a later BNL chunk!) via residual.
        // Probe row 1: matches NO build row via residual -> must emit NULL-padded once.
        join.push_probe_row(
            vec![
                Value::Integer(75),
                Value::Text("match-later-chunk".to_owned()),
            ],
            vec![Value::Integer(7)],
        )
        .unwrap();
        join.push_probe_row(
            vec![Value::Integer(999), Value::Text("unmatched".to_owned())],
            vec![Value::Integer(7)],
        )
        .unwrap();

        let rows = join
            .finish_with_residual(|combined| Ok(combined[0] == combined[2]))
            .unwrap();

        assert!(tracker.stats().files_created > 0);
        assert_eq!(rows.len(), 2);
        assert!(rows.contains(&vec![
            Value::Integer(75),
            Value::Text("match-later-chunk".to_owned()),
            Value::Integer(75),
            Value::Text(payload),
        ]));
        assert!(rows.contains(&vec![
            Value::Integer(999),
            Value::Text("unmatched".to_owned()),
            Value::Null,
            Value::Null,
        ]));
        assert_dir_empty(&dir);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
