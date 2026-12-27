//! Grouping, SQLite aggregate accumulators, `HAVING` evaluation, and `DISTINCT`.

use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::rc::Rc;

use sqlite_types::{Collation, Value, ValueRef};

use crate::execution::expression::{
    AggregateBinding, BorrowedRowAccess, EvalVal, Numeric, SubqueryEnv, eval_bound_expr_ref,
    eval_bound_expr_with_sq, int_to_f64, is_truthy, is_truthy_ref, resolve_bound_column_index,
    value_ref_to_numeric, value_to_text_cow,
};
use crate::execution::{EngineError, ExecutionStats, QueryResult};
use crate::planner::ProjectedColumn;
use crate::planner::plan::is_aggregate_function_name;
use crate::schema::BoundColumn;
use crate::schema::table::real_to_exact_i64;
use crate::sql::{Expr, NullsOrder, OrderByItem, SortDirection};

#[derive(Clone)]
pub(crate) struct SqliteGroupKey(pub(crate) Vec<Value>);

impl PartialEq for SqliteGroupKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for SqliteGroupKey {}

impl PartialOrd for SqliteGroupKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SqliteGroupKey {
    fn cmp(&self, other: &Self) -> Ordering {
        for (a, b) in self.0.iter().zip(&other.0) {
            let cmp = a.sqlite_cmp(b);
            if cmp != Ordering::Equal {
                return cmp;
            }
        }
        self.0.len().cmp(&other.0.len())
    }
}

#[derive(Clone)]
enum GroupKey {
    Single(Value),
    Multi(Vec<Value>),
}

impl GroupKey {
    fn as_slice(&self) -> &[Value] {
        match self {
            Self::Single(v) => std::slice::from_ref(v),
            Self::Multi(vs) => vs.as_slice(),
        }
    }

    fn matches_refs(&self, refs: &[EvalVal<'_>], colls: &[Collation]) -> bool {
        let a_slice = self.as_slice();
        if a_slice.len() != refs.len() {
            return false;
        }
        a_slice
            .iter()
            .zip(refs)
            .zip(colls)
            .all(|((owned, candidate), coll)| {
                owned
                    .as_ref()
                    .sqlite_cmp_collation(candidate.as_ref(), *coll)
                    == Ordering::Equal
            })
    }

    fn from_refs(refs: Vec<EvalVal<'_>>, owned_allocs: &mut u64) -> Self {
        if refs.len() == 1 {
            let v = refs
                .into_iter()
                .next()
                .expect("single group key")
                .into_owned_counted(owned_allocs);
            Self::Single(v)
        } else {
            let vals = refs
                .into_iter()
                .map(|r| r.into_owned_counted(owned_allocs))
                .collect();
            Self::Multi(vals)
        }
    }
}

fn hash_value_ref(val: ValueRef<'_>, hasher: &mut impl Hasher) {
    match val {
        ValueRef::Null => 0_u8.hash(hasher),
        ValueRef::Integer(i) => {
            1_u8.hash(hasher);
            i.hash(hasher);
        }
        ValueRef::Real(f) => {
            if !f.is_nan()
                && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&f)
                && let Some(i) = real_to_exact_i64(f)
            {
                1_u8.hash(hasher);
                i.hash(hasher);
            } else if f.is_nan() {
                2_u8.hash(hasher);
                0_u64.hash(hasher);
            } else {
                2_u8.hash(hasher);
                f.to_bits().hash(hasher);
            }
        }
        ValueRef::Text(s) => {
            3_u8.hash(hasher);
            s.as_bytes().hash(hasher);
        }
        ValueRef::Blob(b) => {
            4_u8.hash(hasher);
            b.hash(hasher);
        }
    }
}

fn hashable(val: ValueRef<'_>, coll: Collation) -> ValueRef<'_> {
    if matches!(val, ValueRef::Text(_)) && coll != Collation::Binary {
        ValueRef::Null
    } else {
        val
    }
}
fn hash_key_refs(refs: &[EvalVal<'_>], colls: &[Collation]) -> u64 {
    let mut hasher = DefaultHasher::new();
    for (r, coll) in refs.iter().zip(colls) {
        hash_value_ref(hashable(r.as_ref(), *coll), &mut hasher);
    }
    hasher.finish()
}

#[derive(Clone, Copy)]
enum ArgSource {
    Wildcard,
    Column(usize),
    General,
}

pub(crate) enum Accumulator {
    Custom(Box<dyn crate::AggregateFunction>, Option<DistinctSet>),
    CountAll(u64),
    CountExpr {
        count: u64,
        distinct_seen: Option<DistinctSet>,
    },
    SumOrAvg {
        is_avg: bool,
        is_total: bool,
        has_value: bool,
        int_sum: i128,
        int_overflowed: bool,
        float_sum: f64,
        float_err: f64,
        float_mode: bool,
        count: u64,
        distinct_seen: Option<DistinctSet>,
    },
    MinMax {
        collation: Collation,
        is_max: bool,
        best: Option<Value>,
    },
    Json {
        object: bool,
        buf: String,
        distinct_seen: Option<DistinctSet>,
    },
    GroupConcat {
        buf: Option<String>,
        distinct_seen: Option<DistinctSet>,
    },
}

#[derive(Default)]
pub(crate) struct DistinctSet {
    collation: Collation,
    values: Vec<Value>,
    buckets: HashMap<u64, Vec<usize>>,
}

impl Accumulator {
    fn from_expr(expr: &Expr) -> Result<Self, EngineError> {
        let Expr::Function {
            name,
            wildcard,
            distinct,
            ..
        } = expr
        else {
            return Err(EngineError::Execution(format!(
                "expected aggregate function, found {expr:?}"
            )));
        };
        if let Expr::Function { args, .. } = expr
            && let Some((crate::udf::Function::Aggregate(factory), _)) =
                crate::udf::lookup(name, args.len())
        {
            let state = factory();
            super::check_operator_memory(
                "custom aggregate",
                std::mem::size_of_val(&*state).saturating_add(64),
            )?;
            return Ok(Self::Custom(state, distinct.then(DistinctSet::default)));
        }
        Self::from_parts(name, *wildcard, *distinct)
    }

    pub(crate) fn from_parts(
        name: &str,
        wildcard: bool,
        distinct: bool,
    ) -> Result<Self, EngineError> {
        let distinct_seen = if distinct {
            Some(DistinctSet::default())
        } else {
            None
        };
        match name.to_ascii_uppercase().as_str() {
            "COUNT" if wildcard => Ok(Self::CountAll(0)),
            "COUNT" => Ok(Self::CountExpr {
                count: 0,
                distinct_seen,
            }),
            "SUM" => Ok(Self::SumOrAvg {
                is_avg: false,
                is_total: false,
                has_value: false,
                int_sum: 0,
                int_overflowed: false,
                float_sum: 0.0,
                float_err: 0.0,
                float_mode: false,
                count: 0,
                distinct_seen,
            }),
            "TOTAL" => Ok(Self::SumOrAvg {
                is_avg: false,
                is_total: true,
                has_value: false,
                int_sum: 0,
                int_overflowed: false,
                float_sum: 0.0,
                float_err: 0.0,
                float_mode: true,
                count: 0,
                distinct_seen,
            }),
            "AVG" => Ok(Self::SumOrAvg {
                is_avg: true,
                is_total: false,
                has_value: false,
                int_sum: 0,
                int_overflowed: false,
                float_sum: 0.0,
                float_err: 0.0,
                float_mode: false,
                count: 0,
                distinct_seen,
            }),
            "MIN" => Ok(Self::MinMax {
                collation: Collation::Binary,
                is_max: false,
                best: None,
            }),
            "MAX" => Ok(Self::MinMax {
                collation: Collation::Binary,
                is_max: true,
                best: None,
            }),
            "JSON_GROUP_ARRAY" | "JSON_GROUP_OBJECT" => Ok(Self::Json {
                object: name.eq_ignore_ascii_case("JSON_GROUP_OBJECT"),
                buf: String::new(),
                distinct_seen,
            }),
            "GROUP_CONCAT" => Ok(Self::GroupConcat {
                buf: None,
                distinct_seen,
            }),
            other => Err(EngineError::Execution(format!(
                "unsupported aggregate function: {other}"
            ))),
        }
    }

    fn step_fast<'r, R: BorrowedRowAccess<'r>>(
        &mut self,
        expr: &'r Expr,
        arg_source: ArgSource,
        row_columns: &[BoundColumn],
        row: &R,
        params: &'r [Value],
        owned_allocs: &mut u64,
    ) -> Result<(), EngineError> {
        self.step_fast_tracked(expr, arg_source, row_columns, row, params, owned_allocs)
            .map(|_| ())
    }

    #[allow(clippy::too_many_lines)]
    fn step_fast_tracked<'r, R: BorrowedRowAccess<'r>>(
        &mut self,
        expr: &'r Expr,
        arg_source: ArgSource,
        row_columns: &[BoundColumn],
        row: &R,
        params: &'r [Value],
        owned_allocs: &mut u64,
    ) -> Result<bool, EngineError> {
        if let Expr::Function {
            filter: Some(pred), ..
        } = expr
        {
            let cond = eval_bound_expr_ref(pred, row_columns, row, &[], &[], params)?;
            if !is_truthy_ref(cond.as_ref()) {
                return Ok(false);
            }
        }
        if let Self::Custom(state, seen) = self
            && let Expr::Function { args, .. } = expr
        {
            let values = args
                .iter()
                .map(|arg| eval_bound_expr_ref(arg, row_columns, row, &[], &[], params))
                .collect::<Result<Vec<_>, _>>()?;
            let refs = values.iter().map(EvalVal::as_ref).collect::<Vec<_>>();
            if let Some(val) = refs.first()
                && is_seen_distinct(seen.as_mut(), *val, owned_allocs)
            {
                return Ok(false);
            }
            state.step(&refs)?;
            super::check_operator_memory(
                "custom aggregate",
                std::mem::size_of_val(&**state)
                    .saturating_add(state.heap_bytes())
                    .saturating_add(64),
            )?;
            return Ok(false);
        }
        if let Self::CountAll(n) = self {
            *n = n.saturating_add(1);
            return Ok(false);
        }
        if let Self::Json {
            object,
            buf,
            distinct_seen,
        } = self
        {
            let Expr::Function { args, .. } = expr else {
                unreachable!()
            };
            let key = if *object {
                let key = eval_bound_expr_ref(&args[0], row_columns, row, &[], &[], params)?;
                if matches!(key.as_ref(), ValueRef::Null) {
                    return Ok(false);
                }
                Some(super::json::quoted(&value_to_text_cow(key.as_ref())))
            } else {
                None
            };
            let val = eval_bound_expr_ref(
                &args[usize::from(*object)],
                row_columns,
                row,
                &[],
                &[],
                params,
            )?;
            if is_seen_distinct(distinct_seen.as_mut(), val.as_ref(), owned_allocs) {
                return Ok(false);
            }
            if !buf.is_empty() {
                buf.push(',');
            }
            if let Some(k) = key {
                buf.push_str(&k);
                buf.push(':');
            }
            buf.push_str(&super::json::argument(&val)?);
            return Ok(false);
        }
        if let Self::GroupConcat { buf, distinct_seen } = self {
            let Expr::Function { args, .. } = expr else {
                return Ok(false);
            };
            let val = eval_bound_expr_ref(&args[0], row_columns, row, &[], &[], params)?;
            if matches!(val.as_ref(), ValueRef::Null) {
                return Ok(false);
            }
            if is_seen_distinct(distinct_seen.as_mut(), val.as_ref(), owned_allocs) {
                return Ok(false);
            }
            let item_text = value_to_text_cow(val.as_ref());
            if let Some(existing) = buf {
                if args.len() == 2 {
                    let sep_v = eval_bound_expr_ref(&args[1], row_columns, row, &[], &[], params)?;
                    if !matches!(sep_v.as_ref(), ValueRef::Null) {
                        existing.push_str(&value_to_text_cow(sep_v.as_ref()));
                    }
                } else {
                    existing.push(',');
                }
                existing.push_str(&item_text);
            } else {
                *buf = Some(item_text.into_owned());
            }
            return Ok(false);
        }
        match arg_source {
            ArgSource::Wildcard => Ok(false),
            ArgSource::Column(col_idx) => {
                let val = row.col_ref(col_idx)?;
                Ok(self.step_borrowed_tracked(val, owned_allocs))
            }
            ArgSource::General => {
                let Expr::Function { args, .. } = expr else {
                    return Ok(false);
                };
                let val = eval_bound_expr_ref(&args[0], row_columns, row, &[], &[], params)?;
                Ok(self.step_borrowed_tracked(val.as_ref(), owned_allocs))
            }
        }
    }

    pub(crate) fn step_count_all(&mut self) {
        if let Self::CountAll(n) = self {
            *n = n.saturating_add(1);
        }
    }

    pub(crate) fn step_group_concat(
        &mut self,
        val: ValueRef<'_>,
        sep: Option<ValueRef<'_>>,
        owned_allocs: &mut u64,
    ) {
        if let Self::GroupConcat { buf, distinct_seen } = self {
            if matches!(val, ValueRef::Null) {
                return;
            }
            if is_seen_distinct(distinct_seen.as_mut(), val, owned_allocs) {
                return;
            }
            let item_text = value_to_text_cow(val);
            if let Some(existing) = buf {
                if let Some(sep_v) = sep {
                    if !matches!(sep_v, ValueRef::Null) {
                        existing.push_str(&value_to_text_cow(sep_v));
                    }
                } else {
                    existing.push(',');
                }
                existing.push_str(&item_text);
            } else {
                *buf = Some(item_text.into_owned());
            }
        }
    }

    pub(crate) fn step_borrowed(&mut self, val: ValueRef<'_>, owned_allocs: &mut u64) {
        let _ = self.step_borrowed_tracked(val, owned_allocs);
    }

    #[allow(clippy::too_many_lines)]
    fn step_borrowed_tracked(&mut self, val: ValueRef<'_>, owned_allocs: &mut u64) -> bool {
        if matches!(val, ValueRef::Null) {
            return false;
        }

        match self {
            Self::Custom(..) | Self::CountAll(_) => unreachable!("handled above"),
            Self::CountExpr {
                count,
                distinct_seen,
            } => {
                if !is_seen_distinct(distinct_seen.as_mut(), val, owned_allocs) {
                    *count = count.saturating_add(1);
                }
                false
            }
            Self::SumOrAvg {
                has_value,
                int_sum,
                int_overflowed,
                float_sum,
                float_err,
                float_mode,
                count,
                distinct_seen,
                ..
            } => {
                if is_seen_distinct(distinct_seen.as_mut(), val, owned_allocs) {
                    return false;
                }
                *has_value = true;
                *count = count.saturating_add(1);
                let agg_num = match val {
                    ValueRef::Text(s) => {
                        let trimmed = s.trim();
                        if let Ok(i) = trimmed.parse::<i64>() {
                            Numeric::Int(i)
                        } else if let Some((f, _)) =
                            super::expression::parse_prefix_f64(s.trim_start())
                        {
                            Numeric::Float(f)
                        } else {
                            Numeric::Float(0.0)
                        }
                    }
                    ValueRef::Blob(b) => {
                        let f = std::str::from_utf8(b)
                            .ok()
                            .and_then(|s| super::expression::parse_prefix_f64(s.trim_start()))
                            .map_or(0.0, |(f, _)| f);
                        Numeric::Float(f)
                    }
                    _ => value_ref_to_numeric(val),
                };
                match agg_num {
                    Numeric::Int(i) => {
                        if let Some(next) = int_sum.checked_add(i128::from(i)) {
                            *int_sum = next;
                        } else {
                            #[allow(clippy::cast_precision_loss)]
                            let int_sum_f64 = *int_sum as f64;
                            neumaier_add(float_sum, float_err, int_sum_f64);
                            neumaier_add(float_sum, float_err, int_to_f64(i));
                            *int_sum = 0;
                        }
                        if i64::try_from(*int_sum).is_err() {
                            *int_overflowed = true;
                        }
                    }
                    Numeric::Float(f) => {
                        *float_mode = true;
                        neumaier_add(float_sum, float_err, f);
                    }
                }
                false
            }
            Self::MinMax {
                is_max,
                best,
                collation,
            } => match best {
                None => {
                    if matches!(val, ValueRef::Text(_) | ValueRef::Blob(_)) {
                        *owned_allocs = owned_allocs.saturating_add(1);
                    }
                    *best = Some(val.to_owned());
                    true
                }
                Some(curr) => {
                    let cmp = val.sqlite_cmp_collation(curr.as_ref(), *collation);
                    let replace = if *is_max {
                        cmp == Ordering::Greater
                    } else {
                        cmp == Ordering::Less
                    };
                    if replace {
                        if matches!(val, ValueRef::Text(_) | ValueRef::Blob(_)) {
                            *owned_allocs = owned_allocs.saturating_add(1);
                        }
                        *curr = val.to_owned();
                    }
                    replace
                }
            },
            Self::Json { .. } | Self::GroupConcat { .. } => unreachable!("handled in step_fast"),
        }
    }

    pub(crate) fn finalize(self) -> Result<Value, EngineError> {
        match self {
            Self::Custom(state, _) => state.finalize(),
            Self::CountAll(n) | Self::CountExpr { count: n, .. } => {
                Ok(Value::Integer(i64::try_from(n).unwrap_or(i64::MAX)))
            }
            Self::SumOrAvg {
                is_avg,
                is_total,
                has_value,
                int_sum,
                int_overflowed,
                float_sum,
                float_err,
                float_mode,
                count,
                ..
            } => {
                #[allow(clippy::cast_precision_loss)]
                let int_f64 = int_sum as f64;
                let effective_float_sum = if float_mode {
                    let mut s = float_sum;
                    let mut e = float_err;
                    neumaier_add(&mut s, &mut e, int_f64);
                    s + e
                } else {
                    int_f64
                };
                if is_total {
                    return Ok(Value::Real(if has_value {
                        effective_float_sum
                    } else {
                        0.0
                    }));
                }
                if !has_value {
                    return Ok(Value::Null);
                }
                if is_avg {
                    #[allow(clippy::cast_precision_loss)]
                    let denom = count as f64;
                    Ok(Value::Real(effective_float_sum / denom))
                } else if float_mode {
                    Ok(Value::Real(effective_float_sum))
                } else if int_overflowed {
                    Err(EngineError::Execution("integer overflow".to_owned()))
                } else {
                    Ok(Value::Integer(i64::try_from(int_sum).map_err(|_| {
                        EngineError::Execution("integer overflow".to_owned())
                    })?))
                }
            }
            Self::MinMax { best, .. } => Ok(best.unwrap_or(Value::Null)),
            Self::Json { object, buf, .. } => Ok(Value::Text(if object {
                format!("{{{buf}}}")
            } else {
                format!("[{buf}]")
            })),
            Self::GroupConcat { buf, .. } => Ok(buf.map_or(Value::Null, Value::Text)),
        }
    }
}

fn neumaier_add(sum: &mut f64, err: &mut f64, x: f64) {
    let t = *sum + x;
    if sum.abs() >= x.abs() {
        *err += (*sum - t) + x;
    } else {
        *err += (x - t) + *sum;
    }
    *sum = t;
}

fn is_seen_distinct(
    seen: Option<&mut DistinctSet>,
    val: ValueRef<'_>,
    owned_allocs: &mut u64,
) -> bool {
    let Some(set) = seen else {
        return false;
    };
    let mut hasher = DefaultHasher::new();
    hash_value_ref(hashable(val, set.collation), &mut hasher);
    let hash = hasher.finish();
    if let Some(indices) = set.buckets.get(&hash)
        && indices.iter().any(|&idx| {
            set.values[idx]
                .as_ref()
                .sqlite_cmp_collation(val, set.collation)
                == Ordering::Equal
        })
    {
        return true;
    }
    if matches!(val, ValueRef::Text(_) | ValueRef::Blob(_)) {
        *owned_allocs = owned_allocs.saturating_add(1);
    }
    let idx = set.values.len();
    set.values.push(val.to_owned());
    set.buckets.entry(hash).or_default().push(idx);
    false
}

struct GroupBucket {
    key: GroupKey,
    hash: u64,
    sample_row: Vec<Value>,
    accumulators: Vec<Accumulator>,
}

struct BorrowedGroupTable {
    slots: Vec<Option<usize>>,
}

impl BorrowedGroupTable {
    const fn new() -> Self {
        Self { slots: Vec::new() }
    }

    fn grow(&mut self, buckets: &[GroupBucket]) {
        let next_cap = if self.slots.is_empty() {
            32
        } else {
            self.slots.len() * 2
        };
        let mut new_slots = vec![None; next_cap];
        let mask = next_cap - 1;
        for (idx, bucket) in buckets.iter().enumerate() {
            let mut pos = usize::try_from(bucket.hash).unwrap_or(0) & mask;
            while new_slots[pos].is_some() {
                pos = (pos + 1) & mask;
            }
            new_slots[pos] = Some(idx);
        }
        self.slots = new_slots;
    }

    fn find(
        &self,
        buckets: &[GroupBucket],
        hash: u64,
        refs: &[EvalVal<'_>],
        colls: &[Collation],
    ) -> Option<usize> {
        if self.slots.is_empty() {
            return None;
        }
        let mask = self.slots.len() - 1;
        let mut pos = usize::try_from(hash).unwrap_or(0) & mask;
        while let Some(bucket_idx) = self.slots[pos] {
            let bucket = &buckets[bucket_idx];
            if bucket.hash == hash && bucket.key.matches_refs(refs, colls) {
                return Some(bucket_idx);
            }
            pos = (pos + 1) & mask;
        }
        None
    }

    fn insert(&mut self, buckets: &[GroupBucket], bucket_idx: usize) {
        if (buckets.len() + 1) * 4 >= self.slots.len() * 3 {
            self.grow(buckets);
            return;
        }
        let mask = self.slots.len() - 1;
        let mut pos = usize::try_from(buckets[bucket_idx].hash).unwrap_or(0) & mask;
        while self.slots[pos].is_some() {
            pos = (pos + 1) & mask;
        }
        self.slots[pos] = Some(bucket_idx);
    }
}

fn resolve_expr_col(
    expr: &Expr,
    row_columns: &[BoundColumn],
) -> Result<Option<usize>, EngineError> {
    match expr {
        Expr::Column { table, name } => Ok(Some(resolve_bound_column_index(
            table.as_deref(),
            name,
            row_columns,
        )?)),
        _ => Ok(None),
    }
}

fn resolve_agg_sources(
    aggregates: &[Expr],
    row_columns: &[BoundColumn],
) -> Result<Vec<ArgSource>, EngineError> {
    let mut sources = Vec::with_capacity(aggregates.len());
    for expr in aggregates {
        if let Expr::Function {
            name,
            wildcard: false,
            args,
            filter: None,
            ..
        } = expr
        {
            if crate::udf::lookup(name, args.len()).is_some()
                || name.eq_ignore_ascii_case("GROUP_CONCAT")
                || name.eq_ignore_ascii_case("JSON_GROUP_OBJECT")
                || name.eq_ignore_ascii_case("JSON_GROUP_ARRAY")
            {
                sources.push(ArgSource::General);
            } else if let Some(idx) = resolve_expr_col(&args[0], row_columns)? {
                sources.push(ArgSource::Column(idx));
            } else {
                sources.push(ArgSource::General);
            }
        } else if matches!(
            expr,
            Expr::Function {
                wildcard: true,
                filter: None,
                ..
            }
        ) {
            sources.push(ArgSource::Wildcard);
        } else {
            sources.push(ArgSource::General);
        }
    }
    Ok(sources)
}

fn collect_non_agg_cols(
    expr: &Expr,
    row_columns: &[BoundColumn],
    aliases: &[&str],
    needed: &mut [bool],
) -> Result<(), EngineError> {
    match expr {
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Raise(_) => Ok(()),
        Expr::Function { name, args, .. } => {
            if !is_aggregate_function_name(name, args.len()) {
                for arg in args {
                    collect_non_agg_cols(arg, row_columns, aliases, needed)?;
                }
            }
            Ok(())
        }
        Expr::Column { table, name } => {
            if table.is_none() && aliases.iter().any(|a| a.eq_ignore_ascii_case(name)) {
                return Ok(());
            }
            let idx = resolve_bound_column_index(table.as_deref(), name, row_columns)?;
            if let Some(slot) = needed.get_mut(idx) {
                *slot = true;
            }
            Ok(())
        }
        Expr::Unary { expr, .. } | Expr::Collate { expr, .. } | Expr::Cast { expr, .. } => {
            collect_non_agg_cols(expr, row_columns, aliases, needed)
        }
        Expr::Binary { left, right, .. } => {
            collect_non_agg_cols(left, row_columns, aliases, needed)?;
            collect_non_agg_cols(right, row_columns, aliases, needed)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_non_agg_cols(expr, row_columns, aliases, needed)?;
            collect_non_agg_cols(low, row_columns, aliases, needed)?;
            collect_non_agg_cols(high, row_columns, aliases, needed)
        }
        Expr::InList { expr, list, .. } => {
            collect_non_agg_cols(expr, row_columns, aliases, needed)?;
            for item in list {
                collect_non_agg_cols(item, row_columns, aliases, needed)?;
            }
            Ok(())
        }
        Expr::InSubquery { expr, .. } => {
            collect_non_agg_cols(expr, row_columns, aliases, needed)?;
            needed.fill(true);
            Ok(())
        }
        Expr::Exists { .. } | Expr::ScalarSubquery(_) | Expr::Window(_) => {
            needed.fill(true);
            Ok(())
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op) = operand {
                collect_non_agg_cols(op, row_columns, aliases, needed)?;
            }
            for (w, t) in when_clauses {
                collect_non_agg_cols(w, row_columns, aliases, needed)?;
                collect_non_agg_cols(t, row_columns, aliases, needed)?;
            }
            if let Some(el) = else_clause {
                collect_non_agg_cols(el, row_columns, aliases, needed)?;
            }
            Ok(())
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            collect_non_agg_cols(expr, row_columns, aliases, needed)?;
            collect_non_agg_cols(pattern, row_columns, aliases, needed)?;
            if let Some(esc) = escape {
                collect_non_agg_cols(esc, row_columns, aliases, needed)?;
            }
            Ok(())
        }
        Expr::RowValue(items) => {
            for item in items {
                collect_non_agg_cols(item, row_columns, aliases, needed)?;
            }
            Ok(())
        }
    }
}

fn materialize_sample_row<'a, R: BorrowedRowAccess<'a>>(
    row: &R,
    total_cols: usize,
    sample_cols: &[usize],
    owned_allocs: &mut u64,
) -> Result<Vec<Value>, EngineError> {
    if sample_cols.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = vec![Value::Null; total_cols];
    for &idx in sample_cols {
        let vr = row.col_ref(idx)?;
        if matches!(vr, ValueRef::Text(_) | ValueRef::Blob(_)) {
            *owned_allocs = owned_allocs.saturating_add(1);
        }
        out[idx] = vr.to_owned();
    }
    Ok(out)
}

fn init_minmax_sample_row<'a, R: BorrowedRowAccess<'a>>(
    row: &R,
    total_cols: usize,
    gb_sample_cols: &[usize],
    owned_allocs: &mut u64,
) -> Result<Vec<Value>, EngineError> {
    if gb_sample_cols.is_empty() {
        Ok(vec![Value::Null; total_cols])
    } else {
        materialize_sample_row(row, total_cols, gb_sample_cols, owned_allocs)
    }
}

/// Computes the union of columns needed during streaming aggregation (group keys,
/// aggregate arguments, and any post-aggregate non-aggregated column references).
pub(crate) fn compute_aggregate_needed_cols(
    row_columns: &[BoundColumn],
    group_by: &[Expr],
    aggregates: &[Expr],
    having: Option<&Expr>,
    projections: &[ProjectedColumn],
    order_by: &[OrderByItem],
) -> Result<Vec<bool>, EngineError> {
    use crate::execution::expression::collect_expr_required_cols;

    let mut needed = vec![false; row_columns.len()];
    for gb in group_by {
        collect_expr_required_cols(gb, row_columns, &mut needed)?;
    }
    for agg in aggregates {
        collect_expr_required_cols(agg, row_columns, &mut needed)?;
    }
    let alias_names: Vec<&str> = projections.iter().map(|p| p.name.as_str()).collect();
    for proj in projections {
        collect_non_agg_cols(&proj.expr, row_columns, &[], &mut needed)?;
    }
    if let Some(h) = having {
        collect_non_agg_cols(h, row_columns, &alias_names, &mut needed)?;
    }
    for item in order_by {
        collect_non_agg_cols(&item.expr, row_columns, &alias_names, &mut needed)?;
    }
    Ok(needed)
}

/// Streaming group-by and aggregate evaluator that feeds borrowed rows directly into
/// accumulators without materializing an intermediate `Vec<Vec<Value>>` table.
pub(crate) type AggregateGroup = (Vec<Value>, Vec<Value>);

pub(crate) struct StreamingAggregator<'a> {
    row_columns: &'a [BoundColumn],
    group_by: &'a [Expr],
    aggregates: &'a [Expr],
    agg_sources: Vec<ArgSource>,
    group_collations: Vec<Collation>,
    gb_cols: Vec<Option<usize>>,
    sample_cols: Vec<usize>,
    gb_sample_cols: Vec<usize>,
    track_minmax_row: bool,
    buckets: Vec<GroupBucket>,
    scalar_accs: Option<Vec<Accumulator>>,
    scalar_sample: Option<Vec<Value>>,
    group_table: BorrowedGroupTable,
    buffered_bytes: usize,
    needed_cols: Vec<bool>,
    spill_partitioner: Option<super::spill::group::SpillableGroupPartitioner>,
}

impl<'a> StreamingAggregator<'a> {
    pub(crate) fn new(
        row_columns: &'a [BoundColumn],
        group_by: &'a [Expr],
        aggregates: &'a [Expr],
        having: Option<&Expr>,
        projections: &[ProjectedColumn],
        order_by: &[OrderByItem],
    ) -> Result<Self, EngineError> {
        let agg_sources = resolve_agg_sources(aggregates, row_columns)?;
        let mut gb_cols = Vec::with_capacity(group_by.len());
        for gb in group_by {
            gb_cols.push(resolve_expr_col(gb, row_columns)?);
        }

        let mut sample_mask = vec![false; row_columns.len()];
        let alias_names: Vec<&str> = projections.iter().map(|p| p.name.as_str()).collect();
        for proj in projections {
            collect_non_agg_cols(&proj.expr, row_columns, &[], &mut sample_mask)?;
        }
        if let Some(h) = having {
            collect_non_agg_cols(h, row_columns, &alias_names, &mut sample_mask)?;
        }
        for item in order_by {
            collect_non_agg_cols(&item.expr, row_columns, &alias_names, &mut sample_mask)?;
        }
        let sample_cols: Vec<usize> = sample_mask
            .iter()
            .enumerate()
            .filter_map(|(idx, &flag)| flag.then_some(idx))
            .collect();

        let track_minmax_row = !sample_cols.is_empty()
            && aggregates.len() == 1
            && matches!(
                &aggregates[0],
                Expr::Function {
                    name,
                    wildcard: false,
                    args,
                    filter: None,
                    ..
                } if args.len() == 1
                    && (name.eq_ignore_ascii_case("MIN") || name.eq_ignore_ascii_case("MAX"))
            );

        let gb_sample_cols = if track_minmax_row && !group_by.is_empty() {
            let mut gb_mask = vec![false; row_columns.len()];
            for gb in group_by {
                crate::execution::expression::collect_expr_required_cols(
                    gb,
                    row_columns,
                    &mut gb_mask,
                )?;
            }
            sample_cols
                .iter()
                .copied()
                .filter(|&idx| gb_mask[idx])
                .collect()
        } else {
            Vec::new()
        };

        let scalar_accs = if group_by.is_empty() {
            Some(init_accumulators(aggregates, row_columns)?)
        } else {
            None
        };

        let needed_cols = compute_aggregate_needed_cols(
            row_columns,
            group_by,
            aggregates,
            having,
            projections,
            order_by,
        )?;

        Ok(Self {
            row_columns,
            group_by,
            aggregates,
            agg_sources,
            group_collations: group_by
                .iter()
                .map(|x| crate::planner::plan::infer_expr_collation(x, row_columns))
                .collect(),
            gb_cols,
            sample_cols,
            gb_sample_cols,
            track_minmax_row,
            buckets: Vec::new(),
            scalar_accs,
            scalar_sample: None,
            group_table: BorrowedGroupTable::new(),
            buffered_bytes: 0,
            needed_cols,
            spill_partitioner: None,
        })
    }

    pub(crate) fn single_scalar_column(&self) -> Option<usize> {
        if self.scalar_accs.is_none() || !self.sample_cols.is_empty() {
            return None;
        }
        let mut target: Option<usize> = None;
        for src in &self.agg_sources {
            match src {
                ArgSource::Wildcard => {}
                ArgSource::Column(col_idx) => match target {
                    Some(prev) if prev != *col_idx => return None,
                    _ => target = Some(*col_idx),
                },
                ArgSource::General => return None,
            }
        }
        target
    }

    #[inline]
    pub(crate) fn step_scalar_single_col(&mut self, val: ValueRef<'_>, owned_allocs: &mut u64) {
        if let Some(accs) = &mut self.scalar_accs {
            for (acc, &src) in accs.iter_mut().zip(&self.agg_sources) {
                match (&mut *acc, src) {
                    (Accumulator::CountAll(n), _) => *n = n.saturating_add(1),
                    (_, ArgSource::Column(_)) => acc.step_borrowed(val, owned_allocs),
                    _ => {}
                }
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn step_row<'r, R: BorrowedRowAccess<'r>>(
        &mut self,
        row: &R,
        params: &'r [Value],
        owned_allocs: &mut u64,
    ) -> Result<(), EngineError>
    where
        'a: 'r,
    {
        if let Some(accs) = &mut self.scalar_accs {
            if self.track_minmax_row {
                let updated = accs[0].step_fast_tracked(
                    &self.aggregates[0],
                    self.agg_sources[0],
                    self.row_columns,
                    row,
                    params,
                    owned_allocs,
                )?;
                if updated {
                    self.scalar_sample = Some(materialize_sample_row(
                        row,
                        self.row_columns.len(),
                        &self.sample_cols,
                        owned_allocs,
                    )?);
                }
                return Ok(());
            }
            for ((acc, expr), &src) in accs.iter_mut().zip(self.aggregates).zip(&self.agg_sources) {
                acc.step_fast(expr, src, self.row_columns, row, params, owned_allocs)?;
            }
            if self.scalar_sample.is_none() && !self.sample_cols.is_empty() {
                self.scalar_sample = Some(materialize_sample_row(
                    row,
                    self.row_columns.len(),
                    &self.sample_cols,
                    owned_allocs,
                )?);
            }
            return Ok(());
        }

        if self.group_by.len() == 1 {
            let val = match self.gb_cols[0] {
                Some(idx) => EvalVal::Borrowed(row.col_ref(idx)?),
                None => {
                    eval_bound_expr_ref(&self.group_by[0], self.row_columns, row, &[], &[], params)?
                }
            };
            let key_slice = std::slice::from_ref(&val);
            let hash = hash_key_refs(key_slice, &self.group_collations);
            let bucket_idx = if let Some(idx) =
                self.group_table
                    .find(&self.buckets, hash, key_slice, &self.group_collations)
            {
                idx
            } else {
                let next_bytes = self
                    .buffered_bytes
                    .saturating_add(std::mem::size_of::<GroupBucket>())
                    .saturating_add(self.row_columns.len() * std::mem::size_of::<Value>())
                    .saturating_add(64);
                if self.spill_partitioner.is_some()
                    || super::current_spill_config()
                        .check_or_should_spill("Aggregate", next_bytes)?
                {
                    let partitioner = self.spill_partitioner.get_or_insert_with(|| {
                        super::spill::group::SpillableGroupPartitioner::new(
                            self.group_collations.clone(),
                            super::current_spill_config(),
                            super::current_spill_tracker(),
                        )
                    });
                    let owned_key = val.into_owned_counted(owned_allocs);
                    let mut full_row = Vec::with_capacity(self.row_columns.len());
                    for (idx, &needed) in self
                        .needed_cols
                        .iter()
                        .enumerate()
                        .take(self.row_columns.len())
                    {
                        if needed {
                            full_row.push(
                                EvalVal::Borrowed(row.col_ref(idx)?)
                                    .into_owned_counted(owned_allocs),
                            );
                        } else {
                            full_row.push(Value::Null);
                        }
                    }
                    partitioner.push_row(vec![owned_key], full_row)?;
                    return Ok(());
                }
                let owned_key = GroupKey::Single(val.into_owned_counted(owned_allocs));
                let sample_row = if self.track_minmax_row {
                    init_minmax_sample_row(
                        row,
                        self.row_columns.len(),
                        &self.gb_sample_cols,
                        owned_allocs,
                    )?
                } else {
                    materialize_sample_row(
                        row,
                        self.row_columns.len(),
                        &self.sample_cols,
                        owned_allocs,
                    )?
                };
                self.buffered_bytes = self
                    .buffered_bytes
                    .saturating_add(std::mem::size_of::<GroupBucket>())
                    .saturating_add(super::estimate_row_bytes(&sample_row))
                    .saturating_add(64);
                let idx = self.buckets.len();
                self.buckets.push(GroupBucket {
                    key: owned_key,
                    hash,
                    sample_row,
                    accumulators: init_accumulators(self.aggregates, self.row_columns)?,
                });
                self.group_table.insert(&self.buckets, idx);
                idx
            };
            let bucket = &mut self.buckets[bucket_idx];
            if self.track_minmax_row {
                let updated = bucket.accumulators[0].step_fast_tracked(
                    &self.aggregates[0],
                    self.agg_sources[0],
                    self.row_columns,
                    row,
                    params,
                    owned_allocs,
                )?;
                if updated {
                    bucket.sample_row = materialize_sample_row(
                        row,
                        self.row_columns.len(),
                        &self.sample_cols,
                        owned_allocs,
                    )?;
                }
            } else {
                for ((acc, expr), &src) in bucket
                    .accumulators
                    .iter_mut()
                    .zip(self.aggregates)
                    .zip(&self.agg_sources)
                {
                    acc.step_fast(expr, src, self.row_columns, row, params, owned_allocs)?;
                }
            }
            return Ok(());
        }

        let mut key_vals = Vec::with_capacity(self.group_by.len());
        for (gb, col_idx) in self.group_by.iter().zip(&self.gb_cols) {
            let val = match col_idx {
                Some(idx) => EvalVal::Borrowed(row.col_ref(*idx)?),
                None => eval_bound_expr_ref(gb, self.row_columns, row, &[], &[], params)?,
            };
            key_vals.push(val);
        }
        let hash = hash_key_refs(&key_vals, &self.group_collations);
        let bucket_idx = if let Some(idx) =
            self.group_table
                .find(&self.buckets, hash, &key_vals, &self.group_collations)
        {
            idx
        } else {
            let next_bytes = self
                .buffered_bytes
                .saturating_add(std::mem::size_of::<GroupBucket>())
                .saturating_add(self.row_columns.len() * std::mem::size_of::<Value>())
                .saturating_add(self.group_by.len() * std::mem::size_of::<Value>());
            if self.spill_partitioner.is_some()
                || super::current_spill_config().check_or_should_spill("Aggregate", next_bytes)?
            {
                let partitioner = self.spill_partitioner.get_or_insert_with(|| {
                    super::spill::group::SpillableGroupPartitioner::new(
                        self.group_collations.clone(),
                        super::current_spill_config(),
                        super::current_spill_tracker(),
                    )
                });
                let owned_keys: Vec<Value> = key_vals
                    .into_iter()
                    .map(|v| v.into_owned_counted(owned_allocs))
                    .collect();
                let mut full_row = Vec::with_capacity(self.row_columns.len());
                for (idx, &needed) in self
                    .needed_cols
                    .iter()
                    .enumerate()
                    .take(self.row_columns.len())
                {
                    if needed {
                        full_row.push(
                            EvalVal::Borrowed(row.col_ref(idx)?).into_owned_counted(owned_allocs),
                        );
                    } else {
                        full_row.push(Value::Null);
                    }
                }
                partitioner.push_row(owned_keys, full_row)?;
                return Ok(());
            }
            let owned_key = GroupKey::from_refs(key_vals, owned_allocs);
            let sample_row = if self.track_minmax_row {
                init_minmax_sample_row(
                    row,
                    self.row_columns.len(),
                    &self.gb_sample_cols,
                    owned_allocs,
                )?
            } else {
                materialize_sample_row(
                    row,
                    self.row_columns.len(),
                    &self.sample_cols,
                    owned_allocs,
                )?
            };
            self.buffered_bytes = self
                .buffered_bytes
                .saturating_add(std::mem::size_of::<GroupBucket>())
                .saturating_add(super::estimate_row_bytes(&sample_row))
                .saturating_add(self.group_by.len() * std::mem::size_of::<Value>());
            let idx = self.buckets.len();
            self.buckets.push(GroupBucket {
                key: owned_key,
                hash,
                sample_row,
                accumulators: init_accumulators(self.aggregates, self.row_columns)?,
            });
            self.group_table.insert(&self.buckets, idx);
            idx
        };
        let bucket = &mut self.buckets[bucket_idx];
        if self.track_minmax_row {
            let updated = bucket.accumulators[0].step_fast_tracked(
                &self.aggregates[0],
                self.agg_sources[0],
                self.row_columns,
                row,
                params,
                owned_allocs,
            )?;
            if updated {
                bucket.sample_row = materialize_sample_row(
                    row,
                    self.row_columns.len(),
                    &self.sample_cols,
                    owned_allocs,
                )?;
            }
        } else {
            for ((acc, expr), &src) in bucket
                .accumulators
                .iter_mut()
                .zip(self.aggregates)
                .zip(&self.agg_sources)
            {
                acc.step_fast(expr, src, self.row_columns, row, params, owned_allocs)?;
            }
        }
        Ok(())
    }

    pub(crate) fn finalize(
        self,
        having: Option<&Expr>,
        projections: &[ProjectedColumn],
        order_by: &[OrderByItem],
        params: &[Value],
        stats: &mut ExecutionStats,
    ) -> Result<QueryResult, EngineError> {
        self.finalize_with_sq(having, projections, order_by, params, stats, None)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(crate) fn finalize_with_sq(
        mut self,
        having: Option<&Expr>,
        projections: &[ProjectedColumn],
        order_by: &[OrderByItem],
        params: &[Value],
        stats: &mut ExecutionStats,
        mut sq: Option<SubqueryEnv<'_, '_>>,
    ) -> Result<QueryResult, EngineError> {
        let headers: Vec<String> = projections.iter().map(|c| c.name.clone()).collect();
        let buckets = if let Some(accs) = self.scalar_accs.take() {
            let sample_row = if let Some(sample) = self.scalar_sample.take() {
                sample
            } else if self.sample_cols.is_empty() {
                Vec::new()
            } else {
                vec![Value::Null; self.row_columns.len()]
            };
            vec![GroupBucket {
                key: GroupKey::Multi(Vec::new()),
                hash: 0,
                sample_row,
                accumulators: accs,
            }]
        } else {
            self.buckets
        };

        let mut entries = Vec::with_capacity(buckets.len());
        let mut sorter = if order_by.is_empty() {
            None
        } else {
            let collations = resolve_order_by_collations(self.row_columns, projections, order_by);
            Some(super::spill::sort::ExternalSorter::new(
                order_by.to_vec(),
                collations,
                None,
                super::current_spill_config(),
                super::current_spill_tracker(),
            ))
        };

        let mut emit_bucket = |bucket: GroupBucket| -> Result<(), EngineError> {
            let values: Vec<Value> = bucket
                .accumulators
                .into_iter()
                .map(Accumulator::finalize)
                .collect::<Result<Vec<Value>, _>>()?;
            let bindings: Vec<AggregateBinding<'_>> = self
                .aggregates
                .iter()
                .zip(&values)
                .map(|(expr, value)| AggregateBinding { expr, value })
                .collect();

            let mut projected = Vec::with_capacity(projections.len());
            for proj in projections {
                projected.push(eval_bound_expr_with_sq(
                    &proj.expr,
                    self.row_columns,
                    &bucket.sample_row,
                    &[],
                    &bindings,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?);
            }

            let aliases: Vec<(&str, &Value)> = projections
                .iter()
                .zip(&projected)
                .map(|(p, val)| (p.name.as_str(), val))
                .collect();

            if let Some(having_expr) = having {
                let cond = eval_bound_expr_with_sq(
                    having_expr,
                    self.row_columns,
                    &bucket.sample_row,
                    &aliases,
                    &bindings,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?;
                if !is_truthy(&cond) {
                    return Ok(());
                }
            }

            if let Some(ref mut ext_sorter) = sorter {
                let mut sort_keys = Vec::with_capacity(order_by.len());
                for item in order_by {
                    sort_keys.push(eval_bound_expr_with_sq(
                        &item.expr,
                        self.row_columns,
                        &bucket.sample_row,
                        &aliases,
                        &bindings,
                        params,
                        sq.as_mut().map(SubqueryEnv::reborrow),
                    )?);
                }
                ext_sorter.push(projected, sort_keys)?;
            } else {
                entries.push(projected);
            }
            Ok(())
        };

        for bucket in buckets {
            emit_bucket(bucket)?;
        }

        if let Some(partitioner) = self.spill_partitioner.take() {
            let row_columns = self.row_columns;
            let aggregates = self.aggregates;
            let agg_sources = &self.agg_sources;
            let sample_cols = &self.sample_cols;
            let gb_sample_cols = &self.gb_sample_cols;
            let track_minmax_row = self.track_minmax_row;
            let mut dummy_allocs = 0u64;
            partitioner.for_each_partition(|iter| {
                let mut part_buckets: Vec<GroupBucket> = Vec::new();
                let mut part_table = BorrowedGroupTable::new();
                for item in iter {
                    let (gkeys, full_row) = item?;
                    let key_refs: Vec<EvalVal<'_>> = gkeys
                        .iter()
                        .map(|v| EvalVal::Borrowed(v.as_ref()))
                        .collect();
                    let hash = hash_key_refs(&key_refs, &self.group_collations);
                    let b_idx = if let Some(idx) =
                        part_table.find(&part_buckets, hash, &key_refs, &self.group_collations)
                    {
                        idx
                    } else {
                        let owned_key = if gkeys.len() == 1 {
                            GroupKey::Single(gkeys.into_iter().next().unwrap_or(Value::Null))
                        } else {
                            GroupKey::Multi(gkeys)
                        };
                        let slice = full_row.as_slice();
                        let sample_row = if track_minmax_row {
                            init_minmax_sample_row(
                                &slice,
                                row_columns.len(),
                                gb_sample_cols,
                                &mut dummy_allocs,
                            )?
                        } else {
                            materialize_sample_row(
                                &slice,
                                row_columns.len(),
                                sample_cols,
                                &mut dummy_allocs,
                            )?
                        };
                        let idx = part_buckets.len();
                        part_buckets.push(GroupBucket {
                            key: owned_key,
                            hash,
                            sample_row,
                            accumulators: init_accumulators(aggregates, row_columns)?,
                        });
                        part_table.insert(&part_buckets, idx);
                        idx
                    };
                    let bucket = &mut part_buckets[b_idx];
                    let slice = full_row.as_slice();
                    if track_minmax_row {
                        let updated = bucket.accumulators[0].step_fast_tracked(
                            &aggregates[0],
                            agg_sources[0],
                            row_columns,
                            &slice,
                            params,
                            &mut dummy_allocs,
                        )?;
                        if updated {
                            bucket.sample_row = materialize_sample_row(
                                &slice,
                                row_columns.len(),
                                sample_cols,
                                &mut dummy_allocs,
                            )?;
                        }
                    } else {
                        for ((acc, expr), &src) in bucket
                            .accumulators
                            .iter_mut()
                            .zip(aggregates)
                            .zip(agg_sources)
                        {
                            acc.step_fast(
                                expr,
                                src,
                                row_columns,
                                &slice,
                                params,
                                &mut dummy_allocs,
                            )?;
                        }
                    }
                }
                for bucket in part_buckets {
                    emit_bucket(bucket)?;
                }
                Ok(())
            })?;
            stats.owned_values_allocated =
                stats.owned_values_allocated.saturating_add(dummy_allocs);
        }

        let rows = if let Some(ext_sorter) = sorter {
            ext_sorter.finish_into_rows(stats)?
        } else {
            entries
        };

        Ok(QueryResult {
            columns: headers,
            rows,
        })
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn finalize_groups_with_sq(
        mut self,
        having: Option<&Expr>,
        params: &[Value],
        mut sq: Option<SubqueryEnv<'_, '_>>,
    ) -> Result<Vec<AggregateGroup>, EngineError> {
        let buckets = if let Some(accs) = self.scalar_accs.take() {
            let sample_row = if let Some(sample) = self.scalar_sample.take() {
                sample
            } else if self.sample_cols.is_empty() {
                Vec::new()
            } else {
                vec![Value::Null; self.row_columns.len()]
            };
            vec![GroupBucket {
                key: GroupKey::Multi(Vec::new()),
                hash: 0,
                sample_row,
                accumulators: accs,
            }]
        } else {
            self.buckets
        };

        let mut groups = Vec::with_capacity(buckets.len());
        let mut emit_group = |bucket: GroupBucket| -> Result<(), EngineError> {
            let values: Vec<Value> = bucket
                .accumulators
                .into_iter()
                .map(Accumulator::finalize)
                .collect::<Result<Vec<Value>, _>>()?;
            if let Some(having_expr) = having {
                let bindings: Vec<AggregateBinding<'_>> = self
                    .aggregates
                    .iter()
                    .zip(&values)
                    .map(|(expr, value)| AggregateBinding { expr, value })
                    .collect();
                let cond = eval_bound_expr_with_sq(
                    having_expr,
                    self.row_columns,
                    &bucket.sample_row,
                    &[],
                    &bindings,
                    params,
                    sq.as_mut().map(SubqueryEnv::reborrow),
                )?;
                if !is_truthy(&cond) {
                    return Ok(());
                }
            }
            groups.push((bucket.sample_row, values));
            Ok(())
        };

        for bucket in buckets {
            emit_group(bucket)?;
        }

        if let Some(partitioner) = self.spill_partitioner.take() {
            let row_columns = self.row_columns;
            let aggregates = self.aggregates;
            let agg_sources = &self.agg_sources;
            let sample_cols = &self.sample_cols;
            let gb_sample_cols = &self.gb_sample_cols;
            let track_minmax_row = self.track_minmax_row;
            let mut dummy_allocs = 0u64;
            partitioner.for_each_partition(|iter| {
                let mut part_buckets: Vec<GroupBucket> = Vec::new();
                let mut part_table = BorrowedGroupTable::new();
                for item in iter {
                    let (gkeys, full_row) = item?;
                    let key_refs: Vec<EvalVal<'_>> = gkeys
                        .iter()
                        .map(|v| EvalVal::Borrowed(v.as_ref()))
                        .collect();
                    let hash = hash_key_refs(&key_refs, &self.group_collations);
                    let b_idx = if let Some(idx) =
                        part_table.find(&part_buckets, hash, &key_refs, &self.group_collations)
                    {
                        idx
                    } else {
                        let owned_key = if gkeys.len() == 1 {
                            GroupKey::Single(gkeys.into_iter().next().unwrap_or(Value::Null))
                        } else {
                            GroupKey::Multi(gkeys)
                        };
                        let slice = full_row.as_slice();
                        let sample_row = if track_minmax_row {
                            init_minmax_sample_row(
                                &slice,
                                row_columns.len(),
                                gb_sample_cols,
                                &mut dummy_allocs,
                            )?
                        } else {
                            materialize_sample_row(
                                &slice,
                                row_columns.len(),
                                sample_cols,
                                &mut dummy_allocs,
                            )?
                        };
                        let idx = part_buckets.len();
                        part_buckets.push(GroupBucket {
                            key: owned_key,
                            hash,
                            sample_row,
                            accumulators: init_accumulators(aggregates, row_columns)?,
                        });
                        part_table.insert(&part_buckets, idx);
                        idx
                    };
                    let bucket = &mut part_buckets[b_idx];
                    let slice = full_row.as_slice();
                    if track_minmax_row {
                        let updated = bucket.accumulators[0].step_fast_tracked(
                            &aggregates[0],
                            agg_sources[0],
                            row_columns,
                            &slice,
                            params,
                            &mut dummy_allocs,
                        )?;
                        if updated {
                            bucket.sample_row = materialize_sample_row(
                                &slice,
                                row_columns.len(),
                                sample_cols,
                                &mut dummy_allocs,
                            )?;
                        }
                    } else {
                        for ((acc, expr), &src) in bucket
                            .accumulators
                            .iter_mut()
                            .zip(aggregates)
                            .zip(agg_sources)
                        {
                            acc.step_fast(
                                expr,
                                src,
                                row_columns,
                                &slice,
                                params,
                                &mut dummy_allocs,
                            )?;
                        }
                    }
                }
                for bucket in part_buckets {
                    emit_group(bucket)?;
                }
                Ok(())
            })?;
        }
        Ok(groups)
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn eval_aggregate_with_sq(
    source_rows: &[Vec<Value>],
    row_columns: &[BoundColumn],
    group_by: &[Expr],
    aggregates: &[Expr],
    having: Option<&Expr>,
    projections: &[ProjectedColumn],
    order_by: &[OrderByItem],
    params: &[Value],
    stats: &mut ExecutionStats,
    sq: Option<SubqueryEnv<'_, '_>>,
) -> Result<QueryResult, EngineError> {
    let mut agg = StreamingAggregator::new(
        row_columns,
        group_by,
        aggregates,
        having,
        projections,
        order_by,
    )?;
    for row in source_rows {
        let slice = row.as_slice();
        agg.step_row(&slice, params, &mut stats.owned_values_allocated)?;
    }
    agg.finalize_with_sq(having, projections, order_by, params, stats, sq)
}

fn init_accumulators(
    aggregates: &[Expr],
    row_columns: &[BoundColumn],
) -> Result<Vec<Accumulator>, EngineError> {
    aggregates
        .iter()
        .map(|expr| {
            let mut acc = Accumulator::from_expr(expr)?;
            if let Expr::Function { args, .. } = expr
                && let Some(arg) = args.first()
            {
                let target = match &mut acc {
                    Accumulator::MinMax { collation, .. } => Some(collation),
                    Accumulator::Custom(_, Some(set))
                    | Accumulator::CountExpr {
                        distinct_seen: Some(set),
                        ..
                    }
                    | Accumulator::SumOrAvg {
                        distinct_seen: Some(set),
                        ..
                    }
                    | Accumulator::GroupConcat {
                        distinct_seen: Some(set),
                        ..
                    }
                    | Accumulator::Json {
                        distinct_seen: Some(set),
                        ..
                    } => Some(&mut set.collation),
                    _ => None,
                };
                if let Some(c) = target {
                    *c = crate::planner::plan::infer_expr_collation(arg, row_columns);
                }
            }
            Ok(acc)
        })
        .collect()
}

pub(crate) fn resolve_order_by_collations(
    row_columns: &[BoundColumn],
    projections: &[ProjectedColumn],
    order_by: &[OrderByItem],
) -> Vec<Collation> {
    fn resolve_expr_collation(
        expr: &Expr,
        row_columns: &[BoundColumn],
        projections: &[ProjectedColumn],
        allow_alias: bool,
    ) -> Collation {
        match expr {
            Expr::Collate { collation, .. } => {
                crate::schema::table::parse_collation_name(Some(collation), Collation::Binary)
                    .unwrap_or_default()
            }
            Expr::Column { table, name } => {
                if allow_alias
                    && table.is_none()
                    && let Some(proj) = projections
                        .iter()
                        .find(|p| p.name.eq_ignore_ascii_case(name))
                {
                    return resolve_expr_collation(&proj.expr, row_columns, projections, false);
                }
                resolve_bound_column_index(table.as_deref(), name, row_columns)
                    .ok()
                    .map_or(Collation::Binary, |idx| row_columns[idx].column.collation)
            }
            _ => Collation::Binary,
        }
    }

    order_by
        .iter()
        .map(|item| resolve_expr_collation(&item.expr, row_columns, projections, true))
        .collect()
}

pub(crate) fn compare_sort_keys(
    keys_a: &[Value],
    keys_b: &[Value],
    order_by: &[OrderByItem],
    collations: &[Collation],
) -> Ordering {
    for (idx, item) in order_by.iter().enumerate() {
        let collation = collations.get(idx).copied().unwrap_or(Collation::Binary);
        let a = &keys_a[idx];
        let b = &keys_b[idx];
        let cmp = match (matches!(a, Value::Null), matches!(b, Value::Null)) {
            (true, true) => Ordering::Equal,
            (true, false) => match item.effective_nulls() {
                NullsOrder::First => Ordering::Less,
                NullsOrder::Last => Ordering::Greater,
            },
            (false, true) => match item.effective_nulls() {
                NullsOrder::First => Ordering::Greater,
                NullsOrder::Last => Ordering::Less,
            },
            (false, false) => match item.direction {
                SortDirection::Asc => a.sqlite_cmp_collation(b, collation),
                SortDirection::Desc => b.sqlite_cmp_collation(a, collation),
            },
        };
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    Ordering::Equal
}

pub(crate) fn sort_entries(
    entries: &mut [(Vec<Value>, Vec<Value>)],
    order_by: &[OrderByItem],
    collations: &[Collation],
    stats: &mut ExecutionStats,
) {
    let mut comparisons = 0u64;
    entries.sort_by(|(_, keys_a), (_, keys_b)| {
        comparisons = comparisons.saturating_add(1);
        compare_sort_keys(keys_a, keys_b, order_by, collations)
    });
    stats.sort_comparisons = stats.sort_comparisons.saturating_add(comparisons);
}

struct TopNMeta {
    order_by: Vec<OrderByItem>,
    collations: Vec<Collation>,
    comparisons: Cell<u64>,
}

struct TopNEntry {
    row: Vec<Value>,
    keys: Vec<Value>,
    meta: Rc<TopNMeta>,
}

impl PartialEq for TopNEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for TopNEntry {}

impl PartialOrd for TopNEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TopNEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.meta
            .comparisons
            .set(self.meta.comparisons.get().saturating_add(1));
        compare_sort_keys(
            &self.keys,
            &other.keys,
            &self.meta.order_by,
            &self.meta.collations,
        )
    }
}

pub(crate) struct TopNCollector {
    limit_k: usize,
    meta: Rc<TopNMeta>,
    heap: BinaryHeap<TopNEntry>,
}

impl TopNCollector {
    pub(crate) fn new(limit_k: usize, order_by: &[OrderByItem], collations: &[Collation]) -> Self {
        Self {
            limit_k,
            meta: Rc::new(TopNMeta {
                order_by: order_by.to_vec(),
                collations: collations.to_vec(),
                comparisons: Cell::new(0),
            }),
            heap: BinaryHeap::with_capacity(limit_k.min(4096)),
        }
    }

    pub(crate) fn push(&mut self, row: Vec<Value>, keys: Vec<Value>) {
        if self.limit_k == 0 {
            return;
        }
        let entry = TopNEntry {
            row,
            keys,
            meta: Rc::clone(&self.meta),
        };
        if self.heap.len() < self.limit_k {
            self.heap.push(entry);
        } else if let Some(top) = self.heap.peek()
            && entry < *top
        {
            self.heap.pop();
            self.heap.push(entry);
        }
    }

    pub(crate) fn into_sorted_rows(self, stats: &mut ExecutionStats) -> Vec<Vec<Value>> {
        stats.sort_comparisons = stats
            .sort_comparisons
            .saturating_add(self.meta.comparisons.get());
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|e| e.row)
            .collect()
    }

    pub(crate) fn into_entries(self, stats: &mut ExecutionStats) -> Vec<(Vec<Value>, Vec<Value>)> {
        stats.sort_comparisons = stats
            .sort_comparisons
            .saturating_add(self.meta.comparisons.get());
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|e| (e.row, e.keys))
            .collect()
    }
}

pub(crate) fn deduplicate_rows(rows: Vec<Vec<Value>>) -> Result<Vec<Vec<Value>>, EngineError> {
    let mut distinct = super::spill::group::SpillableDistinct::new(
        super::current_spill_config(),
        super::current_spill_tracker(),
    );
    for row in rows {
        distinct.push_row(row)?;
    }
    distinct.finish_into_rows()
}

pub(crate) fn deduplicate_rows_ordered(
    rows: Vec<Vec<Value>>,
) -> Result<Vec<Vec<Value>>, EngineError> {
    let mut distinct = super::spill::group::SpillableDistinct::new_ordered(
        super::current_spill_config(),
        super::current_spill_tracker(),
    );
    for row in rows {
        distinct.push_row(row)?;
    }
    distinct.finish_into_rows()
}
