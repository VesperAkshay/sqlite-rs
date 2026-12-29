//! Bounded top-k selection and optional candidate reranking.
use crate::{Metric, VectorF32, dense, distance, invalid};
use sqlite_core::{
    __internal::{JournalStore, LockableStore, WritablePageStore},
    Database, Error, TableValuedFn, TvfContext, TvfCursor, Value,
};
use std::{cmp::Ordering, collections::BinaryHeap};

#[derive(PartialEq)]
struct Hit(f64, i64);
impl Eq for Hit {}
impl Ord for Hit {
    fn cmp(&self, b: &Self) -> Ordering {
        self.0
            .partial_cmp(&b.0)
            .unwrap_or(Ordering::Equal)
            .then(self.1.cmp(&b.1))
    }
}
impl PartialOrd for Hit {
    fn partial_cmp(&self, b: &Self) -> Option<Ordering> {
        Some(self.cmp(b))
    }
}
fn offer(heap: &mut BinaryHeap<Hit>, k: usize, h: Hit) {
    if heap.len() < k {
        heap.push(h);
    } else if let Some(mut worst) = heap.peek_mut()
        && h < *worst
    {
        *worst = h;
    }
}
fn count(k: &Value) -> Result<usize, Error> {
    if let Value::Integer(k) = k
        && *k > 0
    {
        return usize::try_from(*k).map_err(|_| invalid("k too large"));
    }
    Err(invalid("expected positive integer k"))
}
fn text(v: &Value) -> Result<&str, Error> {
    if let Value::Text(s) = v {
        Ok(s)
    } else {
        Err(invalid("expected name or filter text"))
    }
}
fn filter(ctx: &TvfContext<'_>, table: &str, s: &str) -> Result<(usize, Value), Error> {
    let (name, value) = s
        .split_once('=')
        .ok_or_else(|| invalid("expected column = literal"))?;
    let col = ctx.column_index(table, name.trim())?;
    let value = value.trim();
    let literal = if let Some(v) = value.strip_prefix('\'').and_then(|s| s.strip_suffix('\''))
        && !v.contains('\'')
    {
        Value::Text(v.into())
    } else {
        Value::Integer(
            value
                .parse()
                .map_err(|_| invalid("expected integer or single-quoted text"))?,
        )
    };
    Ok((col, literal))
}
#[allow(clippy::cast_precision_loss)]
fn score(a: &[u8], b: &[u8], m: Metric) -> Result<f64, Error> {
    if matches!(m, Metric::Hamming) {
        return Ok(distance::hamming(a, b)? as f64);
    }
    dense(a)?.score(dense(b)?, m)
}
use sqlite_core::ValueRef;
fn vector(value: ValueRef<'_>) -> Result<Option<&[u8]>, Error> {
    match value {
        ValueRef::Blob(b) => Ok(Some(b)),
        ValueRef::Null => Ok(None),
        _ => Err(invalid("expected vector BLOB column")),
    }
}
pub(crate) struct Search(pub bool);
impl TableValuedFn for Search {
    fn columns(&self) -> &'static [&'static str] {
        &["rowid", "distance"]
    }
    fn accepts(&self, n: usize) -> bool {
        if self.0 { n == 7 } else { (4..=6).contains(&n) }
    }
    fn open(&self, ctx: &mut TvfContext<'_>, args: &[Value]) -> Result<TvfCursor, Error> {
        let [table, column, Value::Blob(query), limit, rest @ ..] = args else {
            return Err(invalid("expected vector query BLOB"));
        };
        let table = text(table)?;
        let col = ctx.column_index(table, text(column)?)?;
        let k = count(limit)?;
        let (scan_col, capacity, m, predicate) = if self.0 {
            let [candidate, size, kind] = rest else {
                return Err(invalid("missing rerank arguments"));
            };
            let size = count(size)?;
            if size < k {
                return Err(invalid("candidate count below k"));
            }
            let m = match text(kind)? {
                "bit" => Metric::Hamming,
                "i8" => Metric::Cosine,
                _ => return Err(invalid("expected bit or i8")),
            };
            (ctx.column_index(table, text(candidate)?)?, size, m, None)
        } else {
            let m = match rest
                .first()
                .map(text)
                .transpose()?
                .unwrap_or("cosine")
                .to_ascii_lowercase()
                .as_str()
            {
                "cosine" => Metric::Cosine,
                "l2" => Metric::Squared,
                "dot" => Metric::Dot,
                "hamming" => Metric::Hamming,
                _ => return Err(invalid("unknown vector metric")),
            };
            (
                col,
                k,
                m,
                rest.get(1)
                    .map(|s| filter(ctx, table, text(s)?))
                    .transpose()?,
            )
        };
        let compressed;
        let probe = if self.0 {
            let x = VectorF32::from_bytes(query)?;
            compressed = if matches!(m, Metric::Hamming) {
                x.quantize_bit()?.0
            } else {
                x.quantize_i8().0
            };
            &compressed
        } else {
            query
        };
        score(probe, probe, m)?;
        let mut heap = BinaryHeap::new();
        let mut columns = vec![scan_col];
        if let Some((i, _)) = &predicate {
            columns.push(*i);
        }
        ctx.scan_projected(table, &columns, |id, row| {
            if predicate
                .as_ref()
                .is_some_and(|(_, v)| row[1] != v.as_ref())
            {
                return Ok(());
            }
            if let Some(bytes) = vector(row[0])? {
                offer(&mut heap, capacity, Hit(score(bytes, probe, m)?, id));
            }
            Ok(())
        })?;
        if self.0 {
            for Hit(_, id) in std::mem::take(&mut heap) {
                ctx.lookup_projected(table, id, &[col], |_, row| {
                    if let Some(bytes) = vector(row[0])? {
                        offer(&mut heap, k, Hit(score(bytes, query, Metric::Cosine)?, id));
                    }
                    Ok(())
                })?;
            }
        }
        Ok(Box::new(heap.into_sorted_vec().into_iter().map(
            move |Hit(d, id)| {
                let distance = if matches!(m, Metric::Squared) {
                    d.sqrt()
                } else {
                    d
                };
                Ok(vec![Value::Integer(id), Value::Real(distance)])
            },
        )))
    }
}

/// Optional shortlist for approximate two-stage retrieval.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Candidates<'a> {
    /// Binary column and shortlist size.
    Bit(&'a str, usize),
    /// Tagged i8 column and shortlist size.
    I8(&'a str, usize),
}

/// Run cosine search, optionally rescoring a compressed shortlist in the same snapshot.
/// Call [`crate::register`] once before use.
/// # Errors
/// Invalid arguments, incompatible data or query failure.
pub fn search_top_k<S: LockableStore + WritablePageStore, J: JournalStore>(
    db: &mut Database<S, J>,
    table: &str,
    column: &str,
    query: &VectorF32,
    k: usize,
    candidates: Option<Candidates<'_>>,
) -> Result<Vec<(i64, f64)>, Error> {
    let int = |n| {
        i64::try_from(n)
            .map(Value::Integer)
            .map_err(|_| invalid("limit too large"))
    };
    let mut args = vec![
        Value::Text(table.into()),
        Value::Text(column.into()),
        Value::Blob(query.0.clone()),
        int(k)?,
    ];
    let sql = if let Some(candidates) = candidates {
        let (name, count, kind) = match candidates {
            Candidates::Bit(n, c) => (n, c, "bit"),
            Candidates::I8(n, c) => (n, c, "i8"),
        };
        args.extend([
            Value::Text(name.into()),
            int(count)?,
            Value::Text(kind.into()),
        ]);
        "SELECT * FROM vec_rerank(?,?,?,?,?,?,?)"
    } else {
        "SELECT * FROM vec_search(?,?,?,?)"
    };
    let mut stmt = db.prepare(sql)?;
    stmt.bind_values(&args)?;
    db.query_prepared(&mut stmt)?
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [Value::Integer(id), Value::Real(d)] => Ok((*id, *d)),
            _ => Err(invalid("unexpected vector result")),
        })
        .collect()
}
