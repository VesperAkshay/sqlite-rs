#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
mod index;
mod query;
mod tokenizer;
pub use index::{FtsConfig, FtsIndex};
use sqlite_core::{
    __internal::{JournalStore, LockableStore, WritablePageStore},
    Database, Error, Value,
};
pub use tokenizer::Tokenizer;
fn invalid(s: &str) -> Error {
    Error::Execution(s.into())
}

mod bm25;
mod hybrid;
pub use hybrid::{HybridHit, HybridSearch};
use sqlite_core::{FunctionFlags, ValueRef};
#[allow(clippy::cast_precision_loss)]
fn number(value: Option<ValueRef<'_>>, default: f64) -> Result<f64, Error> {
    match value {
        None => Ok(default),
        Some(ValueRef::Integer(n)) => Ok(n as f64),
        Some(ValueRef::Real(n)) if n.is_finite() => Ok(n),
        _ => Err(invalid("expected finite number")),
    }
}
fn rrf(args: &[ValueRef<'_>]) -> Result<Value, Error> {
    let k = number(args.get(2).copied(), 60.)?;
    let mut sum = 0.;
    if k < 0. {
        return Err(invalid("negative RRF constant"));
    }
    for (i, &rank) in args.iter().take(2).enumerate() {
        let weight = number(args.get(3 + i).copied(), 1.)?;
        if matches!(rank, ValueRef::Null) {
            continue;
        }
        let rank = number(Some(rank), 0.)?;
        if rank < 1. || rank.fract() != 0. {
            return Err(invalid("expected one-based rank"));
        }
        sum += weight / (k + rank);
    }
    if !sum.is_finite() {
        return Err(invalid("RRF overflow"));
    }
    Ok(Value::Real(sum))
}
/// Register BM25 and deterministic highlighting, snippet and rank fusion helpers.
/// # Errors
/// Propagates connection registration errors.
pub fn register<S: LockableStore + WritablePageStore, J: JournalStore>(
    db: &mut Database<S, J>,
) -> Result<(), Error> {
    db.create_table_valued_function("bm25_search", bm25::Search)?;
    for arity in 2..=5 {
        db.create_scalar_function("rrf_score", arity, FunctionFlags::DETERMINISTIC, rrf)?;
    }
    for (name, n) in [("fts_highlight", 4), ("fts_snippet", 6)] {
        db.create_scalar_function(name, n, FunctionFlags::DETERMINISTIC, |args| {
            use ValueRef::Text;
            if args.contains(&ValueRef::Null) {
                return Ok(Value::Null);
            }
            let [Text(text), Text(q), Text(open), Text(close), rest @ ..] = args else {
                return Err(invalid("expected text arguments"));
            };
            let snippet = match rest {
                [] => None,
                [Text(ellipsis), ValueRef::Integer(n)] => Some((
                    *ellipsis,
                    usize::try_from(*n).map_err(|_| invalid("invalid snippet length"))?,
                )),
                _ => return Err(invalid("expected ellipsis and token count")),
            };
            Ok(Value::Text(query::preview(text, q, open, close, snippet)))
        })?;
    }
    Ok(())
}
