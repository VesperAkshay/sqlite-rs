//! Index-backed posting lists plus a transaction-local dirty-document overlay.
use crate::{
    Error, Value,
    index::{Document, metadata, prefix},
    invalid,
    query::{self, Atom},
};
use sqlite_core::{
    TableValuedFn, TvfContext, TvfCursor,
    Value::{Integer as I, Text as T},
};
use std::{
    cmp::{Ordering, Reverse},
    collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap},
};

struct Corpus {
    count: i64,
    total: i64,
    dirty: BTreeSet<i64>,
    live: Vec<(i64, Document)>,
    seek: String,
}
impl Corpus {
    fn load(
        ctx: &mut TvfContext<'_>,
        name: &str,
        query: &str,
    ) -> Result<(Self, query::Query), Error> {
        let p = prefix(name)?;
        let meta = ctx
            .lookup(&format!("{p}_meta"), 1)?
            .ok_or_else(|| invalid("missing FTS metadata"))?;
        let (config, mut count, mut total) = metadata(&meta)?;
        let expr = query::parse(query, config.tokenizer);
        let mut dirty = BTreeSet::new();
        ctx.scan(&format!("{p}_pending"), |_, r| {
            let [I(id)] = r else {
                return Err(invalid("invalid pending row"));
            };
            dirty.insert(*id);
            Ok(())
        })?;
        let mut live = vec![];
        let cols = config
            .columns
            .iter()
            .map(|c| ctx.column_index(&config.table, c))
            .collect::<Result<Vec<_>, _>>()?;
        let docs = format!("{p}_docs");
        for &id in &dirty {
            if let Some(old) = ctx.lookup(&docs, id)? {
                let [_, I(length)] = old.as_slice() else {
                    return Err(invalid("invalid document metadata"));
                };
                count -= 1;
                total -= length;
            }
            ctx.lookup_projected(&config.table, id, &cols, |_, row| {
                let fields = row.iter().map(|v| (*v).to_owned()).collect::<Vec<_>>();
                let doc = Document::new(fields.iter(), config.tokenizer)?;
                count += 1;
                total += doc.length;
                live.push((id, doc));
                Ok(())
            })?;
        }
        Ok((
            Self {
                count,
                total,
                dirty,
                live,
                seek: format!("{p}_seek"),
            },
            expr,
        ))
    }
    fn postings(&self, ctx: &mut TvfContext<'_>, word: &str, expand: bool) -> Result<Lists, Error> {
        let mut lists = Lists::new();
        let mut add = |row: &[Value]| {
            let [T(term), I(id), I(tf), I(length), Value::Blob(pos), ..] = row else {
                return Err(invalid("invalid posting"));
            };
            if !self.dirty.contains(id) {
                lists
                    .entry(term.clone())
                    .or_default()
                    .insert(*id, Posting::new(*tf, *length, pos)?);
            }
            Ok(())
        };
        if expand {
            ctx.scan_index_prefix(&self.seek, word, &mut add)?;
        } else {
            ctx.scan_index_eq(&self.seek, &[T(word.into())], &mut add)?;
        }
        for (id, doc) in &self.live {
            for (term, pos) in &doc.terms {
                if term == word || (expand && term.starts_with(word)) {
                    lists.entry(term.clone()).or_default().insert(
                        *id,
                        Posting::new(crate::index::size(pos.len() / 4)?, doc.length, pos)?,
                    );
                }
            }
        }
        Ok(lists)
    }
    #[allow(clippy::cast_precision_loss)]
    fn scores(
        &self,
        ctx: &mut TvfContext<'_>,
        atom: &Atom,
        k1: f64,
        b: f64,
    ) -> Result<Scores, Error> {
        let mut scores = Scores::new();
        let mut phrase = Vec::new();
        for word in &atom.words {
            let lists = self.postings(ctx, word, atom.prefix)?;
            if lists.is_empty() {
                return Ok(Scores::new());
            }
            for list in lists.into_values() {
                let df = list.len() as f64;
                let count = self.count as f64;
                let idf = ((count - df + 0.5) / (df + 0.5)).ln_1p();
                for (&id, post) in &list {
                    let tf = post.positions.len() as f64;
                    let relative = post.length as f64 * count / self.total as f64;
                    *scores.entry(id).or_default() +=
                        idf * (tf * (1. + k1) / (tf + k1 * (1. - b + b * relative)));
                }
                if atom.words.len() > 1 {
                    phrase.push(list);
                }
            }
        }
        if let Some(first) = phrase.first() {
            scores.retain(|id, _| {
                first.get(id).is_some_and(|p| {
                    p.positions.iter().any(|&pos| {
                        phrase.iter().enumerate().skip(1).all(|(offset, list)| {
                            let Ok(delta) = u32::try_from(offset) else {
                                return false;
                            };
                            pos.checked_add(delta).is_some_and(|next| {
                                list.get(id).is_some_and(|other| {
                                    other.positions.binary_search(&next).is_ok()
                                })
                            })
                        })
                    })
                })
            });
        }
        Ok(scores)
    }
}
struct Posting {
    length: i64,
    positions: Vec<u32>,
}
impl Posting {
    fn new(tf: i64, length: i64, bytes: &[u8]) -> Result<Self, Error> {
        let (chunks, tail) = bytes.as_chunks::<4>();
        if !tail.is_empty() || tf <= 0 || length < tf || usize::try_from(tf) != Ok(chunks.len()) {
            return Err(invalid("malformed positions"));
        }
        Ok(Self {
            length,
            positions: chunks.iter().copied().map(u32::from_le_bytes).collect(),
        })
    }
}
type Lists = BTreeMap<String, HashMap<i64, Posting>>;
type Scores = HashMap<i64, f64>;
#[derive(PartialEq)]
struct Hit(f64, i64);
impl Eq for Hit {}
impl Ord for Hit {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0).then(other.1.cmp(&self.1))
    }
}
impl PartialOrd for Hit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
pub(crate) struct Search;
impl TableValuedFn for Search {
    fn columns(&self) -> &'static [&'static str] {
        &["rowid", "score"]
    }
    fn accepts(&self, n: usize) -> bool {
        (3..=5).contains(&n)
    }
    fn open(&self, ctx: &mut TvfContext<'_>, args: &[Value]) -> Result<TvfCursor, Error> {
        let [T(name), T(text), I(k), rest @ ..] = args else {
            return Err(invalid("expected index, query and positive limit"));
        };
        let k = usize::try_from(*k)
            .ok()
            .filter(|&k| k > 0)
            .ok_or_else(|| invalid("invalid k"))?;
        let k1 = crate::number(rest.first().map(Value::as_ref), 1.2)?;
        let b = crate::number(rest.get(1).map(Value::as_ref), 0.75)?;
        if k1 < 0. || !(0. ..=1.).contains(&b) {
            return Err(invalid("invalid BM25 parameters"));
        }
        let (corpus, groups) = Corpus::load(ctx, name, text)?;
        let mut results = Scores::new();
        for group in groups {
            let mut included: Option<Scores> = None;
            let mut excluded = BTreeSet::new();
            for atom in group {
                let scores = corpus.scores(ctx, &atom, k1, b)?;
                if atom.negative {
                    excluded.extend(scores.into_keys());
                } else if let Some(hits) = &mut included {
                    hits.retain(|id, sum| {
                        if let Some(s) = scores.get(id) {
                            *sum += s;
                            true
                        } else {
                            false
                        }
                    });
                } else {
                    included = Some(scores);
                }
            }
            if let Some(hits) = included {
                for (id, score) in hits {
                    if !excluded.contains(&id) {
                        *results.entry(id).or_default() += score;
                    }
                }
            }
        }
        let mut heap = BinaryHeap::new();
        for (id, score) in results {
            if !score.is_finite() {
                return Err(invalid("invalid BM25 score"));
            }
            heap.push(Reverse(Hit(score, id)));
            if heap.len() > k {
                heap.pop();
            }
        }
        Ok(Box::new(heap.into_sorted_vec().into_iter().map(
            |Reverse(Hit(score, id))| Ok(vec![I(id), Value::Real(score)]),
        )))
    }
}
