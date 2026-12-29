//! One statement, two ranked streams, one read snapshot.
use crate::{
    Database, Error, JournalStore, LockableStore, Value, WritablePageStore,
    index::{ident, size},
    invalid,
};

/// A fused hit. Missing signals remain absent.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct HybridHit {
    /// Source rowid.
    pub rowid: i64,
    /// Higher-is-better reciprocal rank fusion score.
    pub rrf_score: f64,
    /// Lexical score if present.
    pub bm25_score: Option<f64>,
    /// Vector distance if present.
    pub vec_distance: Option<f64>,
}
/// Combine a registered BM25 index and vector column on the same table.
#[must_use]
pub struct HybridSearch<'a> {
    index: &'a str,
    table: &'a str,
    column: &'a str,
    depth: usize,
    binary: Option<(&'a str, usize)>,
    filter: Option<(&'a str, Value)>,
    weights: [f64; 2],
    constant: f64,
}
impl<'a> HybridSearch<'a> {
    /// Start with 100 hits per branch, equal weights and a constant of 60.
    pub fn new(index: &'a str, table: &'a str, column: &'a str) -> Self {
        Self {
            index,
            table,
            column,
            depth: 100,
            binary: None,
            filter: None,
            weights: [1., 1.],
            constant: 60.,
        }
    }
    /// Limit each ranked branch before fusion.
    pub fn depth(mut self, n: usize) -> Self {
        self.depth = n;
        self
    }
    /// Shortlist using Hamming distance before full cosine reranking.
    pub fn binary(mut self, column: &'a str, n: usize) -> Self {
        self.binary = Some((column, n));
        self
    }
    /// SQL equality applied after fusion and before the final limit.
    pub fn filter(mut self, column: &'a str, value: Value) -> Self {
        self.filter = Some((column, value));
        self
    }
    /// Configure RRF smoothing and lexical/vector weights.
    pub fn fusion(mut self, constant: f64, lexical: f64, vector: f64) -> Self {
        self.constant = constant;
        self.weights = [lexical, vector];
        self
    }
    /// Execute one parameterized SQL statement with both extensions registered.
    /// # Errors
    /// Unknown functions, invalid arguments or query failure.
    pub fn search<S: LockableStore + WritablePageStore, J: JournalStore>(
        &self,
        db: &mut Database<S, J>,
        text: &str,
        embedding: &[u8],
        k: usize,
    ) -> Result<Vec<HybridHit>, Error> {
        use Value::{Blob, Integer as I, Real, Text};
        ident(self.table)?;
        if k == 0 || self.depth == 0 {
            return Err(invalid("expected positive limits"));
        }
        let mut args = vec![
            Text(self.index.into()),
            Text(text.into()),
            I(size(self.depth)?),
            Text(self.table.into()),
            Text(self.column.into()),
            Blob(embedding.into()),
        ];
        let vector = if let Some((column, n)) = self.binary {
            args.extend([Text(column.into()), I(size(n)?)]);
            "vec_rerank(?4,?5,?6,?3,?7,?8,'bit')"
        } else {
            "vec_search(?4,?5,?6,?3)"
        };
        let base = args.len();
        args.extend([
            Real(self.constant),
            Real(self.weights[0]),
            Real(self.weights[1]),
        ]);
        let filter = if let Some((col, value)) = &self.filter {
            ident(col)?;
            args.push(value.clone());
            format!("WHERE d.\"{col}\"=?{}", args.len())
        } else {
            String::new()
        };
        args.push(I(size(k)?));
        let sql = format!(
            r#"WITH lex AS (
            SELECT rowid AS lid,score,row_number() OVER(ORDER BY score DESC,rowid) AS lr
            FROM bm25_search(?1,?2,?3)
        ), semantic AS (
            SELECT rowid AS vid,distance,row_number() OVER(ORDER BY distance,rowid) AS vr
            FROM {vector}
        )
        SELECT d.rowid,rrf_score(lex.lr,semantic.vr,?{},?{},?{}) AS fused,lex.score,semantic.distance
        FROM lex FULL OUTER JOIN semantic ON lex.lid=semantic.vid
        JOIN "{}" AS d ON d.rowid=coalesce(lex.lid,semantic.vid)
        {filter} ORDER BY fused DESC,d.rowid LIMIT ?{}"#,
            base + 1,
            base + 2,
            base + 3,
            self.table,
            args.len()
        );
        let mut stmt = db.prepare(&sql)?;
        stmt.bind_values(&args)?;
        let opt = |v: &Value| match v {
            Real(n) => Ok(Some(*n)),
            Value::Null => Ok(None),
            _ => Err(invalid("invalid score")),
        };
        db.query_prepared(&mut stmt)?
            .rows
            .iter()
            .map(|r| {
                let [I(rowid), Real(rrf_score), bm, vec] = r.as_slice() else {
                    return Err(invalid("invalid hybrid row"));
                };
                Ok(HybridHit {
                    rowid: *rowid,
                    rrf_score: *rrf_score,
                    bm25_score: opt(bm)?,
                    vec_distance: opt(vec)?,
                })
            })
            .collect()
    }
}
