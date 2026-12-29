# Full-text and hybrid search

Register `sqlite_fts::register(&mut db)?` on each search connection. The
[crate example](../crates/sqlite-fts/README.md) shows how to create an index.
Choose a main-schema rowid table with a stable `INTEGER PRIMARY KEY` and
TEXT or NULL fields. Avoid shadowing the implicit `rowid`. Use ASCII letters,
digits and underscores for names, beginning with a letter or underscore.

## One index, five ordinary tables

For `FtsConfig::new("manual", "docs", &["title", "body"])` the prefix is
`_fts_manual_`. Standard SQLite tools can read all five tables.

| Suffix | Contents |
| --- | --- |
| `meta` | Source table, ordered fields, tokenizer, document count N and total tokens |
| `docs` | Document rowid and token count, including zero-token documents |
| `postings` | One entry per term and document with frequency, positions and document length |
| `terms` | Term primary key and synchronized document frequency |
| `pending` | Dirty rowids recorded by ordinary AFTER INSERT, UPDATE and DELETE triggers |

Positions are ascending zero-based little-endian u32 values. A one-position
gap between fields prevents a phrase from crossing their boundary. The
covering `seek` index starts with `(term, doc_id)` and includes frequency,
length and positions. The `reverse` index supports removal by document ID.
`TvfContext::scan_index_eq` seeks a leading key tuple. `scan_index_prefix`
seeks an ascending BINARY text lower bound and stops at the first nonmatch.
`scan_projected` and `lookup_projected` borrow stored fields for one callback.
Selecting a virtual generated column uses normal row evaluation.

After plain DML, a read deduplicates the visible pending IDs, removes their
old lengths from the corpus statistics and retokenizes their current values.
It ignores stale postings for those IDs. Each list's resulting size gives
the live document frequency. This includes uncommitted writes and requires
no writes during search. Rollback also rolls back the trigger log.

Run `index.sync(&mut db)?` after a committed batch. It replaces affected
postings and lengths, adjusts term frequencies and totals, and drains the log
in one transaction. The longer the pending log, the more work each search
does. `rebuild` replaces all entries and `drop` removes the index and triggers.
Recreate the index after renaming indexed fields or the source table. Rebuild
if an external operation changes implicit rowids or bypasses triggers.
Large builds need space for a full write transaction and the selected text
in memory. The benchmark sets a 32,768-page cache.

## Query and scores

```sql
SELECT d.title, h.score,
       fts_snippet(d.body, ?1, '[', ']', '…', 24) AS excerpt
FROM bm25_search('manual', ?1, 10, 1.2, 0.75) AS h
JOIN docs AS d ON d.rowid = h.rowid
ORDER BY h.score DESC, h.rowid;
```

The Standard tokenizer lowercases Unicode alphanumeric runs. Code also
splits lower-to-uppercase transitions. Porter stems English ASCII words
after Standard tokenization. Set `config.tokenizer` before creation.
Space-separated words use OR. Explicit uppercase AND binds within OR groups.
Use `rust AND "query plan"`, `rust*`, `rust NOT async` or `rust -async`.
Exclusions apply to their conjunction. Negative-only groups return no hits.
Quoted phrases match contiguous normalized tokens. Prefix expansion uses
normalized terms. Punctuation separates words. Parenthesized logic and
field selectors are outside this grammar.

For each matching term, with document length L and average length A,

```text
idf = ln(1 + (N - df + 0.5) / (df + 0.5))
score = idf * tf * (k1 + 1) / (tf + k1 * (1 - b + b * L / A))
```

Defaults are `k1 = 1.2` and `b = 0.75`. Scores sum matched positive terms.
Higher is better, the opposite sign convention from SQLite FTS5's bm25.
Ties favor smaller rowids. Ranking uses a bounded heap of K hits and
in-memory posting lists and score maps proportional to matching documents.

`fts_highlight(text, query, open_tag, close_tag)` and `fts_snippet(text,
query, open_tag, close_tag, ellipsis, max_tokens)` preserve source spelling.
Both use Standard tokenization. The snippet centers near the first match.
Escape untrusted content before displaying it as HTML.

## Hybrid retrieval

Register `sqlite_vec::register(&mut db)?` too. Use the same rowids for both
signals. The following single statement binds a text query and an f32 BLOB.

```sql
WITH lex AS (
  SELECT rowid AS lid, score,
         row_number() OVER (ORDER BY score DESC, rowid) AS lr
  FROM bm25_search('manual', ?1, 50)
), semantic AS (
  SELECT rowid AS vid, distance,
         row_number() OVER (ORDER BY distance, rowid) AS vr
  FROM vec_search('docs', 'embedding', ?2, 50)
)
SELECT coalesce(lid, vid) AS id, rrf_score(lr, vr) AS fused, score, distance
FROM lex FULL OUTER JOIN semantic ON lid = vid
ORDER BY fused DESC, id LIMIT 10;
```

`rrf_score(rank1, rank2 [, constant [, weight1 [, weight2]]])` sums
`weight / (constant + rank)` for each present one-based rank. A NULL rank
contributes zero. The constant defaults to 60 and both weights to 1.

```rust
let hits = sqlite_fts::HybridSearch::new("manual", "docs", "embedding")
    .depth(50)
    .binary("bits", 200)
    .filter("tenant", sqlite_core::Value::Integer(7))
    .search(&mut db, "rust transaction", query.as_bytes(), 10)?;
```

The optional binary stage selects 200 candidates and reranks them by full
cosine. Without it, the vector branch uses exact cosine. A metadata equality
filter applies to the fused shortlist before the final limit. Increase depth
for selective filters. A filter can return fewer than K hits.

Run `cargo run --release --locked --offline -p sqlite-rs-fts --example fts_bench`
for 10,000 synthetic developer-document excerpts with 384-dimensional
vectors. The example times index creation separately, then reports the
median of seven warm queries on a memory VFS. Use a representative corpus
to assess search quality and latency for a deployment.
