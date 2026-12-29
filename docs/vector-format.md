# Vectors in SQLite Format 3

`sqlite_vec::register(&mut db)?` installs 15 deterministic scalars and two table
functions on one connection. All data lives in ordinary table records. A
reader without this extension can inspect or export plain BLOBs with
`length`, `hex` or its normal BLOB API. Schema expressions that call vector
functions require registration on every connection that evaluates them.
For maximum portability store computed values as regular columns.

## Binary layout

All vectors are nonempty. Use a single encoding and dimension per column.

| Rust type | Stored bytes for D dimensions | Layout |
| --- | ---: | --- |
| `VectorF32` | 4D | Consecutive little-endian IEEE 754 binary32 components. No header. NaN and infinities are errors. |
| `VectorI8` | 16 + D | Bytes 0–7 are `01 00 C0 7F 49 38 56 31`. Bytes 8–15 are a little-endian binary64 scale. Remaining bytes are signed two's-complement levels from −127 through 127. |
| `VectorBit` | D / 8 | D must be divisible by eight. Component i occupies bit `i % 8` in byte `i / 8`, least significant bit first. |

The i8 prefix starts with a reserved NaN followed by ASCII `I8V1`, so it cannot
collide with a valid finite f32 vector. Divide the maximum absolute component
by 127 to get the scale, or use 1 for all zeros. Round each scaled component
to the nearest integer, breaking ties away from zero. Multiply by the scale
to reconstruct approximate components. The accepted scale range is the
smallest positive f32 subnormal through the largest finite f32, both divided
by 127. Binary quantization sets a bit exactly when the component is positive.
Raw binary data has no tag. Use `8 * length(bits)` for its dimension.

## SQL

```sql
CREATE TABLE docs(id INTEGER PRIMARY KEY, category TEXT, embedding BLOB);
INSERT INTO docs VALUES
  (1, 'guide', vec_f32('[1,0,0,0,0,0,0,0]')),
  (2, 'note',  vec_f32('[0,1,0,0,0,0,0,0]'));

SELECT d.id, s.distance
FROM vec_search('docs', 'embedding', vec_f32('[1,1,0,0,0,0,0,0]'),
                10, 'cosine', 'category = ''guide''') AS s
JOIN docs AS d ON d.id = s.rowid
ORDER BY s.distance, d.id;
```

- `vec_f32`, `vec_i8` and `vec_bit` parse a JSON number array or validate an
  existing BLOB of the requested encoding. `vec_quantize_i8` converts packed
  f32. `vec_quantize_bit` accepts either dense encoding.
- `vec_dim`, `vec_norm` and `vec_to_json` operate on dense vectors (f32 or i8).
  `vec_normalize` returns packed f32 and leaves a zero vector unchanged.
- `vec_distance_cosine` returns one minus cosine similarity, or 1 if either
  norm is zero. `vec_distance_l2` and `vec_distance_l2_sq` give Euclidean and
  squared Euclidean distance. `vec_dot` returns the inner product and
  `vec_distance_dot` negates it for ascending ranking. Dense arguments can
  mix f32 and i8. `vec_distance_hamming` counts differing bits in equal-length
  BLOBs. Scalars propagate SQL NULL. Dimension mismatches raise errors.

`vec_search(table, column, query_blob, k [, metric [, filter]])` defaults to
`cosine`. Other metrics are `l2`, `dot` and `hamming`. K is a positive integer.
The filter accepts one literal equality such as `tenant = 7` or
`category = 'guide'`. It matches integer or text values of the same type,
with case-sensitive text and no embedded quotes. Filtering happens before
scoring. An outer SQL WHERE filters the already ranked results. Table and
column names are literal catalog lookups. No argument is executed as SQL.

Search skips NULL vectors, visits each qualifying vector once and returns
`(rowid, distance)` in ascending distance and rowid order. A max-heap keeps
at most K hits. Selection costs O(N log K) plus distance computation.
The scan borrows the vector and optional filter field from each record.
Reranking projects the full vector only for shortlisted rowids. The pager may
still read overflow pages. Requesting virtual fields requires row evaluation.

## Snapshot and reranking

`TableValuedFn::open` receives evaluated arguments and a temporary
`TvfContext`. Its `column_index`, `scan` and `lookup` methods use the prepared
schema and the statement's active transaction reader. They support ordinary
main-schema rowid tables. Views, CTEs, attached databases and WITHOUT ROWID
tables are outside this interface. A scan checks interrupts, progress and
row limits. Only owned results can outlive the callback.

`search_top_k(&mut db, "docs", "embedding", &query, 10, None)` returns exact
cosine hits. For two-stage retrieval, store `vec_quantize_bit(embedding)`
in a `bits` column and pass `Some(Candidates::Bit("bits", 100))`. Alternatively
use `Candidates::I8("tiny", 100)` with `vec_quantize_i8`. The helper binds
parameters to `vec_rerank(table, full_column, f32_query, k, candidate_column,
shortlist_size, kind)`. The kind is `bit` or `i8`. The shortlist must be at
least K. Keep both columns synchronized. Hamming or i8 cosine selects
candidates, then rowid lookups rescore them with full cosine in the same
snapshot. The shortlist can miss true neighbors. Measure recall on your data.

## Reproduce the baseline

Run `cargo run --release --locked --offline -p sqlite-rs-vec --example vec_bench`.
The example reports median latency over seven warm runs after one warmup.
A deterministic generator populates a memory VFS in 512-row batches with a
4,096-page cache. Timings exclude setup. Raw measurements include top-ten
selection. Prepared SQL joins the ten hits back to docs and checks f32 IDs
against the raw scan. For 10k × 384 the three encodings share a row.
