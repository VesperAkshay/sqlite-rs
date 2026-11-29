# Phase 1 — Primitive types and deterministic utilities

## Scope
Start with stable, isolated foundations: SQLite storage classes, result codes, byte-order helpers, varints, UTF-8 helpers, hashing and bit-vector primitives. Do not begin pager, B-tree, parser, or VDBE work in this phase.

## Implemented scaffold
- `sqlite-types::Value`: NULL, INTEGER, REAL, TEXT, BLOB.
- `sqlite-types::ErrorCode`: initial public numeric-code subset.
- `sqlite-core`: crate identity only.

## Required tests before gate
- Storage-class identity and NULL semantics.
- Error-code numeric parity against SQLite public headers.
- Varint round-trip and boundary vectors from upstream tests.
- UTF-8 edge cases and malformed input policy.
- Endianness and integer boundary vectors.
- Differential checks against the C reference implementation where applicable.

## Acceptance gate
All workspace tests, formatting and Clippy pass; every implemented primitive has boundary tests; source-derived constants cite the pinned upstream revision. This phase is not complete merely because the scaffold compiles.
