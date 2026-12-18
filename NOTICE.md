# Notices and Attribution

## `sqlite-rs` Original Implementation

All Rust crates in this repository (`sqlite-types`, `sqlite-storage`, `sqlite-pager`, `sqlite-journal`, `sqlite-core`, `sqlite-cli`, and `sqlite-sim`) are original `#![forbid(unsafe_code)]` Rust source code licensed under the [MIT License](LICENSE).

- **Third-party Rust dependencies**: None. `Cargo.lock` contains only the seven workspace crates and depends solely on the Rust standard library (`std`).

## Upstream SQLite Algorithmic & Format Provenance

`sqlite-rs` implements on-disk compatibility with SQLite Format 3 databases, rollback journals (`DELETE` mode), and write-ahead logs (`WAL` mode). Selected core database algorithms and binary invariants were informed by studying the public-domain SQLite 3.54.1 / 3.55.0 C source distribution (`sqlite-autoconf` / `tsrc`), specifically:

- **B-tree navigation, record comparison, and binary-search page layout**: `btree.c` (`sqlite3BtreeTableMoveto`, `sqlite3BtreeIndexMoveto`, `sqlite3BtreeUpdateMeta`) and `vdbeaux.c` (`vdbeRecordCompareDebug`, `sqlite3VdbeSerialGet`).
- **Pager cache validation, change-counter maintenance, and 5-state locking**: `pager.c` (`sqlite3PagerSharedLock`, `pager_write_changecounter`, `pager_incr_changecounter`).
- **On-disk Format 3 & rollback-journal structures**: SQLite 3 database header (`[0..100)`), interior/leaf B-tree page headers, varint and record serial types, overflow page chains, freelist trunks/leaves, and rollback-journal headers/nonces/checksums.

SQLite C source code and compiled SQLite artifacts are **public domain** and are **not** bundled or compiled into `sqlite-rs` binaries; the `sqlite3` CLI is used externally only as a development/test differential oracle. Three small read-only SQLite 3.55.0 test database fixtures (`record-oracle.db`, `multi-page-oracle.db`, `overflow-oracle.db`) are included under `tests/fixtures/` for workspace tests.
