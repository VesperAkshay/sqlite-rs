# SQLite Reference Test Fixtures

Read-only SQLite 3.55.0 format-3 database fixtures used by unit and integration tests across the `sqlite-rs` workspace (`9.7 KiB` total):

- `record-oracle.db` (`1,024` bytes): Single 512-byte leaf table page database.
- `multi-page-oracle.db` (`4,096` bytes): Multi-level interior + leaf table B-tree (`8` pages, 512-byte page size).
- `overflow-oracle.db` (`4,608` bytes): Overflow payload chains across multiple 512-byte pages (`9` pages).
