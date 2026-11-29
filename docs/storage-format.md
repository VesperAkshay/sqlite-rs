# Storage and File Format

`sqlite-rs` implements SQLite's standard on-disk Format 3 layout directly in `sqlite-types`, `sqlite-storage`, `sqlite-pager`, and `sqlite-journal`.

## Database File Header (Page 1, Bytes 0–99)

- **Magic string**: `"SQLite format 3\0"` (16 bytes).
- **Page size**: Big-endian `u16` (`512..=32768`, power of two; `1` encodes `65536`), usable size = `page_size - reserved_bytes`.
- **Journal mode fields**: Write/read version = `1` (legacy rollback journal).
- **Header counters**: File change counter (`24..28`), authoritative page count (`28..32`), schema cookie (`40..44`), schema format `4` (`44..48`), UTF-8 encoding `1` (`56..60`), version-valid-for (`92..96`).
- On page 1, B-tree page content begins immediately at byte offset `100` (`sqlite_schema` root table).

## B-Tree Pages & Overflow

`sqlite-types::btree` supports all four standard SQLite B-tree page types:

- `0x0D` — Leaf table page (`rowid` + record payload, sorted by `rowid`)
- `0x05` — Interior table page (left child `u32` + separator `rowid` varint, plus rightmost child in header)
- `0x0A` — Leaf index page (index key payload including trailing `rowid`)
- `0x02` — Interior index page (left child `u32` + index key payload, plus rightmost child in header)

Cells exceeding local inline thresholds (`X` / `M` formulas matching SQLite) spill remainder bytes into singly-linked **overflow page chains** (`4`-byte big-endian next page ID, `0` terminates). Cycle detection bounds traversal against corrupt page graphs.

## Freelist Maintenance

Freed B-tree and overflow pages are linked into SQLite's **freelist trunk/leaf** structure anchored in database header offsets `32..36` (first trunk page) and `36..40` (total freelist count), and reclaimed on subsequent allocations.

## Rollback Journal (`DELETE` Mode)

- Journal path: `<db_path>-journal`.
- **Journal header** (padded to `sector_size`, default `4096` / `512`): magic (`0xD9, 0xD5, 0x05, 0xF9, 0x20, 0xA1, 0x63, 0xD7`), record count, random `nonce`, initial DB page count, sector size, page size.
- **Journal records**: 4-byte page number + raw original page bytes + 4-byte cumulative checksum seeded with `nonce`.
- During commit, `Pager::execute_mutations` syncs the rollback journal before writing modified pages to the database file and removes the journal after syncing the database file.

## System Tables

- `sqlite_schema`: Stores `CREATE TABLE` and `CREATE INDEX` definitions at root page 1.
- `sqlite_stat1`: Populated by `ANALYZE` with space-separated equality/distinct estimate strings `(tbl, idx, stat)`.
