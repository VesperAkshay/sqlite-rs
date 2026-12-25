# Storage and File Format

`sqlite-rs` implements SQLite's standard on-disk Format 3 layout directly in `sqlite-rs-types`, `sqlite-rs-storage`, `sqlite-rs-pager`, and `sqlite-rs-journal`.

## Database File Header (Page 1, Bytes 0–99)

- **Magic string**: `"SQLite format 3\0"` (16 bytes).
- **Page size**: Big-endian `u16` (`512..=32768`, power of two; `1` encodes `65536`), usable size = `page_size - reserved_bytes`.
- **Journal mode fields**: Write/read version = `1` (`DELETE` rollback journal) or `2` (`WAL` mode); read-only handles tolerate versions `> 2`.
- **Header counters & metadata**: File change counter (`24..28`), authoritative page count (`28..32`), first freelist trunk page (`32..36`), total freelist page count (`36..40`), schema cookie (`40..44`), schema format `4` (`44..48`), UTF-8 encoding `1` (`56..60`; UTF-16 `2`/`3` databases are rejected without on-disk modification), signed `user_version` (`60..64`), signed `application_id` (`68..72`), and `version_valid_for` (`92..96`).
- On `VACUUM`, `change_counter` and `schema_cookie` increment cleanly (`wrapping_add(1)`), `version_valid_for` (`92..96`) is synced with `change_counter`, freelist fields (`32..40`) are zeroed, and `auto_vacuum` header fields (`52..56` largest root page and `64..68` incremental vacuum) are updated/rebuilt according to the active `PRAGMA auto_vacuum` mode (`NONE` / `FULL` / `INCREMENTAL`).
- On page 1, B-tree page content begins immediately at byte offset `100` (`sqlite_schema` root table).

## B-Tree Pages, Overflow & Short-Record `DEFAULT`s

`sqlite_types::btree` supports all four standard SQLite B-tree page types:

- `0x0D` — Leaf table page (`rowid` + record payload, sorted by `rowid`)
- `0x05` — Interior table page (left child `u32` + separator `rowid` varint, plus rightmost child in header)
- `0x0A` — Leaf index page (index key payload including trailing `rowid`)
- `0x02` — Interior index page (left child `u32` + index key payload, plus rightmost child in header)

Cells exceeding local inline thresholds (`X` / `M` formulas matching SQLite) spill remainder bytes into singly-linked **overflow page chains** (`4`-byte big-endian next page ID, `0` terminates). Cycle detection bounds traversal against corrupt page graphs.

When `ALTER TABLE ... ADD COLUMN ... DEFAULT <const>` appends columns without rewriting existing table records, older rows physically contain fewer record columns than `TableSchema::columns`. On decode/projection, omitted trailing columns automatically resolve to the column's schema `DEFAULT` (signed integers/floats, text strings, `X'...'` blobs, or `NULL`).

## Multi-Trunk Freelist & Page Reuse

Freed table B-tree, index B-tree, and overflow pages (from `DELETE`, `DROP TABLE`, `DROP INDEX`, or tree shrinkage) are linked into SQLite Format 3 **freelist trunk/leaf chains** anchored at header offsets `32..36` (first trunk page) and `36..40` (total freelist count):

- Each trunk page stores `[next_trunk: u32, leaf_count: u32, leaf_page_ids: [u32; leaf_count]]`.
- When committing new allocations, the pager reuses leaf pages from existing trunks (and pops empty trunks once drained) before allocating new pages past EOF.
- `VACUUM` eliminates fragmented freelist chains and shrinks the physical file via `truncate_pages`.

## Rollback Journal (`DELETE` Mode)

- Journal path: `<db_path>-journal`.
- **Journal header** (padded to `sector_size`, default `4096` / `512`): magic (`0xD9, 0xD5, 0x05, 0xF9, 0x20, 0xA1, 0x63, 0xD7`), record count, random `nonce`, `initial_db_pages` count, `sector_size`, `page_size`.
- **Journal records**: 4-byte page number + raw original page bytes + 4-byte cumulative checksum seeded with `nonce`.
- During commit, `Pager::execute_mutations` and `VACUUM` write and sync all pre-images to the rollback journal before modifying or truncating the database file, removing the journal only after database pages are flushed and synced.
- **Post-truncation recovery**: If a crash occurs after a shrinking `VACUUM` truncates the file, `recover_hot_journal` inspects `initial_db_pages` in the journal header, grows the store back to `initial_db_pages` via `allocate_pages` before replaying records, and restores Page 1 last.

## Multi-file commits

When a SQL transaction changes at least two native `DELETE` databases, the coordinator creates a unique decision file beside the first participant. Its name ends in `-mjHHHHHH9HH`, with hexadecimal digits in place of `H`. It contains the absolute UTF-8 rollback journal filenames, each terminated by a zero byte. A single modified file follows the normal commit path.

1. Create the super-journal before recording a reference to it. Sync the file and parent directory when synchronization is enabled.
2. Append the reserved page number `0x40000000 / page_size + 1` to each child journal, followed by the UTF-8 super-journal name, its big-endian 32-bit byte length, a big-endian 32-bit wrapping sum of C `char` values and the eight journal magic bytes. Readers accept signed and unsigned byte sums. Finalize the child journal and flush that database under its synchronous policy. Keep all writer locks through the decision.
3. Unlink the super-journal to commit the group. `EXTRA` also requests a directory sync after unlink. Cleanup of the individual journals is best effort because the decision has already been made.

Recovery replays a valid child journal while its referenced decision file exists. The last recovering participant can remove that file once all listed journals are gone. If the decision file is absent, recovery discards the stale child journal and keeps the new pages. Failure to check existence propagates as an I/O error.

Only native rollback journals participate. TEMP and in-memory databases have connection-local state. WAL and virtual filesystem commits are independent, so a crash during a mixed commit can leave different files at different commit boundaries. `synchronous=OFF` weakens power-loss protection. The `crash_boundary` test terminates a subprocess immediately before and after unlink, then checks the files with both engines.

## Write-Ahead Log (`WAL` Mode)

- WAL path: `<db_path>-wal` (plus sidecar lock `<db_path>-wal-lck` for pure-Rust `std` coordination without `unsafe` `-shm` mmap).
- **WAL header** (32 bytes): magic (`0x377F0682` LE / `0x377F0683` BE), format version `3007000`, `page_size`, `checkpoint_seq`, salt-1/salt-2, and cumulative header checksum.
- **WAL frames**: 24-byte frame header (page number, commit-size `db_pages`, salt-1/salt-2, cumulative frame checksum) followed by `page_size` bytes.
- Supports MVCC snapshot reads via `WalIndex`, `PRAGMA wal_checkpoint(PASSIVE | FULL | RESTART | TRUNCATE)`, and `PRAGMA wal_autocheckpoint`.

## Durability & `PRAGMA synchronous`

| Mode | `DELETE` Journal Mode | `WAL` Mode |
| --- | --- | --- |
| `OFF` (`0`) | Skips journal/DB file syncs and parent-directory `fsync`. | Skips `-wal` commit syncs, dir syncs, and checkpoint syncs. |
| `NORMAL` (`1`) | Syncs `-journal` and `.db`; skips parent-directory `fsync` on journal creation/deletion. | Skips per-commit `-wal` syncs and dir syncs; syncs `-wal` before checkpoint copy-back and `.db` after copy-back before WAL reset. |
| `FULL` (`2`, default) | Syncs `-journal`, parent directory on journal creation, and `.db`; skips post-unlink dir sync. | Syncs `-wal` on every commit (plus parent directory once on initial `-wal` creation) and on checkpoints. |
| `EXTRA` (`3`) | Everything in `FULL`, plus parent-directory `fsync` immediately after unlinking `-journal` on commit (non-fatal after the commit point). | Identical to `FULL`. |

- **Unix parent-directory `fsync`:** `sqlite_storage::sync_parent_dir` opens the parent directory (mapping `None` or empty `""` to `.`) and calls `sync_all()` on disk-backed databases (never on `:memory:`) at brand-new `.db` creation (`DatabaseFile::create`), new `-journal` creation (`FULL`/`EXTRA`), post-unlink `-journal` removal (`EXTRA`), and new `-wal` creation (`FULL`/`EXTRA`).
- **Windows:** `sync_parent_dir` is an intentional no-op because Windows does not support `FlushFileBuffers` on directory handles and `File::open(dir)` returns `ERROR_ACCESS_DENIED`, matching SQLite's Windows VFS (`os_win.c`).
- **Post-commit error rule:** Once the commit point has been crossed (`-journal` unlinked or WAL commit frame durably synced), post-commit cache/snapshot refresh failures (including `DELETE` + `EXTRA` post-unlink `sync_dir`) invalidate cached state without returning `Err` to the caller.

## System Tables

- `sqlite_schema`: Stores `CREATE TABLE`, `CREATE INDEX`, `CREATE VIEW`, `CREATE TRIGGER`, and `sql IS NULL` `sqlite_autoindex_*` definitions at root page 1.
- `sqlite_sequence`: Stores `(name, seq)` counters for `INTEGER PRIMARY KEY AUTOINCREMENT` tables.
- `sqlite_stat1`: Populated by `ANALYZE` with space-separated equality/distinct estimate strings `(tbl, idx, stat)` and kept synchronized across `DROP`, `ALTER TABLE RENAME`, and `VACUUM`.

## Snapshot copies and resizing

The writer stores `3054001` (`00 2e 99 b1`) at offsets `96..100` in big-endian order. A rollback-mode page-size change journals the old image before installing the new geometry. Recovery of a different page size requires every original page, in order, with valid journal checksums.

`VACUUM INTO` rebuilds a compact shadow database in memory, sets both file format mode bytes to 1, then writes the result through the VFS under an exclusive destination lock. The source stays in a read transaction. The destination file and parent directory are synced. A write or sync failure triggers best-effort truncation and removal of a newly created output.

`Backup` preserves the source page layout. Each step checks page one, page count and the committed WAL read mark. A change discards staged pages and restarts the copy. The staging buffer can grow to the full database size. The last step uses the destination's journal or WAL commit path and advances its change counter and schema cookie. Dropping an incomplete copy leaves the destination untouched.

## Incremental record access

`Blob` reads a rowid table leaf and the record header to locate a field. Inline bytes are followed by overflow fragments with four-byte next-page pointers. The first seek to a distant offset must follow preceding links. The handle caches page numbers so later seeks can reuse the path. Record payloads are never assembled into a single buffer. The pager still caches pages and maintains transaction preimages.

Writes preserve field length and serial type. Views, WITHOUT ROWID tables, tables with generated columns, missing rows and non-string values cannot be opened. Writable handles reject indexed fields, expression indexes and enforced child foreign keys. Like SQLite, these byte patches bypass CHECK and trigger execution. A standalone handle commits on normal drop. Call `close()` to receive errors. Handles opened inside `with_transaction` share its commit and rollback.
