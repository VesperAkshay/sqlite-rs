# `sqlite-rs` CLI Reference

`sqlite-rs` (built from the `sqlite-rs-cli` crate) is a thin command-line shell and batch SQL runner built directly over `sqlite-rs-core`.

## Synopsis

```text
sqlite-rs [OPTIONS] [DATABASE] [SQL...]
```

- `DATABASE` defaults to `:memory:` when omitted. Passing a filesystem path opens an existing database or creates a new 4096-byte-page database (unless `--readonly` is set).
- Optional positional `SQL...` chunks execute sequentially (prefix with `.` to run a dot command inline).

## Options

Long options with arguments accept both `--flag value` and `--flag=value`.

| Flag | Description |
|---|---|
| `--cmd COMMAND` | Run SQL or a dot command before the script or other input. Repeat for multiple commands. |
| `--separator STRING` | Set the field separator for list output, CSV output and delimited imports. |
| `--readonly`, `-readonly` | Open an existing database file in read-only mode (refuses creates, writes, mutating `PRAGMA`s, `VACUUM`, or hot-journal modification). |
| `--mode <MODE>`, `--mode=<MODE>` | Set output format: `table` (default), `column`, `csv`, `json`, `list`. |
| `--headers <on\|off>`, `-header`, `-noheader` | Enable or disable column headers in `table`, `column`, `csv`, and `list` modes (default: `on`). |
| `--nullvalue <STRING>` | Override string rendered for `NULL` in non-JSON modes (`table` defaults to `"NULL"`; `column`/`csv`/`list` default to `""`). |
| `--blob-mode <MODE>`, `--blob-mode=<MODE>` | Render `BLOB` values as `hex` (`X'...'`, default), `base64`, `utf8`, or `summary` (`<blob N bytes>`). |
| `--stats` | Print engine execution metrics (`table_pages_visited`, `index_pages_visited`, `overflow_pages_read`, `rows_examined`, `rows_returned`, `sort_comparisons`, `cache_hits`, `cache_misses`) after each query. |
| `-f, --file, --script <FILE>` | Execute SQL statements and dot commands from `FILE` in non-interactive batch mode and exit. |
| `-h, --help` | Print usage information and exit. |
| `-V, --version` | Print engine version identity and exit. |

## Dot Commands

Run file transfers outside explicit transactions. `--csv` accepts quoted commas, doubled quotes and embedded newlines. `--ascii` uses ASCII unit and record separators. Import reads the file into memory and rolls back on malformed records, column-count errors or constraint violations.

| Command | Description |
|---|---|
| `.backup [SCHEMA] FILE` | Copy committed pages, including WAL frames, to FILE. Defaults to main. |
| `.dump [PATTERN]` | Write main-schema SQL, optionally filtering names with a LIKE pattern. Generated values are recomputed on restore. |
| `.import [--csv or --ascii] [--skip N] FILE TABLE` | Load UTF-8 records atomically. After skipping N records, use the first record as column names for a new table. Existing tables receive all remaining records. |
| `.separator STRING` | Set the delimiter for list and CSV output and default delimited import. |
| `.help` | Show available dot commands. |
| `.tables [PATTERN]` | List tables matching optional case-insensitive substring `PATTERN`. |
| `.schema [TABLE]` | Print `CREATE TABLE` / `CREATE INDEX` SQL statements (optionally filtered to `TABLE`). |
| `.indexes [TABLE]` | List indexes with indexed columns and `UNIQUE` / `DESC` annotations. |
| `.mode [MODE]` | Switch output mode or display the active mode. |
| `.headers on\|off` | Toggle column header display. |
| `.nullvalue [STRING]` | Set or inspect the custom `NULL` representation string. |
| `.blobmode [MODE]` | Set or inspect the `BLOB` rendering mode (`hex`, `base64`, `utf8`, `summary`). |
| `.stats [on\|off]` | Display last-query metrics and loaded `sqlite_stat1` stats, or toggle per-query `--stats`. |
| `.history` | Display numbered SQL statements and dot commands from the current session. |
| `.read FILE` | Execute SQL and dot commands from `FILE` (disallowed inside an open transaction). |
| `.quit`, `.exit` | Exit the shell (rolls back any uncommitted REPL transaction). |

## DDL, Diagnostic `PRAGMA`, and `VACUUM` Examples

- **Schema evolution**:
  ```sh
  sqlite-rs app.db "ALTER TABLE items ADD COLUMN archived INT DEFAULT 0; ALTER TABLE items RENAME COLUMN title TO label; DROP INDEX IF EXISTS idx_old;"
  ```
- **Schema & header inspection (`PRAGMA`)**:
  ```sh
  sqlite-rs --mode table app.db "PRAGMA table_info(items); PRAGMA index_list(items); PRAGMA page_size; PRAGMA freelist_count; PRAGMA user_version = 2; PRAGMA integrity_check;"
  ```
  `PRAGMA` query results respect `--mode`, `--headers`, `--nullvalue`, and `--blob-mode`, and read-only `PRAGMA`s work under `--readonly`.
- **Database compaction (`VACUUM`)**:
  ```sh
  sqlite-rs app.db "VACUUM;"
  ```
  `VACUUM` requires a writable disk database outside any active `BEGIN` transaction; running `VACUUM` on `:memory:`, under `--readonly`, or mid-transaction fails cleanly (exit status `1` in non-interactive mode).

## Interactive REPL & Batch Behavior

- **Prompts**:
  - `sqlite-rs> ` — top-level ready prompt
  - `   ...> ` — multi-line SQL continuation (quote- and comment-aware semicolon detection)
  - `sqlite-rs*> ` — open transaction (`BEGIN;` until `COMMIT;` or `ROLLBACK;`)
- **Diagnostics**: SQL syntax errors report 1-based line/column positions with a caret snippet pointing to the error token.
- **Exit codes**: Returns `0` on clean exit/completion; returns `1` on invalid CLI arguments, I/O errors, or SQL/dot-command errors in batch, `-f`, or positional modes.
