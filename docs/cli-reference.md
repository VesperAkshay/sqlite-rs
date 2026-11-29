# `sqlite-rs` CLI Reference

`sqlite-rs` (built from the `sqlite-cli` crate) is a thin command-line shell and batch SQL runner built directly over `sqlite-core`.

## Synopsis

```text
sqlite-rs [OPTIONS] [DATABASE] [SQL...]
```

- `DATABASE` defaults to `:memory:` when omitted. Passing a filesystem path opens an existing database or creates a new 4096-byte-page database (unless `--readonly` is set).
- Optional positional `SQL...` chunks execute sequentially (prefix with `.` to run a dot command inline).

## Options

| Flag | Description |
|---|---|
| `--readonly`, `-readonly` | Open an existing database file in read-only mode (refuses creates, writes, or hot-journal modification). |
| `--mode <MODE>`, `--mode=<MODE>` | Set output format: `table` (default), `column`, `csv`, `json`, `list`. |
| `--headers <on\|off>`, `-header`, `-noheader` | Enable or disable column headers in `table`, `column`, `csv`, and `list` modes (default: `on`). |
| `--nullvalue <STRING>` | Override string rendered for `NULL` in non-JSON modes (`table` defaults to `"NULL"`; `column`/`csv`/`list` default to `""`). |
| `--blob-mode <MODE>`, `--blob-mode=<MODE>` | Render `BLOB` values as `hex` (`X'...'`, default), `base64`, `utf8`, or `summary` (`<blob N bytes>`). |
| `--stats` | Print engine execution metrics (`table_pages_visited`, `index_pages_visited`, `overflow_pages_read`, `rows_examined`, `rows_returned`, `sort_comparisons`, `cache_hits`, `cache_misses`) after each query. |
| `-f, --file, --script <FILE>` | Execute SQL statements and dot commands from `FILE` in non-interactive batch mode and exit. |
| `-h, --help` | Print usage information and exit. |
| `-V, --version` | Print engine version identity and exit. |

## Dot Commands

| Command | Description |
|---|---|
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

## Interactive REPL & Batch Behavior

- **Prompts**:
  - `sqlite-rs> ` — top-level ready prompt
  - `   ...> ` — multi-line SQL continuation (quote- and comment-aware semicolon detection)
  - `sqlite-rs*> ` — open transaction (`BEGIN;` until `COMMIT;` or `ROLLBACK;`)
- **Diagnostics**: SQL syntax errors report 1-based line/column positions with a caret snippet pointing to the error token.
- **Exit codes**: Returns `0` on clean exit/completion; returns `1` on invalid CLI arguments, I/O errors, or SQL/dot-command errors in batch, `-f`, or positional modes.
