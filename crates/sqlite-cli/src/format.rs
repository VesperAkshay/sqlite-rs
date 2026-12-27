//! Output formatting modes, NULL/BLOB rendering, and SQL error diagnostics.

use std::fmt::Write as _;

use sqlite_core::{EngineError, ExecutionStats, QueryResult, Value};

/// Output format selected via `--mode` or `.mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutputMode {
    /// ASCII box-drawn table (default).
    #[default]
    Table,
    /// Space-padded column view with dashed underline.
    Column,
    /// RFC-4180 comma-separated values.
    Csv,
    /// JSON array of row objects.
    Json,
    /// Pipe-delimited output matching SQLite `list` mode.
    List,
}

impl OutputMode {
    /// Parses a case-insensitive mode name.
    ///
    /// # Errors
    /// Returns a descriptive error string when `name` is not a recognized output mode.
    pub fn parse(name: &str) -> Result<Self, String> {
        match name.trim().to_ascii_lowercase().as_str() {
            "table" => Ok(Self::Table),
            "column" => Ok(Self::Column),
            "csv" => Ok(Self::Csv),
            "json" => Ok(Self::Json),
            "list" => Ok(Self::List),
            other => Err(format!(
                "unknown output mode '{other}' (expected table, column, csv, json, list)"
            )),
        }
    }

    /// Canonical lowercase name of this mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Column => "column",
            Self::Csv => "csv",
            Self::Json => "json",
            Self::List => "list",
        }
    }
}

/// Rendering format for `BLOB` values via `--blob-mode` or `.blobmode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BlobMode {
    /// Uppercase SQLite hex literal `X'AABB'` (default).
    #[default]
    Hex,
    /// Standard RFC-4648 Base64 encoding.
    Base64,
    /// Lossy UTF-8 string preview.
    Utf8,
    /// Compact byte-length placeholder `<blob N bytes>`.
    Summary,
}

impl BlobMode {
    /// Parses a case-insensitive BLOB display mode.
    ///
    /// # Errors
    /// Returns an error string when `name` is unrecognized.
    pub fn parse(name: &str) -> Result<Self, String> {
        match name.trim().to_ascii_lowercase().as_str() {
            "hex" => Ok(Self::Hex),
            "base64" => Ok(Self::Base64),
            "utf8" | "text" => Ok(Self::Utf8),
            "summary" => Ok(Self::Summary),
            other => Err(format!(
                "unknown blob mode '{other}' (expected hex, base64, utf8, summary)"
            )),
        }
    }

    /// Canonical lowercase name of this BLOB display mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hex => "hex",
            Self::Base64 => "base64",
            Self::Utf8 => "utf8",
            Self::Summary => "summary",
        }
    }
}

/// Cell rendering options applied by [`format_query_result_with`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderOptions {
    /// Whether column headers are displayed in tabular/CSV/list modes.
    pub headers: bool,
    /// Custom string used when formatting SQL `NULL` in non-JSON modes (`None` uses mode defaults).
    pub null_value: Option<String>,
    /// How `BLOB` values are rendered.
    pub blob_mode: BlobMode,
}

impl Default for RenderOptions {
    fn default() -> Self {
        Self {
            headers: true,
            null_value: None,
            blob_mode: BlobMode::Hex,
        }
    }
}

/// Formats a [`QueryResult`] according to `mode` and `headers`.
#[must_use]
pub fn format_query_result(result: &QueryResult, mode: OutputMode, headers: bool) -> String {
    let opts = RenderOptions {
        headers,
        ..RenderOptions::default()
    };
    format_query_result_with(result, mode, &opts)
}

/// Formats a [`QueryResult`] according to `mode` and [`RenderOptions`].
#[must_use]
pub fn format_query_result_with(
    result: &QueryResult,
    mode: OutputMode,
    opts: &RenderOptions,
) -> String {
    render_separated(result, mode, opts, None)
}
pub(crate) fn render_separated(
    result: &QueryResult,
    mode: OutputMode,
    opts: &RenderOptions,
    sep: Option<&str>,
) -> String {
    match mode {
        OutputMode::Table => format_table(result, opts),
        OutputMode::Column => format_column(result, opts),
        OutputMode::Csv => format_csv(result, opts, sep.unwrap_or(",")),
        OutputMode::Json => format_json(result, opts),
        OutputMode::List => format_list(result, opts, sep.unwrap_or("|")),
    }
}

/// Formats [`ExecutionStats`] for `.stats` or `--stats` output.
#[must_use]
pub fn format_execution_stats(stats: &ExecutionStats) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Execution metrics:");
    let _ = writeln!(out, "  table_pages_visited : {}", stats.table_pages_visited);
    let _ = writeln!(out, "  index_pages_visited : {}", stats.index_pages_visited);
    let _ = writeln!(out, "  overflow_pages_read : {}", stats.overflow_pages_read);
    let _ = writeln!(out, "  rows_examined       : {}", stats.rows_examined);
    let _ = writeln!(out, "  rows_returned       : {}", stats.rows_returned);
    let _ = writeln!(out, "  sort_comparisons    : {}", stats.sort_comparisons);
    let _ = writeln!(out, "  cache_hits          : {}", stats.cache_hits);
    let _ = write!(out, "  cache_misses        : {}", stats.cache_misses);
    out
}

/// Formats an [`EngineError`] with line/column source context and a caret when a `SqlError`
/// position is available.
#[must_use]
pub fn format_sql_diagnostic(sql: &str, err: &EngineError) -> String {
    let EngineError::Sql(sql_err) = err else {
        return err.to_string();
    };
    let clamped = sql_err.position.min(sql.len());
    let mut safe_offset = clamped;
    while safe_offset > 0 && !sql.is_char_boundary(safe_offset) {
        safe_offset -= 1;
    }

    let prefix = &sql[..safe_offset];
    let line_num = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let line_start = prefix.rfind('\n').map_or(0, |idx| idx + 1);
    let col_num = sql[line_start..safe_offset].chars().count() + 1;
    let line_end = sql[line_start..]
        .find('\n')
        .map_or(sql.len(), |rel| line_start + rel);
    let line_text = sql[line_start..line_end].trim_end_matches('\r');
    let line_label = line_num.to_string();
    let pad = " ".repeat(line_label.len());
    let caret_pad = " ".repeat(col_num.saturating_sub(1));

    format!(
        "SQL syntax error at line {line_num}, column {col_num} (byte {}): {}\n  {line_label} | {line_text}\n  {pad} | {caret_pad}^",
        sql_err.position, sql_err.message
    )
}

fn format_blob(bytes: &[u8], blob_mode: BlobMode) -> String {
    match blob_mode {
        BlobMode::Hex => format!("X'{}'", encode_hex(bytes)),
        BlobMode::Base64 => encode_base64(bytes),
        BlobMode::Utf8 => String::from_utf8_lossy(bytes).into_owned(),
        BlobMode::Summary => format!("<blob {} bytes>", bytes.len()),
    }
}

fn display_cell(val: &Value, default_null: &str, opts: &RenderOptions) -> String {
    let null_repr = opts.null_value.as_deref().unwrap_or(default_null);
    match val {
        Value::Null => null_repr.to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => sqlite_core::__internal::format_sqlite_real(*f),
        Value::Text(s) => s.clone(),
        Value::Blob(bytes) => format_blob(bytes, opts.blob_mode),
    }
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02X}");
    }
    out
}

fn encode_base64(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = chunk.get(1).copied().map_or(0, u32::from);
        let b2 = chunk.get(2).copied().map_or(0, u32::from);
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn compute_widths(result: &QueryResult, default_null: &str, opts: &RenderOptions) -> Vec<usize> {
    let mut widths: Vec<usize> = result.columns.iter().map(String::len).collect();
    for row in &result.rows {
        for (idx, val) in row.iter().enumerate() {
            let cell_len = display_cell(val, default_null, opts).chars().count();
            if idx < widths.len() && cell_len > widths[idx] {
                widths[idx] = cell_len;
            }
        }
    }
    widths
}

fn format_table(result: &QueryResult, opts: &RenderOptions) -> String {
    if result.columns.is_empty() {
        return String::new();
    }
    if result.rows.is_empty() && !opts.headers {
        return String::new();
    }

    let widths = compute_widths(result, "NULL", opts);
    let mut border = String::from("+");
    for w in &widths {
        border.push_str(&"-".repeat(w + 2));
        border.push('+');
    }

    let mut out = String::new();
    let _ = writeln!(out, "{border}");
    if opts.headers {
        out.push('|');
        for (col, w) in result.columns.iter().zip(&widths) {
            let _ = write!(out, " {col:<w$} |");
        }
        out.push('\n');
        let _ = writeln!(out, "{border}");
    }

    for row in &result.rows {
        out.push('|');
        for (val, w) in row.iter().zip(&widths) {
            let text = display_cell(val, "NULL", opts);
            let _ = write!(out, " {text:<w$} |");
        }
        out.push('\n');
    }
    out.push_str(&border);
    out
}

fn format_column(result: &QueryResult, opts: &RenderOptions) -> String {
    if result.columns.is_empty() {
        return String::new();
    }
    let widths = compute_widths(result, "", opts);
    let mut out = String::new();

    if opts.headers {
        for (idx, (col, w)) in result.columns.iter().zip(&widths).enumerate() {
            if idx > 0 {
                out.push_str("  ");
            }
            let _ = write!(out, "{col:<w$}");
        }
        out.push('\n');
        for (idx, w) in widths.iter().enumerate() {
            if idx > 0 {
                out.push_str("  ");
            }
            out.push_str(&"-".repeat((*w).max(1)));
        }
        if !result.rows.is_empty() {
            out.push('\n');
        }
    }

    for (row_idx, row) in result.rows.iter().enumerate() {
        if row_idx > 0 {
            out.push('\n');
        }
        for (idx, (val, w)) in row.iter().zip(&widths).enumerate() {
            if idx > 0 {
                out.push_str("  ");
            }
            let text = display_cell(val, "", opts);
            let _ = write!(out, "{text:<w$}");
        }
    }
    out
}

fn format_csv(result: &QueryResult, opts: &RenderOptions, sep: &str) -> String {
    let mut out = String::new();
    let mut wrote_line = false;
    if opts.headers && !result.columns.is_empty() {
        for (idx, col) in result.columns.iter().enumerate() {
            if idx > 0 {
                out.push_str(sep);
            }
            out.push_str(&csv_escape(col, sep));
        }
        wrote_line = true;
    }

    for row in &result.rows {
        if wrote_line {
            out.push('\n');
        }
        for (idx, val) in row.iter().enumerate() {
            if idx > 0 {
                out.push_str(sep);
            }
            let text = display_cell(val, "", opts);
            out.push_str(&csv_escape(&text, sep));
        }
        wrote_line = true;
    }
    out
}

fn csv_escape(s: &str, sep: &str) -> String {
    if s.contains(sep) || s.contains(['"', '\n', '\r']) {
        let escaped = s.replace('"', "\"\"");
        format!("\"{escaped}\"")
    } else {
        s.to_owned()
    }
}

fn format_list(result: &QueryResult, opts: &RenderOptions, sep: &str) -> String {
    let mut out = String::new();
    let mut wrote_line = false;
    if opts.headers && !result.columns.is_empty() {
        out.push_str(&result.columns.join(sep));
        wrote_line = true;
    }

    for row in &result.rows {
        if wrote_line {
            out.push('\n');
        }
        let cells: Vec<String> = row.iter().map(|v| display_cell(v, "", opts)).collect();
        out.push_str(&cells.join(sep));
        wrote_line = true;
    }
    out
}

fn format_json(result: &QueryResult, opts: &RenderOptions) -> String {
    let mut out = String::from("[");
    for (row_idx, row) in result.rows.iter().enumerate() {
        if row_idx > 0 {
            out.push(',');
        }
        out.push('{');
        for (col_idx, (col, val)) in result.columns.iter().zip(row).enumerate() {
            if col_idx > 0 {
                out.push(',');
            }
            out.push_str(&json_string(col));
            out.push(':');
            out.push_str(&json_value(val, opts.blob_mode));
        }
        out.push('}');
    }
    out.push(']');
    out
}

fn json_value(val: &Value, blob_mode: BlobMode) -> String {
    match val {
        Value::Integer(i) => i.to_string(),
        Value::Real(f) if f.is_finite() => sqlite_core::__internal::format_sqlite_real(*f),
        Value::Null | Value::Real(_) => "null".to_owned(),
        Value::Text(s) => json_string(s),
        Value::Blob(bytes) => json_string(&format_blob(bytes, blob_mode)),
    }
}

fn json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
