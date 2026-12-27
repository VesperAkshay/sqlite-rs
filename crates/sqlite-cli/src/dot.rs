//! Dot-command parsing and execution against engine catalog and statistics.

use std::fmt::Write as _;
use std::path::PathBuf;

use sqlite_core::__internal::Catalog;
use sqlite_core::DatabaseStats;
use sqlite_core::ExecutionStats;

use crate::format::{BlobMode, OutputMode, format_execution_stats};

/// Parsed CLI dot command (lines starting with `.`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DotCommand {
    /// Export SQL.
    Dump(Option<String>),
    /// Copy a database.
    Backup(String, PathBuf),
    /// Load delimited records.
    Import {
        /// Source file.
        path: PathBuf,
        /// Destination table.
        table: String,
        /// Input mode.
        mode: Option<String>,
        /// Records to skip.
        skip: usize,
    },
    /// Set field separator.
    Separator(String),
    /// `.help`
    Help,
    /// `.tables [pattern]`
    Tables(Option<String>),
    /// `.schema [table]`
    Schema(Option<String>),
    /// `.indexes [table]`
    Indexes(Option<String>),
    /// `.mode [mode]`
    Mode(Option<OutputMode>),
    /// `.headers on|off`
    Headers(bool),
    /// `.nullvalue [text]`
    NullValue(Option<String>),
    /// `.blobmode [hex|base64|utf8|summary]`
    BlobMode(Option<BlobMode>),
    /// `.stats [on|off]`
    Stats(Option<bool>),
    /// `.history`
    History,
    /// `.read <path>`
    Read(PathBuf),
    /// `.quit` or `.exit`
    Quit,
}

/// Parses a single line starting with `.` into a [`DotCommand`].
///
/// # Errors
/// Returns an error string when the dot command is unknown or has invalid arguments.
pub fn parse_dot_command(line: &str) -> Result<DotCommand, String> {
    let parts = split_dot_args(line.trim())?;
    let Some((cmd, args)) = parts.split_first() else {
        return Err("empty dot command".to_owned());
    };
    match cmd.to_ascii_lowercase().as_str() {
        ".dump" => {
            ensure_max_args(cmd, args, 1)?;
            Ok(DotCommand::Dump(args.first().cloned()))
        }
        ".separator" if args.len() == 1 && !args[0].is_empty() => {
            Ok(DotCommand::Separator(args[0].clone()))
        }
        ".backup" => match args {
            [path] => Ok(DotCommand::Backup("main".into(), path.into())),
            [schema, path] => Ok(DotCommand::Backup(schema.clone(), path.into())),
            _ => Err("usage: .backup [SCHEMA] FILE".into()),
        },
        ".import" => parse_import(args),
        ".help" => {
            ensure_max_args(cmd, args, 0)?;
            Ok(DotCommand::Help)
        }
        ".tables" => {
            ensure_max_args(cmd, args, 1)?;
            Ok(DotCommand::Tables(args.first().cloned()))
        }
        ".schema" => {
            ensure_max_args(cmd, args, 1)?;
            Ok(DotCommand::Schema(args.first().cloned()))
        }
        ".indexes" => {
            ensure_max_args(cmd, args, 1)?;
            Ok(DotCommand::Indexes(args.first().cloned()))
        }
        ".mode" => {
            ensure_max_args(cmd, args, 1)?;
            let mode = match args.first() {
                Some(name) => Some(OutputMode::parse(name)?),
                None => None,
            };
            Ok(DotCommand::Mode(mode))
        }
        ".headers" => {
            if args.len() != 1 {
                return Err("usage: .headers on|off".to_owned());
            }
            let flag = parse_on_off(&args[0])?;
            Ok(DotCommand::Headers(flag))
        }
        ".nullvalue" => {
            ensure_max_args(cmd, args, 1)?;
            Ok(DotCommand::NullValue(args.first().cloned()))
        }
        ".blobmode" => {
            ensure_max_args(cmd, args, 1)?;
            let mode = match args.first() {
                Some(name) => Some(BlobMode::parse(name)?),
                None => None,
            };
            Ok(DotCommand::BlobMode(mode))
        }
        ".stats" => {
            ensure_max_args(cmd, args, 1)?;
            let flag = match args.first() {
                Some(val) => Some(parse_on_off(val)?),
                None => None,
            };
            Ok(DotCommand::Stats(flag))
        }
        ".history" => {
            ensure_max_args(cmd, args, 0)?;
            Ok(DotCommand::History)
        }
        ".read" => {
            if args.len() != 1 {
                return Err("usage: .read FILE".to_owned());
            }
            Ok(DotCommand::Read(PathBuf::from(&args[0])))
        }
        ".quit" | ".exit" => {
            ensure_max_args(cmd, args, 0)?;
            Ok(DotCommand::Quit)
        }
        other => Err(format!(
            "unknown command '{other}'; type '.help' for available commands"
        )),
    }
}

/// Renders help text for all CLI dot commands.
#[must_use]
pub fn help_text() -> String {
    [
        ".backup [SCHEMA] FILE  Copy the live database to FILE",
        ".dump [PATTERN]        Export SQL, optionally filtered by LIKE pattern",
        ".import [--csv|--ascii] [--skip N] FILE TABLE   Load records atomically",
        ".separator STRING      Set list, CSV and import field delimiter",
        ".blobmode [MODE]       Set or show BLOB format (hex, base64, utf8, summary)",
        ".headers on|off        Turn display of column headers on or off",
        ".help                  Show this help message",
        ".history               Show executed SQL and dot commands from this session",
        ".indexes [TABLE]       Show names and columns of indexes",
        ".mode [MODE]           Set output mode (table, column, csv, json, list)",
        ".nullvalue [STRING]    Use STRING for NULL values in non-JSON modes",
        ".quit | .exit          Exit this program",
        ".read FILE             Execute SQL and dot commands from FILE",
        ".schema [TABLE]        Show the CREATE statements matching TABLE",
        ".stats [on|off]        Show execution/optimizer stats or toggle auto-display",
        ".tables [PATTERN]      List names of tables matching optional substring",
    ]
    .join("\n")
}

/// Formats `.tables [pattern]` from [`Catalog`].
#[must_use]
pub fn format_tables(catalog: &Catalog, pattern: Option<&str>) -> String {
    let needle = pattern.map(str::to_ascii_lowercase);
    let mut names: Vec<&str> = catalog
        .tables()
        .iter()
        .map(|t| t.name.as_str())
        .chain(catalog.views().iter().map(|v| v.name.as_str()))
        .filter(|name| {
            needle
                .as_ref()
                .is_none_or(|p| name.to_ascii_lowercase().contains(p))
        })
        .collect();
    names.sort_by_key(|a| a.to_ascii_lowercase());
    names.join("\n")
}

/// Formats `.schema [table]` from [`Catalog`].
#[must_use]
pub fn format_schema(catalog: &Catalog, table_filter: Option<&str>) -> String {
    let mut statements = Vec::new();
    for table in catalog.tables() {
        if let Some(target) = table_filter
            && !table.name.eq_ignore_ascii_case(target)
        {
            continue;
        }
        statements.push(format!("{};", table.raw_sql.trim_end_matches(';')));
        for index in catalog.indexes_for_table(&table.name) {
            statements.push(format!("{};", index.raw_sql.trim_end_matches(';')));
        }
    }
    for view in catalog.views() {
        if let Some(target) = table_filter
            && !view.name.eq_ignore_ascii_case(target)
        {
            continue;
        }
        statements.push(format!("{};", view.raw_sql.trim_end_matches(';')));
    }
    for trigger in catalog.triggers() {
        if let Some(target) = table_filter
            && !trigger.def.table.eq_ignore_ascii_case(target)
            && !trigger.def.name.eq_ignore_ascii_case(target)
        {
            continue;
        }
        statements.push(format!("{};", trigger.def.raw_sql.trim_end_matches(';')));
    }
    statements.join("\n")
}

/// Formats `.indexes [table]` from [`Catalog`].
#[must_use]
pub fn format_indexes(catalog: &Catalog, table_filter: Option<&str>) -> String {
    let mut lines = Vec::new();
    for idx in catalog.indexes() {
        if let Some(target) = table_filter
            && !idx.table_name.eq_ignore_ascii_case(target)
        {
            continue;
        }
        let unique_tag = if idx.unique { "UNIQUE " } else { "" };
        let cols: Vec<String> = match catalog.get_table(&idx.table_name) {
            Some(table) => idx
                .columns
                .iter()
                .map(|c| {
                    let name = match c.column_index {
                        Some(col_idx) => table
                            .columns
                            .get(col_idx)
                            .map_or("?", |col| col.name.as_str()),
                        None => "<expr>",
                    };
                    if c.descending {
                        format!("{name} DESC")
                    } else {
                        name.to_owned()
                    }
                })
                .collect(),
            None => Vec::new(),
        };
        let where_suffix = if idx.where_clause.is_some() {
            extract_where_clause(&idx.raw_sql)
                .map(|w| format!(" {w}"))
                .unwrap_or_default()
        } else {
            String::new()
        };
        lines.push(format!(
            "{} ({}on {}({}){})",
            idx.name,
            unique_tag,
            idx.table_name,
            cols.join(", "),
            where_suffix
        ));
    }
    lines.join("\n")
}

fn extract_where_clause(raw_sql: &str) -> Option<&str> {
    let bytes = raw_sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut depth = 0usize;
    while i < len {
        match bytes[i] {
            b'\'' | b'"' | b'`' => {
                let quote = bytes[i];
                i += 1;
                while i < len {
                    if bytes[i] == quote {
                        i += 1;
                        if i < len && bytes[i] == quote {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            b'[' => {
                i += 1;
                while i < len && bytes[i] != b']' {
                    i += 1;
                }
                if i < len {
                    i += 1;
                }
            }
            b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
                i += 2;
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
                i += 2;
                while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(len);
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            b'w' | b'W' if depth == 0 && i + 5 <= len => {
                let prev_ok =
                    i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
                let next_ok =
                    i + 5 == len || !(bytes[i + 5].is_ascii_alphanumeric() || bytes[i + 5] == b'_');
                if prev_ok && next_ok && raw_sql[i..i + 5].eq_ignore_ascii_case("WHERE") {
                    return Some(raw_sql[i..].trim().trim_end_matches(';').trim_end());
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    None
}

/// Formats `.stats` summary using last query metrics and loaded `sqlite_stat1` metadata.
#[must_use]
pub fn format_stats_summary(
    catalog: &Catalog,
    db_stats: &DatabaseStats,
    exec_stats: &ExecutionStats,
) -> String {
    let mut out = format_execution_stats(exec_stats);
    let mut has_analyzed = false;
    for table in catalog.tables() {
        if let Some(ts) = db_stats.table(&table.name) {
            if !has_analyzed {
                out.push_str("\nAnalyzer statistics:");
                has_analyzed = true;
            }
            let _ = write!(
                out,
                "\n  table {}: rows={}, est_pages={}",
                table.name, ts.row_count, ts.page_count
            );
            for idx in catalog.indexes_for_table(&table.name) {
                if let Some(ist) = db_stats.index(&table.name, &idx.name) {
                    let counts: Vec<String> = ist.stat1_counts.iter().map(u64::to_string).collect();
                    let _ = write!(
                        out,
                        "\n    index {}: stat1='{}'",
                        idx.name,
                        counts.join(" ")
                    );
                }
            }
        }
    }
    out
}

fn ensure_max_args(cmd: &str, args: &[String], max: usize) -> Result<(), String> {
    if args.len() > max {
        Err(format!("too many arguments for {cmd}"))
    } else {
        Ok(())
    }
}

fn parse_on_off(arg: &str) -> Result<bool, String> {
    match arg.to_ascii_lowercase().as_str() {
        "on" | "1" | "true" | "yes" => Ok(true),
        "off" | "0" | "false" | "no" => Ok(false),
        other => Err(format!("expected 'on' or 'off', got '{other}'")),
    }
}

fn split_dot_args(line: &str) -> Result<Vec<String>, String> {
    let mut args = Vec::new();
    let mut current = String::new();
    let mut has_token = false;
    let mut quote: Option<char> = None;
    let mut chars = line.chars().peekable();

    while let Some(ch) = chars.next() {
        if let Some(q) = quote {
            if ch == '\\'
                && let Some(&next) = chars.peek()
                && (next == q || next == '\\')
            {
                current.push(next);
                chars.next();
                continue;
            }
            if ch == q {
                quote = None;
            } else {
                current.push(ch);
            }
        } else if ch == '"' || ch == '\'' {
            quote = Some(ch);
            has_token = true;
        } else if ch.is_ascii_whitespace() {
            if has_token {
                args.push(std::mem::take(&mut current));
                has_token = false;
            }
        } else {
            current.push(ch);
            has_token = true;
        }
    }

    if quote.is_some() {
        return Err("unterminated quoted argument in dot command".to_owned());
    }
    if has_token {
        args.push(current);
    }
    Ok(args)
}

fn parse_import(args: &[String]) -> Result<DotCommand, String> {
    let mut rest = args;
    let mut mode = None;
    let mut skip = 0;
    while let [opt, tail @ ..] = rest {
        match opt.as_str() {
            "--skip" => {
                let Some((n, t)) = tail.split_first() else {
                    return Err("missing --skip count".into());
                };
                skip = n.parse().map_err(|_| "invalid --skip count")?;
                rest = t;
            }
            "--ascii" | "--csv" if mode.is_none() => {
                mode = Some(opt.clone());
                rest = tail;
            }
            _ => break,
        }
    }
    let [path, table] = rest else {
        return Err("usage: .import [--csv|--ascii] [--skip N] FILE TABLE".into());
    };
    Ok(DotCommand::Import {
        path: path.into(),
        table: table.clone(),
        mode,
        skip,
    })
}
