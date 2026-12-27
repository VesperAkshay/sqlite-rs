//! Thin command-line shell, batch script runner, and output formatter over `sqlite-rs-core`.
#![forbid(unsafe_code)]

pub mod dot;
pub mod format;
pub mod session;
mod transfer;

use std::fs::File;
use std::io::{BufRead, BufReader, Cursor, IsTerminal, Write};
use std::path::PathBuf;

pub use dot::{DotCommand, parse_dot_command};
pub use format::{
    BlobMode, OutputMode, RenderOptions, format_execution_stats, format_query_result,
    format_query_result_with, format_sql_diagnostic,
};
pub use session::{CliConfig, CliDb, CliError, drain_complete_statements};

/// Parsed command-line arguments for `sqlite-rs-cli`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CliArgs {
    /// Startup commands, in order.
    pub commands: Vec<String>,
    /// Target database path (`None` or `":memory:"` uses an in-memory database).
    pub database: Option<PathBuf>,
    /// Open existing database in read-only mode (`--readonly`).
    pub readonly: bool,
    /// Optional script file to run (`-f` / `--file` / `--script`).
    pub script_file: Option<PathBuf>,
    /// Positional SQL statements supplied after `[DATABASE]`.
    pub inline_sql: Vec<String>,
    /// Output formatting and telemetry configuration.
    pub config: CliConfig,
    /// Show CLI usage help (`-h` / `--help`).
    pub show_help: bool,
    /// Show version string (`-V` / `--version`).
    pub show_version: bool,
}

/// Parses CLI arguments (excluding `argv[0]`).
///
/// # Errors
/// Returns [`CliError::Usage`] on unknown flags or invalid option values.
pub fn parse_args<I, S>(args: I) -> Result<CliArgs, CliError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut parsed = CliArgs::default();
    let mut iter = args.into_iter().map(|s| s.as_ref().to_owned());

    while let Some(arg) = iter.next() {
        let (flag, inline) = arg
            .split_once('=')
            .filter(|(k, _)| {
                matches!(
                    *k,
                    "--cmd"
                        | "--separator"
                        | "--file"
                        | "--script"
                        | "--mode"
                        | "--headers"
                        | "--blob-mode"
                        | "--nullvalue"
                )
            })
            .map_or((arg.as_str(), None), |(k, v)| (k, Some(v)));
        let mut value = || {
            inline
                .map(str::to_owned)
                .or_else(|| iter.next())
                .ok_or_else(|| CliError::Usage(format!("missing value for {flag}")))
        };
        match flag {
            "-h" | "--help" => parsed.show_help = true,
            "-V" | "--version" | "-version" => parsed.show_version = true,
            "--readonly" | "-readonly" => parsed.readonly = true,
            "--stats" | "-stats" => parsed.config.show_stats = true,
            "-header" => parsed.config.headers = true,
            "-noheader" => parsed.config.headers = false,
            "--mode" | "-mode" => {
                let val = value()?;
                parsed.config.mode = OutputMode::parse(&val).map_err(CliError::Usage)?;
            }
            "--headers" => {
                let val = value()?;
                parsed.config.headers = match val.to_ascii_lowercase().as_str() {
                    "on" | "1" | "true" => true,
                    "off" | "0" | "false" => false,
                    other => {
                        return Err(CliError::Usage(format!(
                            "invalid value '{other}' for --headers (expected on|off)"
                        )));
                    }
                };
            }
            "--nullvalue" | "-nullvalue" => {
                let val = value()?;
                parsed.config.null_value = Some(val);
            }
            "--blob-mode" => {
                let val = value()?;
                parsed.config.blob_mode = BlobMode::parse(&val).map_err(CliError::Usage)?;
            }
            "-f" | "--file" | "--script" => {
                let path = value()?;
                parsed.script_file = Some(PathBuf::from(path));
            }
            "--cmd" | "-cmd" => parsed.commands.push(value()?),
            "--separator" | "-separator" => parsed.config.separator = Some(value()?),
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!("unknown option '{other}'")));
            }
            positional => {
                if parsed.database.is_none() {
                    parsed.database = Some(PathBuf::from(positional));
                } else {
                    parsed.inline_sql.push(positional.to_owned());
                }
            }
        }
    }

    Ok(parsed)
}

/// Returns top-level CLI usage instructions.
#[must_use]
pub fn cli_usage() -> String {
    [
        "Usage: sqlite-rs [OPTIONS] [DATABASE] [SQL...]",
        "",
        "Options:",
        "  Long options with values also accept --flag=value.",
        "  --cmd <COMMAND>         Run SQL or a dot command before input (repeatable)",
        "  --separator <STRING>    Set field delimiter for list, CSV and .import",
        "  --script <FILE>         Alias for --file",
        "  -header, -noheader      Enable or disable column headers",
        "  Aliases: -cmd -separator -readonly -mode -nullvalue -stats -version",
        "  --readonly              Open existing DATABASE in read-only mode",
        "  --mode <MODE>           Output mode: table (default), column, csv, json, list",
        "  --headers <on|off>      Show or hide column headers (default: on)",
        "  --nullvalue <STRING>    Render NULL values as STRING in non-JSON modes",
        "  --blob-mode <MODE>      Render BLOB values: hex (default), base64, utf8, summary",
        "  --stats                 Display execution metrics after each query",
        "  -f, --file <FILE>       Execute SQL statements and dot commands from FILE",
        "  -h, --help              Show this help message",
        "  -V, --version           Show engine version",
    ]
    .join("\n")
}

/// Executes `sqlite-rs-cli` using explicit argument slice, reader, and output writers.
///
/// # Errors
/// Returns [`CliError`] on bad options, I/O errors, or failed SQL/batch commands.
pub fn run_with_io<I, S, R, W, E>(
    args: I,
    stdin: &mut R,
    out: &mut W,
    err: &mut E,
    interactive: bool,
) -> Result<(), CliError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
    R: BufRead,
    W: Write,
    E: Write,
{
    let mut parsed = parse_args(args)?;
    if parsed.show_help {
        writeln!(out, "{}", cli_usage())?;
        return Ok(());
    }
    if parsed.show_version {
        writeln!(out, "{}", sqlite_core::version_string())?;
        return Ok(());
    }

    let mut db = CliDb::open(parsed.database.as_deref(), parsed.readonly)?;

    for command in parsed.commands {
        if command.trim_start().starts_with('.') {
            db.run_stream(
                &mut Cursor::new(format!("{command}\n")),
                out,
                err,
                &mut parsed.config,
                false,
            )?;
        } else {
            db.execute_sql(&command, &parsed.config, out)?;
        }
    }
    let has_script = parsed.script_file.is_some();
    if let Some(script_path) = parsed.script_file {
        let file = File::open(&script_path)?;
        let mut reader = BufReader::new(file);
        db.run_stream(&mut reader, out, err, &mut parsed.config, false)?;
    }

    if !parsed.inline_sql.is_empty() {
        for chunk in parsed.inline_sql {
            let trimmed = chunk.trim();
            if trimmed.starts_with('.') {
                let mut cursor = Cursor::new(format!("{trimmed}\n"));
                db.run_stream(&mut cursor, out, err, &mut parsed.config, false)?;
            } else {
                db.execute_sql(trimmed, &parsed.config, out)?;
            }
        }
        return Ok(());
    }

    if has_script || (!interactive && std::io::stdin().is_terminal()) {
        return Ok(());
    }

    db.run_stream(stdin, out, err, &mut parsed.config, interactive)
}

/// Runs `sqlite-rs-cli` using process environment arguments and standard I/O handles.
#[must_use]
pub fn run_from_env() -> i32 {
    let stdin = std::io::stdin();
    let interactive = stdin.is_terminal();
    let mut stdin_lock = stdin.lock();
    let mut stdout_lock = std::io::stdout().lock();
    let mut stderr_lock = std::io::stderr().lock();
    let args: Vec<String> = std::env::args().skip(1).collect();

    match run_with_io(
        args,
        &mut stdin_lock,
        &mut stdout_lock,
        &mut stderr_lock,
        interactive,
    ) {
        Ok(()) => 0,
        Err(err) => {
            let _ = writeln!(stderr_lock, "{err}");
            1
        }
    }
}
