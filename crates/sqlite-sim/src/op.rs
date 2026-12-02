//! Serializable simulation operations, SQL formatting (`i64::MIN` safe),
//! parity policies, `.simtrace` codec, and `.sql` trace export.

use std::fmt::Write as _;
use std::str::FromStr;

use sqlite_types::Value;

/// Workload shape profile used by [`crate::generate_trace`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimProfile {
    /// Skewed DML (`INSERT`/`UPDATE`/`DELETE`/`SELECT`) + overflow payloads.
    DmlHeavy,
    /// Heavy DDL churn (`CREATE`/`DROP`/`ALTER`/`VACUUM`/`PRAGMA`) with DML.
    DdlChurn,
    /// Heavy `PreparedStatement` reuse across schema changes and rollbacks.
    PreparedAndSchema,
    /// Balanced mix of all DML, DDL, prepared, `PRAGMA`, `VACUUM`, and peer ops.
    FullMix,
}

impl SimProfile {
    /// Returns the CLI slug for this profile.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DmlHeavy => "dml-heavy",
            Self::DdlChurn => "ddl-churn",
            Self::PreparedAndSchema => "prepared-and-schema",
            Self::FullMix => "full-mix",
        }
    }

    /// Returns all supported workload profiles.
    #[must_use]
    pub const fn all() -> [Self; 4] {
        [
            Self::DmlHeavy,
            Self::DdlChurn,
            Self::PreparedAndSchema,
            Self::FullMix,
        ]
    }
}

impl FromStr for SimProfile {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "dml-heavy" | "dml_heavy" => Ok(Self::DmlHeavy),
            "ddl-churn" | "ddl_churn" => Ok(Self::DdlChurn),
            "prepared-and-schema" | "prepared_and_schema" => Ok(Self::PreparedAndSchema),
            "full-mix" | "full_mix" => Ok(Self::FullMix),
            other => Err(format!("unknown profile '{other}'")),
        }
    }
}

/// Backing store mode for simulation runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreMode {
    /// Persistent shared-memory backing store (`:memory:` semantics with reopen).
    Memory,
    /// File-backed disk store with OS file locks and physical `VACUUM` truncation.
    Disk,
}

impl StoreMode {
    /// Returns the CLI slug for this mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Disk => "disk",
        }
    }
}

impl FromStr for StoreMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "memory" | "mem" => Ok(Self::Memory),
            "disk" | "file" => Ok(Self::Disk),
            other => Err(format!("unknown store mode '{other}'")),
        }
    }
}

/// Journal mode configured for disk-backed simulation runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SimJournalMode {
    /// Rollback journal (`PRAGMA journal_mode = DELETE`).
    #[default]
    Delete,
    /// Write-Ahead Log (`PRAGMA journal_mode = WAL`).
    Wal,
}

impl SimJournalMode {
    /// Returns the CLI slug for this journal mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Delete => "delete",
            Self::Wal => "wal",
        }
    }
}

impl FromStr for SimJournalMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "delete" => Ok(Self::Delete),
            "wal" => Ok(Self::Wal),
            other => Err(format!(
                "unknown journal mode '{other}'; expected delete or wal"
            )),
        }
    }
}

/// Column definition tracked in [`crate::model::ShadowState`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSpec {
    /// Column name.
    pub name: String,
    /// Declared SQLite type name (`INTEGER`, `TEXT`, `REAL`, `BLOB`).
    pub col_type: String,
    /// Whether `NOT NULL` is present.
    pub not_null: bool,
    /// Whether this column is part of `PRIMARY KEY`.
    pub is_pk: bool,
    /// Optional constant `DEFAULT` literal rendered as SQL.
    pub default_sql: Option<String>,
}

/// Differential parity comparison policy for a single [`SimOp`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParityPolicy {
    /// Exact ordered query rows (or non-query ok vs err parity).
    Strict,
    /// Query multiset equality (order-insensitive; ok vs err parity).
    Unordered,
    /// Physical-layout pragmas (`page_count`, mid-run `freelist_count`, `schema_version`):
    /// verify both succeed with a single integer row without requiring exact numeric equality.
    OkOnly,
    /// `PRAGMA freelist_count;` immediately after `VACUUM`: assert exact `0` on both engines.
    PostVacuumFreelistZero,
    /// `PRAGMA integrity_check;` / `PRAGMA quick_check;`: assert `"ok"` on both engines.
    IntegrityOk,
    /// `sqlite-rs`-strict behavior (e.g. `PRAGMA journal_mode = MEMORY` on disk, `synchronous = EXTRA`,
    /// or out-of-range `user_version`): assert `sqlite-rs` returns `Err` and skip SQLite
    /// oracle execution for this step.
    RsOnlyErr,
}

impl ParityPolicy {
    const fn as_tag(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Unordered => "unordered",
            Self::OkOnly => "ok_only",
            Self::PostVacuumFreelistZero => "vacuum_freelist_zero",
            Self::IntegrityOk => "integrity_ok",
            Self::RsOnlyErr => "rs_only_err",
        }
    }

    fn from_tag(tag: &str) -> Result<Self, String> {
        match tag {
            "strict" => Ok(Self::Strict),
            "unordered" => Ok(Self::Unordered),
            "ok_only" => Ok(Self::OkOnly),
            "vacuum_freelist_zero" => Ok(Self::PostVacuumFreelistZero),
            "integrity_ok" => Ok(Self::IntegrityOk),
            "rs_only_err" => Ok(Self::RsOnlyErr),
            other => Err(format!("unknown ParityPolicy '{other}'")),
        }
    }
}

/// Single parameter binding passed to [`PreparedStatement::bind`] or [`PreparedStatement::bind_named`].
#[derive(Debug, Clone, PartialEq)]
pub enum PreparedBinding {
    /// 1-based positional slot binding.
    Positional {
        /// 1-based slot index.
        index: usize,
        /// Bound value.
        value: Value,
    },
    /// Prefix-sensitive named slot binding (`:name`, `@name`, `$name`).
    Named {
        /// Parameter name including prefix.
        name: String,
        /// Bound value.
        value: Value,
    },
}

/// Deterministic simulation step executed against `sqlite-rs` and optionally SQLite 3.55.0.
#[derive(Debug, Clone, PartialEq)]
pub enum SimOp {
    /// Ad-hoc SQL statement executed via `Database::execute` (or within `TransactionSession`).
    ExecSql {
        /// Single SQL statement text.
        sql: String,
        /// Comparison policy against SQLite 3.55.0.
        policy: ParityPolicy,
    },
    /// Starts an explicit transaction (`BEGIN;`).
    Begin,
    /// Commits the active explicit transaction (`COMMIT;`).
    Commit,
    /// Rolls back the active explicit transaction (`ROLLBACK;`).
    Rollback,
    /// Prepares a reusable statement in `slot`.
    Prepare {
        /// Logical statement table slot in the runner.
        slot: usize,
        /// Parameterized SQL template.
        sql: String,
        /// Ordered 1-based parameter slot labels (`""` for positional `?`, `":name"` etc. for named).
        param_names: Vec<String>,
        /// Expected preparation outcome (`true` for valid SQL, `false` for negative prepare probes).
        expect_ok: bool,
    },
    /// Binds values to a prepared slot and executes or queries it.
    BindAndExec {
        /// Logical statement slot.
        slot: usize,
        /// Call `clear_bindings()` before applying `bindings`.
        clear_before: bool,
        /// Call `reset()` before execution.
        use_reset: bool,
        /// Parameter updates to apply.
        bindings: Vec<PreparedBinding>,
        /// Result comparison policy.
        policy: ParityPolicy,
    },
    /// Executes `ops` inside `Database::with_transaction`, optionally returning an intentional
    /// callback error to trigger atomic rollback.
    WithTransactionBatch {
        /// Sequence of inner steps (`ExecSql`, `Prepare`, `BindAndExec`).
        ops: Vec<SimOp>,
        /// If `true`, return an application error at the end of the closure to roll back cleanly.
        abort_intentionally: bool,
    },
    /// Drops and reopens the primary `Database` handle over the same backing store.
    ReopenMainHandle,
    /// Opens a peer handle against committed state to verify warm cache coherence.
    PeerHandleRead {
        /// Read-only `SELECT` or `PRAGMA` SQL.
        sql: String,
        /// Comparison policy (`Strict` or `Unordered`).
        policy: ParityPolicy,
    },
}

/// Formats a [`Value`] as a safe SQLite SQL literal.
///
/// Emits `(-9223372036854775807 - 1)` for `Value::Integer(i64::MIN)` so SQLite's
/// SQL parser evaluates it as an exact 64-bit integer instead of promoting
/// `-9223372036854775808` to `REAL`.
#[must_use]
pub fn format_sql_literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_owned(),
        Value::Integer(i64::MIN) => "(-9223372036854775807 - 1)".to_owned(),
        Value::Integer(v) => v.to_string(),
        Value::Real(v) => {
            if !v.is_finite() {
                return "NULL".to_owned();
            }
            let norm = if *v == 0.0 { 0.0 } else { *v };
            format!("{norm:?}")
        }
        Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
        Value::Blob(bytes) => {
            let mut out = String::with_capacity(bytes.len() * 2 + 3);
            out.push_str("X'");
            for b in bytes {
                let _ = write!(out, "{b:02X}");
            }
            out.push('\'');
            out
        }
    }
}

/// Substitutes parameter slots cleanly into `template` using SQL literals.
#[must_use]
pub fn substitute_params_for_oracle(template: &str, slots: &[Value]) -> String {
    let bytes = template.as_bytes();
    let mut out = String::with_capacity(template.len() + slots.len() * 8);
    let mut i = 0;
    let mut next_positional = 0_usize;

    while i < bytes.len() {
        let ch = bytes[i];
        if ch == b'\'' || ch == b'"' {
            let end = scan_quoted_end(bytes, i, ch);
            out.push_str(&template[i..end]);
            i = end;
            continue;
        }
        if ch == b'?' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            let idx = if j > i + 1 {
                let n = template[i + 1..j].parse::<usize>().unwrap_or(1);
                next_positional = next_positional.max(n);
                n.saturating_sub(1)
            } else {
                let cur = next_positional;
                next_positional += 1;
                cur
            };
            let val = slots.get(idx).unwrap_or(&Value::Null);
            out.push_str(&format_sql_literal(val));
            i = j;
            continue;
        }
        if (ch == b':' || ch == b'@' || ch == b'$')
            && i + 1 < bytes.len()
            && is_ident_start(bytes[i + 1])
        {
            let mut j = i + 2;
            while j < bytes.len() && is_ident_cont(bytes[j]) {
                j += 1;
            }
            // Note: oracle maintains name->index resolution externally via param_names;
            // this helper preserves raw placeholder if no map was provided, whereas
            // `substitute_named_and_positional` handles full slot binding.
            out.push_str(&template[i..j]);
            i = j;
            continue;
        }
        let Some(c) = template[i..].chars().next() else {
            break;
        };
        out.push(c);
        i += c.len_utf8();
    }
    out
}

/// Renders `template` into runnable SQL for the oracle using `param_names` + `slots`.
#[must_use]
pub fn render_bound_oracle_sql(template: &str, param_names: &[String], slots: &[Value]) -> String {
    let bytes = template.as_bytes();
    let mut out = String::with_capacity(template.len() + slots.len() * 8);
    let mut i = 0;
    let mut next_positional = 0_usize;

    while i < bytes.len() {
        let ch = bytes[i];
        if ch == b'\'' || ch == b'"' {
            let end = scan_quoted_end(bytes, i, ch);
            out.push_str(&template[i..end]);
            i = end;
            continue;
        }
        if ch == b'?' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            let idx = if j > i + 1 {
                let n = template[i + 1..j].parse::<usize>().unwrap_or(1);
                next_positional = next_positional.max(n);
                n.saturating_sub(1)
            } else {
                let cur = next_positional;
                next_positional += 1;
                cur
            };
            let val = slots.get(idx).unwrap_or(&Value::Null);
            out.push_str(&format_sql_literal(val));
            i = j;
            continue;
        }
        if (ch == b':' || ch == b'@' || ch == b'$')
            && i + 1 < bytes.len()
            && is_ident_start(bytes[i + 1])
        {
            let mut j = i + 2;
            while j < bytes.len() && is_ident_cont(bytes[j]) {
                j += 1;
            }
            let token = &template[i..j];
            let idx = param_names.iter().position(|n| n == token);
            let val = idx.and_then(|k| slots.get(k)).unwrap_or(&Value::Null);
            out.push_str(&format_sql_literal(val));
            i = j;
            continue;
        }
        let Some(c) = template[i..].chars().next() else {
            break;
        };
        out.push(c);
        i += c.len_utf8();
    }
    out
}

fn scan_quoted_end(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == quote {
            if i + 1 < bytes.len() && bytes[i + 1] == quote {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

const fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

const fn is_ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// Losslessly serializes `ops` into a deterministic `.simtrace` string.
#[must_use]
pub fn serialize_trace(ops: &[SimOp]) -> String {
    let mut out = String::from("SQLITE_SIM_TRACE_V1\n");
    for op in ops {
        write_op_line(&mut out, op);
    }
    out
}

/// Parses a `.simtrace` document back into [`SimOp`] steps.
///
/// # Errors
/// Returns an error string if the header or any serialized record is malformed.
pub fn parse_trace(input: &str) -> Result<Vec<SimOp>, String> {
    let mut lines = input.lines().peekable();
    let Some(first) = lines.next() else {
        return Err("empty trace".to_owned());
    };
    if first.trim() != "SQLITE_SIM_TRACE_V1" {
        return Err(format!("unexpected trace header '{first}'"));
    }
    parse_op_block(&mut lines, false)
}

fn parse_op_block<'a, I>(
    lines: &mut std::iter::Peekable<I>,
    in_batch: bool,
) -> Result<Vec<SimOp>, String>
where
    I: Iterator<Item = &'a str>,
{
    let mut ops = Vec::new();
    while let Some(raw) = lines.next() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if line == "BATCH_END" {
            if in_batch {
                return Ok(ops);
            }
            return Err("unexpected BATCH_END outside batch".to_owned());
        }
        ops.push(parse_single_op(line, lines)?);
    }
    if in_batch {
        return Err("unterminated BATCH_BEGIN".to_owned());
    }
    Ok(ops)
}

fn write_op_line(out: &mut String, op: &SimOp) {
    match op {
        SimOp::ExecSql { sql, policy } => {
            let _ = writeln!(
                out,
                "EXEC|{}|{}",
                policy.as_tag(),
                hex_encode(sql.as_bytes())
            );
        }
        SimOp::Begin => out.push_str("BEGIN\n"),
        SimOp::Commit => out.push_str("COMMIT\n"),
        SimOp::Rollback => out.push_str("ROLLBACK\n"),
        SimOp::Prepare {
            slot,
            sql,
            param_names,
            expect_ok,
        } => {
            let encoded_names: Vec<String> = param_names
                .iter()
                .map(|n| hex_encode(n.as_bytes()))
                .collect();
            let _ = writeln!(
                out,
                "PREPARE|{slot}|{}|{}|{}",
                u8::from(*expect_ok),
                hex_encode(sql.as_bytes()),
                encoded_names.join(",")
            );
        }
        SimOp::BindAndExec {
            slot,
            clear_before,
            use_reset,
            bindings,
            policy,
        } => {
            let encoded_bindings: Vec<String> = bindings.iter().map(encode_binding).collect();
            let _ = writeln!(
                out,
                "BINDEXEC|{slot}|{}|{}|{}|{}",
                u8::from(*clear_before),
                u8::from(*use_reset),
                policy.as_tag(),
                encoded_bindings.join(",")
            );
        }
        SimOp::WithTransactionBatch {
            ops,
            abort_intentionally,
        } => {
            let _ = writeln!(out, "BATCH_BEGIN|{}", u8::from(*abort_intentionally));
            for inner in ops {
                write_op_line(out, inner);
            }
            out.push_str("BATCH_END\n");
        }
        SimOp::ReopenMainHandle => out.push_str("REOPEN\n"),
        SimOp::PeerHandleRead { sql, policy } => {
            let _ = writeln!(
                out,
                "PEER|{}|{}",
                policy.as_tag(),
                hex_encode(sql.as_bytes())
            );
        }
    }
}

fn parse_single_op<'a, I>(line: &str, lines: &mut std::iter::Peekable<I>) -> Result<SimOp, String>
where
    I: Iterator<Item = &'a str>,
{
    let parts: Vec<&str> = line.split('|').collect();
    match parts.as_slice() {
        ["EXEC", pol, sql_hex] => Ok(SimOp::ExecSql {
            sql: decode_utf8(sql_hex)?,
            policy: ParityPolicy::from_tag(pol)?,
        }),
        ["BEGIN"] => Ok(SimOp::Begin),
        ["COMMIT"] => Ok(SimOp::Commit),
        ["ROLLBACK"] => Ok(SimOp::Rollback),
        ["PREPARE", slot_s, ok_s, sql_hex, names_s] => {
            let slot = slot_s
                .parse::<usize>()
                .map_err(|e| format!("bad slot '{slot_s}': {e}"))?;
            let expect_ok = *ok_s == "1";
            let sql = decode_utf8(sql_hex)?;
            let param_names = if names_s.is_empty() {
                Vec::new()
            } else {
                names_s
                    .split(',')
                    .map(decode_utf8)
                    .collect::<Result<Vec<_>, _>>()?
            };
            Ok(SimOp::Prepare {
                slot,
                sql,
                param_names,
                expect_ok,
            })
        }
        ["BINDEXEC", slot_s, clear_s, reset_s, pol, bind_s] => {
            let slot = slot_s
                .parse::<usize>()
                .map_err(|e| format!("bad slot '{slot_s}': {e}"))?;
            let bindings = if bind_s.is_empty() {
                Vec::new()
            } else {
                bind_s
                    .split(',')
                    .map(decode_binding)
                    .collect::<Result<Vec<_>, _>>()?
            };
            Ok(SimOp::BindAndExec {
                slot,
                clear_before: *clear_s == "1",
                use_reset: *reset_s == "1",
                bindings,
                policy: ParityPolicy::from_tag(pol)?,
            })
        }
        ["BATCH_BEGIN", abort_s] => {
            let ops = parse_op_block(lines, true)?;
            Ok(SimOp::WithTransactionBatch {
                ops,
                abort_intentionally: *abort_s == "1",
            })
        }
        ["REOPEN"] => Ok(SimOp::ReopenMainHandle),
        ["PEER", pol, sql_hex] => Ok(SimOp::PeerHandleRead {
            sql: decode_utf8(sql_hex)?,
            policy: ParityPolicy::from_tag(pol)?,
        }),
        _ => Err(format!("unrecognized trace line '{line}'")),
    }
}

fn encode_binding(b: &PreparedBinding) -> String {
    match b {
        PreparedBinding::Positional { index, value } => {
            format!("P:{index}:{}", encode_value(value))
        }
        PreparedBinding::Named { name, value } => {
            format!("N:{}:{}", hex_encode(name.as_bytes()), encode_value(value))
        }
    }
}

fn decode_binding(s: &str) -> Result<PreparedBinding, String> {
    let mut segs = s.splitn(3, ':');
    let kind = segs.next().ok_or("missing binding kind")?;
    let key = segs.next().ok_or("missing binding key")?;
    let val_s = segs.next().ok_or("missing binding value")?;
    let value = decode_value(val_s)?;
    match kind {
        "P" => {
            let index = key
                .parse::<usize>()
                .map_err(|e| format!("bad index '{key}': {e}"))?;
            Ok(PreparedBinding::Positional { index, value })
        }
        "N" => Ok(PreparedBinding::Named {
            name: decode_utf8(key)?,
            value,
        }),
        other => Err(format!("unknown binding kind '{other}'")),
    }
}

fn encode_value(v: &Value) -> String {
    match v {
        Value::Null => "Z".to_owned(),
        Value::Integer(n) => format!("I;{n}"),
        Value::Real(f) => format!("R;{:016X}", f.to_bits()),
        Value::Text(t) => format!("T;{}", hex_encode(t.as_bytes())),
        Value::Blob(b) => format!("B;{}", hex_encode(b)),
    }
}

fn decode_value(s: &str) -> Result<Value, String> {
    if s == "Z" {
        return Ok(Value::Null);
    }
    let (tag, payload) = s
        .split_once(';')
        .ok_or_else(|| format!("bad encoded value '{s}'"))?;
    match tag {
        "I" => payload
            .parse::<i64>()
            .map(Value::Integer)
            .map_err(|e| format!("bad i64 '{payload}': {e}")),
        "R" => u64::from_str_radix(payload, 16)
            .map(|bits| Value::Real(f64::from_bits(bits)))
            .map_err(|e| format!("bad f64 bits '{payload}': {e}")),
        "T" => Ok(Value::Text(decode_utf8(payload)?)),
        "B" => Ok(Value::Blob(hex_decode(payload)?)),
        other => Err(format!("unknown value tag '{other}'")),
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn hex_decode(hex: &str) -> Result<Vec<u8>, String> {
    if !hex.len().is_multiple_of(2) {
        return Err("odd hex string length".to_owned());
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for pair in hex.as_bytes().as_chunks::<2>().0 {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn decode_utf8(hex: &str) -> Result<String, String> {
    let bytes = hex_decode(hex)?;
    String::from_utf8(bytes).map_err(|e| format!("invalid utf8 in trace: {e}"))
}

fn hex_nibble(b: u8) -> Result<u8, String> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(format!("invalid hex byte '{b}'")),
    }
}

/// Exports `ops` as a human-readable SQL script for debugging failing traces.
#[must_use]
pub fn export_sql_script(ops: &[SimOp]) -> String {
    let mut out = String::new();
    let mut templates: std::collections::BTreeMap<usize, (String, Vec<String>)> =
        std::collections::BTreeMap::new();
    let mut bound_slots: std::collections::BTreeMap<usize, Vec<Value>> =
        std::collections::BTreeMap::new();
    export_slice(ops, &mut templates, &mut bound_slots, &mut out);
    out
}

fn export_slice(
    ops: &[SimOp],
    templates: &mut std::collections::BTreeMap<usize, (String, Vec<String>)>,
    bound_slots: &mut std::collections::BTreeMap<usize, Vec<Value>>,
    out: &mut String,
) {
    for op in ops {
        match op {
            SimOp::ExecSql { sql, policy } => {
                if *policy == ParityPolicy::RsOnlyErr {
                    let _ = writeln!(out, "-- [sqlite-rs-strict] {sql}");
                } else {
                    let _ = writeln!(out, "{sql}");
                }
            }
            SimOp::Begin => out.push_str("BEGIN;\n"),
            SimOp::Commit => out.push_str("COMMIT;\n"),
            SimOp::Rollback => out.push_str("ROLLBACK;\n"),
            SimOp::Prepare {
                slot,
                sql,
                param_names,
                expect_ok,
            } => {
                if *expect_ok {
                    templates.insert(*slot, (sql.clone(), param_names.clone()));
                    bound_slots.insert(*slot, vec![Value::Null; param_names.len()]);
                }
                let _ = writeln!(out, "-- PREPARE slot={slot} ok={expect_ok}: {sql}");
            }
            SimOp::BindAndExec {
                slot,
                clear_before,
                bindings,
                ..
            } => {
                if let Some((tmpl, names)) = templates.get(slot) {
                    let slots = bound_slots
                        .entry(*slot)
                        .or_insert_with(|| vec![Value::Null; names.len()]);
                    if *clear_before {
                        slots.fill(Value::Null);
                    }
                    apply_bindings_to_slots(names, slots, bindings);
                    let rendered = render_bound_oracle_sql(tmpl, names, slots);
                    let _ = writeln!(out, "{rendered}");
                }
            }
            SimOp::WithTransactionBatch {
                ops,
                abort_intentionally,
            } => {
                out.push_str("BEGIN;\n");
                export_slice(ops, templates, bound_slots, out);
                if *abort_intentionally {
                    out.push_str("ROLLBACK;\n");
                } else {
                    out.push_str("COMMIT;\n");
                }
            }
            SimOp::ReopenMainHandle => out.push_str("-- REOPEN_MAIN_HANDLE\n"),
            SimOp::PeerHandleRead { sql, .. } => {
                let _ = writeln!(out, "-- PEER_READ: {sql}");
            }
        }
    }
}

/// Applies [`PreparedBinding`] updates onto an ordered `slots` slice for oracle rendering.
pub(crate) fn apply_bindings_to_slots(
    param_names: &[String],
    slots: &mut [Value],
    bindings: &[PreparedBinding],
) {
    for b in bindings {
        match b {
            PreparedBinding::Positional { index, value } => {
                if let Some(pos) = index.checked_sub(1).filter(|&i| i < slots.len()) {
                    slots[pos] = value.clone();
                }
            }
            PreparedBinding::Named { name, value } => {
                if let Some(pos) = param_names.iter().position(|n| n == name)
                    && pos < slots.len()
                {
                    slots[pos] = value.clone();
                }
            }
        }
    }
}
