//! Core SQLite scalar functions and `||` concatenation coercion helpers.

use std::borrow::Cow;
use std::fmt::Write as _;

use sqlite_types::Value;

use crate::execution::EngineError;

/// Maximum padding width allowed in `printf`/`format` to guard against accidental OOM.
const MAX_PRINTF_WIDTH: usize = 1_000_000;

/// Evaluates SQLite `||` string concatenation with exact SQLite coercion semantics.
///
/// If either operand is `NULL`, the result is `NULL`. Otherwise both operands are coerced
/// to text matching SQLite formatting rules and concatenated into a [`Value::Text`].
#[must_use]
pub(crate) fn eval_concat(lhs: &Value, rhs: &Value) -> Value {
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Value::Null;
    }
    let left = value_to_text(lhs);
    let right = value_to_text(rhs);
    let mut out = String::with_capacity(left.len() + right.len());
    out.push_str(&left);
    out.push_str(&right);
    Value::Text(out)
}

/// Returns `true` if `name` (case-insensitive) is an extra scalar function handled by this module.
#[must_use]
pub(crate) fn is_extra_scalar_function(name: &str) -> bool {
    matches!(
        name.to_ascii_uppercase().as_str(),
        "RANDOM"
            | "RANDOMBLOB"
            | "PRINTF"
            | "FORMAT"
            | "UNICODE"
            | "CHAR"
            | "HEX"
            | "UNHEX"
            | "IIF"
            | "SIGN"
            | "CONCAT"
            | "CONCAT_WS"
            | "OCTET_LENGTH"
    )
}

/// Returns the valid `(min_args, max_args)` arity bounds for an extra scalar function, or `None` if unknown.
#[must_use]
pub(crate) fn extra_scalar_arity(name: &str) -> Option<(usize, Option<usize>)> {
    match name.to_ascii_uppercase().as_str() {
        "RANDOM" => Some((0, Some(0))),
        "PRINTF" | "FORMAT" | "CONCAT" => Some((1, None)),
        "CONCAT_WS" | "IIF" => Some((2, None)),
        "RANDOMBLOB" | "UNICODE" | "HEX" | "SIGN" | "OCTET_LENGTH" => Some((1, Some(1))),
        "CHAR" => Some((0, None)),
        "UNHEX" => Some((1, Some(2))),
        _ => None,
    }
}

/// Evaluates an extra SQLite scalar function.
///
/// # Errors
///
/// Returns [`EngineError`] if the function name is unsupported or receives invalid arguments.
pub(crate) fn eval_extra_scalar_function(name: &str, args: &[Value]) -> Result<Value, EngineError> {
    let upper = name.to_ascii_uppercase();
    let Some((min_args, max_args)) = extra_scalar_arity(&upper) else {
        return Err(EngineError::Execution(format!(
            "unsupported scalar function: {name}"
        )));
    };
    if args.len() < min_args || max_args.is_some_and(|max| args.len() > max) {
        return Err(EngineError::Execution(format!(
            "wrong number of arguments to function {name}()"
        )));
    }

    match upper.as_str() {
        "RANDOM" => {
            let mut b = [0; 8];
            crate::runtime::hooks(|h| h.fill_random_bytes(&mut b));
            let v = i64::from_le_bytes(b);
            Ok(Value::Integer(if v == i64::MIN { 0 } else { v }))
        }
        "RANDOMBLOB" => {
            let len =
                usize::try_from(cast_to_i64(&args[0]).max(1)).map_err(|_| EngineError::TooBig)?;
            if len > crate::runtime::limits().max_row_bytes {
                return Err(EngineError::TooBig);
            }
            let mut bytes = vec![0; len];
            crate::runtime::hooks(|h| h.fill_random_bytes(&mut bytes));
            Ok(Value::Blob(bytes))
        }
        "PRINTF" | "FORMAT" => {
            if matches!(args[0], Value::Null) {
                return Ok(Value::Null);
            }
            let fmt = value_to_text(&args[0]);
            Ok(Value::Text(eval_sqlite_printf(&fmt, &args[1..])))
        }
        "UNICODE" => Ok(eval_unicode(&args[0])),
        "CHAR" => Ok(eval_char(args)),
        "HEX" => Ok(eval_hex(&args[0])),
        "UNHEX" => Ok(eval_unhex(&args[0], args.get(1))),
        "IIF" => Ok(eval_iif(args)),
        "SIGN" => Ok(eval_sign(&args[0])),
        "CONCAT" => Ok(eval_concat_fn(args)),
        "CONCAT_WS" => Ok(eval_concat_ws(&args[0], &args[1..])),
        "OCTET_LENGTH" => Ok(eval_octet_length(&args[0])),
        _ => Err(EngineError::Execution(format!(
            "unsupported scalar function: {name}"
        ))),
    }
}

fn eval_unicode(val: &Value) -> Value {
    if matches!(val, Value::Null) {
        return Value::Null;
    }
    let text = value_to_text(val);
    match text.chars().next() {
        Some(ch) => Value::Integer(i64::from(u32::from(ch))),
        None => Value::Null,
    }
}

fn eval_char(args: &[Value]) -> Value {
    let mut out = String::with_capacity(args.len());
    for arg in args {
        if matches!(arg, Value::Null) {
            out.push('\0');
            continue;
        }
        let cp = cast_to_i64(arg);
        if cp >= 0
            && let Ok(code) = u32::try_from(cp)
            && let Some(ch) = char::from_u32(code)
        {
            out.push(ch);
        } else {
            out.push('\u{FFFD}');
        }
    }
    Value::Text(out)
}

fn eval_hex(val: &Value) -> Value {
    if matches!(val, Value::Null) {
        return Value::Text(String::new());
    }
    let text_cow;
    let bytes: &[u8] = match val {
        Value::Blob(b) => b.as_slice(),
        other => {
            text_cow = value_to_text(other);
            text_cow.as_bytes()
        }
    };
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02X}");
    }
    Value::Text(out)
}

fn eval_unhex(input: &Value, ignore: Option<&Value>) -> Value {
    if matches!(input, Value::Null) {
        return Value::Null;
    }
    let ignore_chars: Vec<char> = match ignore {
        Some(Value::Null) => return Value::Null,
        Some(v) => value_to_text(v).chars().collect(),
        None => Vec::new(),
    };
    let text = value_to_text(input);
    let mut out = Vec::with_capacity(text.len() / 2);
    let mut high_nibble: Option<u8> = None;

    for ch in text.chars() {
        if let Some(nibble) = hex_nibble(ch) {
            if let Some(hi) = high_nibble.take() {
                out.push((hi << 4) | nibble);
            } else {
                high_nibble = Some(nibble);
            }
        } else if high_nibble.is_none() && ignore_chars.contains(&ch) {
        } else {
            return Value::Null;
        }
    }

    if high_nibble.is_some() {
        return Value::Null;
    }
    Value::Blob(out)
}

fn hex_nibble(ch: char) -> Option<u8> {
    match ch {
        '0'..='9' => Some(ch as u8 - b'0'),
        'a'..='f' => Some(ch as u8 - b'a' + 10),
        'A'..='F' => Some(ch as u8 - b'A' + 10),
        _ => None,
    }
}

fn eval_iif(args: &[Value]) -> Value {
    let mut i = 0;
    while i + 1 < args.len() {
        if is_truthy(&args[i]) {
            return args[i + 1].clone();
        }
        i += 2;
    }
    if i < args.len() {
        args[i].clone()
    } else {
        Value::Null
    }
}

fn eval_sign(val: &Value) -> Value {
    match val {
        Value::Null => Value::Null,
        Value::Integer(n) => Value::Integer(n.signum()),
        Value::Real(f) => float_sign(*f),
        Value::Text(s) => parse_strict_f64(s).map_or(Value::Null, float_sign),
        Value::Blob(b) => {
            parse_strict_f64(&String::from_utf8_lossy(b)).map_or(Value::Null, float_sign)
        }
    }
}

fn float_sign(f: f64) -> Value {
    if f.is_nan() {
        Value::Null
    } else if f > 0.0 {
        Value::Integer(1)
    } else if f < 0.0 {
        Value::Integer(-1)
    } else {
        Value::Integer(0)
    }
}

fn parse_strict_f64(s: &str) -> Option<f64> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (val, consumed) = parse_prefix_f64(trimmed)?;
    if consumed == trimmed.len() {
        Some(val)
    } else {
        None
    }
}

fn eval_concat_fn(args: &[Value]) -> Value {
    let mut out = String::new();
    for arg in args {
        if !matches!(arg, Value::Null) {
            out.push_str(&value_to_text(arg));
        }
    }
    Value::Text(out)
}

fn eval_concat_ws(sep_val: &Value, args: &[Value]) -> Value {
    if matches!(sep_val, Value::Null) {
        return Value::Null;
    }
    let sep = value_to_text(sep_val);
    let mut out = String::new();
    let mut first = true;
    for arg in args {
        if matches!(arg, Value::Null) {
            continue;
        }
        if !first {
            out.push_str(&sep);
        }
        out.push_str(&value_to_text(arg));
        first = false;
    }
    Value::Text(out)
}

fn eval_octet_length(val: &Value) -> Value {
    match val {
        Value::Null => Value::Null,
        Value::Blob(b) => Value::Integer(i64::try_from(b.len()).unwrap_or(i64::MAX)),
        other => Value::Integer(i64::try_from(value_to_text(other).len()).unwrap_or(i64::MAX)),
    }
}

fn is_truthy(val: &Value) -> bool {
    match val {
        Value::Null => false,
        Value::Integer(n) => *n != 0,
        Value::Real(f) => *f != 0.0,
        Value::Text(s) => parse_prefix_f64(s.trim_start()).is_some_and(|(f, _)| f != 0.0),
        Value::Blob(b) => {
            parse_prefix_f64(String::from_utf8_lossy(b).trim_start()).is_some_and(|(f, _)| f != 0.0)
        }
    }
}

fn value_to_text(val: &Value) -> Cow<'_, str> {
    match val {
        Value::Null => Cow::Borrowed(""),
        Value::Integer(i) => Cow::Owned(i.to_string()),
        Value::Real(f) => Cow::Owned(sqlite_types::format_sqlite_real(*f)),
        Value::Text(s) => Cow::Borrowed(s.as_str()),
        Value::Blob(b) => Cow::Owned(String::from_utf8_lossy(b).into_owned()),
    }
}

#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
fn cast_to_i64(val: &Value) -> i64 {
    match val {
        Value::Null => 0,
        Value::Integer(i) => *i,
        Value::Real(f) => {
            if f.is_nan() {
                0
            } else if *f >= i64::MAX as f64 {
                i64::MAX
            } else if *f <= i64::MIN as f64 {
                i64::MIN
            } else {
                *f as i64
            }
        }
        Value::Text(s) => parse_prefix_i64(s),
        Value::Blob(b) => parse_prefix_i64(&String::from_utf8_lossy(b)),
    }
}

#[allow(clippy::cast_precision_loss)]
fn cast_to_f64(val: &Value) -> f64 {
    match val {
        Value::Null => 0.0,
        Value::Integer(i) => *i as f64,
        Value::Real(f) => *f,
        Value::Text(s) => parse_prefix_f64(s.trim_start()).map_or(0.0, |(v, _)| v),
        Value::Blob(b) => {
            parse_prefix_f64(String::from_utf8_lossy(b).trim_start()).map_or(0.0, |(v, _)| v)
        }
    }
}

fn parse_prefix_i64(s: &str) -> i64 {
    let trimmed = s.trim_start();
    let bytes = trimmed.as_bytes();
    if bytes.is_empty() {
        return 0;
    }
    let mut i = 0;
    if bytes[0] == b'+' || bytes[0] == b'-' {
        i = 1;
    }
    let digit_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == digit_start {
        return 0;
    }
    trimmed[..i].parse::<i64>().unwrap_or_else(
        |_| {
            if bytes[0] == b'-' { i64::MIN } else { i64::MAX }
        },
    )
}

fn parse_prefix_f64(s: &str) -> Option<(f64, usize)> {
    let bytes = s.as_bytes();
    let mut i = 0;
    if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
        i += 1;
    }
    let mut saw_digit = false;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        saw_digit = true;
        i += 1;
    }
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            saw_digit = true;
            i += 1;
        }
    }
    if !saw_digit {
        return None;
    }
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        let exp_start = i;
        i += 1;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
            i += 1;
        }
        let exp_digits = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == exp_digits {
            i = exp_start;
        }
    }
    s[..i].parse::<f64>().ok().map(|v| (v, i))
}

#[derive(Default)]
#[allow(clippy::struct_excessive_bools)]
struct PrintfSpec {
    left_align: bool,
    plus_sign: bool,
    space_sign: bool,
    zero_pad: bool,
    alt_form: bool,
    alt_form2: bool,
    thousands: bool,
    width: usize,
    prec: Option<usize>,
}

fn eval_sqlite_printf(fmt: &str, args: &[Value]) -> String {
    let mut out = String::new();
    let bytes = fmt.as_bytes();
    let mut i = 0;
    let mut arg_idx = 0;

    while i < bytes.len() {
        if bytes[i] != b'%' {
            let ch = fmt[i..].chars().next().unwrap_or('\0');
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        i += 1;
        if i >= bytes.len() {
            break;
        }
        if bytes[i] == b'%' {
            out.push('%');
            i += 1;
            continue;
        }

        let mut spec = PrintfSpec::default();
        while i < bytes.len() {
            match bytes[i] {
                b'-' => spec.left_align = true,
                b'+' => spec.plus_sign = true,
                b' ' => spec.space_sign = true,
                b'0' => spec.zero_pad = true,
                b'#' => spec.alt_form = true,
                b',' => spec.thousands = true,
                b'!' => spec.alt_form2 = true,
                _ => break,
            }
            i += 1;
        }

        if i < bytes.len() && bytes[i] == b'*' {
            i += 1;
            let w_val = args.get(arg_idx).unwrap_or(&Value::Null);
            arg_idx += 1;
            let w = cast_to_i64(w_val);
            if w < 0 {
                spec.left_align = true;
                spec.width = usize::try_from(w.unsigned_abs()).unwrap_or(MAX_PRINTF_WIDTH);
            } else {
                spec.width = usize::try_from(w).unwrap_or(MAX_PRINTF_WIDTH);
            }
        } else {
            let w_start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i > w_start {
                spec.width = fmt[w_start..i].parse::<usize>().unwrap_or(MAX_PRINTF_WIDTH);
            }
        }
        spec.width = spec.width.min(MAX_PRINTF_WIDTH);

        if i < bytes.len() && bytes[i] == b'.' {
            i += 1;
            if i < bytes.len() && bytes[i] == b'*' {
                i += 1;
                let p_val = args.get(arg_idx).unwrap_or(&Value::Null);
                arg_idx += 1;
                let p = cast_to_i64(p_val);
                spec.prec = Some(
                    usize::try_from(p.unsigned_abs())
                        .unwrap_or(MAX_PRINTF_WIDTH)
                        .min(MAX_PRINTF_WIDTH),
                );
            } else {
                let p_start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                spec.prec = Some(
                    fmt[p_start..i]
                        .parse::<usize>()
                        .unwrap_or(0)
                        .min(MAX_PRINTF_WIDTH),
                );
            }
        }

        // Skip optional C length modifiers (l, ll, z, h, etc.)
        while i < bytes.len() && matches!(bytes[i], b'l' | b'h' | b'z') {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }

        let conv = bytes[i];
        i += 1;
        let val = args.get(arg_idx).unwrap_or(&Value::Null);
        arg_idx += 1;

        format_conversion(&mut out, conv, &spec, val);
    }

    out
}

#[allow(clippy::too_many_lines)]
fn format_conversion(out: &mut String, conv: u8, spec: &PrintfSpec, val: &Value) {
    match conv {
        b'd' | b'i' => {
            let n = cast_to_i64(val);
            let negative = n < 0;
            let prefix = if negative {
                "-"
            } else if spec.plus_sign {
                "+"
            } else if spec.space_sign {
                " "
            } else {
                ""
            };
            let mut digits = n.unsigned_abs().to_string();
            if spec.thousands {
                digits = insert_thousands_commas(&digits);
            }
            if let Some(p) = spec.prec
                && p > digits.len()
            {
                let zeros = "0".repeat(p - digits.len());
                digits.insert_str(0, &zeros);
            }
            let zero_pad = spec.zero_pad && !spec.left_align;
            push_padded(out, prefix, &digits, spec.width, spec.left_align, zero_pad);
        }
        b'u' => {
            let n = cast_to_i64(val).cast_unsigned();
            let mut digits = n.to_string();
            if spec.thousands {
                digits = insert_thousands_commas(&digits);
            }
            if let Some(p) = spec.prec
                && p > digits.len()
            {
                let zeros = "0".repeat(p - digits.len());
                digits.insert_str(0, &zeros);
            }
            let zero_pad = spec.zero_pad && !spec.left_align;
            push_padded(out, "", &digits, spec.width, spec.left_align, zero_pad);
        }
        b'o' => {
            let n = cast_to_i64(val).cast_unsigned();
            let mut digits = format!("{n:o}");
            if let Some(p) = spec.prec
                && p > digits.len()
            {
                let zeros = "0".repeat(p - digits.len());
                digits.insert_str(0, &zeros);
            }
            let prefix = if spec.alt_form && !digits.starts_with('0') {
                "0"
            } else {
                ""
            };
            let zero_pad = spec.zero_pad && !spec.left_align;
            push_padded(out, prefix, &digits, spec.width, spec.left_align, zero_pad);
        }
        b'x' | b'X' => {
            let upper = conv == b'X';
            let n = cast_to_i64(val).cast_unsigned();
            let mut digits = if upper {
                format!("{n:X}")
            } else {
                format!("{n:x}")
            };
            if let Some(p) = spec.prec
                && p > digits.len()
            {
                let zeros = "0".repeat(p - digits.len());
                digits.insert_str(0, &zeros);
            }
            let prefix = if spec.alt_form && n != 0 {
                if upper { "0X" } else { "0x" }
            } else {
                ""
            };
            let zero_pad = spec.zero_pad && !spec.left_align;
            push_padded(out, prefix, &digits, spec.width, spec.left_align, zero_pad);
        }
        b'f' | b'F' | b'e' | b'E' | b'g' | b'G' => {
            let f = cast_to_f64(val);
            let (prefix, body) = format_float_parts(f, conv, spec);
            let zero_pad = spec.zero_pad && !spec.left_align && f.is_finite();
            push_padded(out, prefix, &body, spec.width, spec.left_align, zero_pad);
        }
        b's' | b'z' => {
            let text = if matches!(val, Value::Null) {
                Cow::Borrowed("")
            } else {
                value_to_text(val)
            };
            let sliced = if let Some(p) = spec.prec {
                truncate_chars(&text, p)
            } else {
                text.as_ref()
            };
            push_padded_chars(out, sliced, spec.width, spec.left_align);
        }
        b'q' => {
            let formatted = if matches!(val, Value::Null) {
                "(NULL)".to_owned()
            } else {
                value_to_text(val).replace('\'', "''")
            };
            let sliced = if let Some(p) = spec.prec {
                truncate_chars(&formatted, p)
            } else {
                formatted.as_str()
            };
            push_padded_chars(out, sliced, spec.width, spec.left_align);
        }
        b'Q' => {
            let formatted = if matches!(val, Value::Null) {
                "NULL".to_owned()
            } else {
                format!("'{}'", value_to_text(val).replace('\'', "''"))
            };
            let sliced = if let Some(p) = spec.prec {
                truncate_chars(&formatted, p)
            } else {
                formatted.as_str()
            };
            push_padded_chars(out, sliced, spec.width, spec.left_align);
        }
        b'w' => {
            let formatted = if matches!(val, Value::Null) {
                "(NULL)".to_owned()
            } else {
                value_to_text(val).replace('"', "\"\"")
            };
            let sliced = if let Some(p) = spec.prec {
                truncate_chars(&formatted, p)
            } else {
                formatted.as_str()
            };
            push_padded_chars(out, sliced, spec.width, spec.left_align);
        }
        b'c' => {
            let ch = if matches!(val, Value::Null) {
                '\0'
            } else {
                value_to_text(val).chars().next().unwrap_or('\0')
            };
            let repeat = spec.prec.unwrap_or(1);
            let mut body = String::with_capacity(repeat * ch.len_utf8());
            for _ in 0..repeat {
                body.push(ch);
            }
            push_padded_chars(out, &body, spec.width, spec.left_align);
        }
        _ => {}
    }
}

fn format_float_parts(f: f64, conv: u8, spec: &PrintfSpec) -> (&'static str, String) {
    if f.is_nan() {
        return ("", "NaN".to_owned());
    }
    let negative = f.is_sign_negative() && f != 0.0;
    let prefix = if negative {
        "-"
    } else if spec.plus_sign {
        "+"
    } else if spec.space_sign {
        " "
    } else {
        ""
    };
    if f.is_infinite() {
        return (prefix, "Inf".to_owned());
    }
    let abs = f.abs();
    let prec = spec.prec.unwrap_or(6);
    let body = match conv {
        b'f' | b'F' => {
            let mut s = format!("{abs:.prec$}");
            if spec.alt_form && prec == 0 && !s.contains('.') {
                s.push('.');
            }
            s
        }
        b'e' | b'E' => format_scientific_float(abs, prec, conv == b'E', spec.alt_form),
        b'g' | b'G' => {
            if spec.alt_form2 {
                sqlite_types::format_sqlite_real_generic(abs, prec, conv == b'G', true)
            } else {
                format_general_float(abs, prec, conv == b'G', spec.alt_form)
            }
        }
        _ => format!("{abs}"),
    };
    (prefix, body)
}

fn format_scientific_float(abs: f64, prec: usize, upper: bool, alt_form: bool) -> String {
    let raw = if upper {
        format!("{abs:.prec$E}")
    } else {
        format!("{abs:.prec$e}")
    };
    let e_char = if upper { 'E' } else { 'e' };
    let Some(e_pos) = raw.find(e_char) else {
        return raw;
    };
    let mut mantissa = raw[..e_pos].to_owned();
    if alt_form && prec == 0 && !mantissa.contains('.') {
        mantissa.push('.');
    }
    let exp_num: i32 = raw[e_pos + 1..].parse().unwrap_or(0);
    let sign = if exp_num < 0 { '-' } else { '+' };
    let exp_abs = exp_num.unsigned_abs();
    format!("{mantissa}{e_char}{sign}{exp_abs:02}")
}

fn format_general_float(val: f64, prec: usize, upper: bool, alt_form: bool) -> String {
    let abs = val.abs();
    let sign_prefix = if val.is_sign_negative() && abs != 0.0 {
        "-"
    } else {
        ""
    };
    let p = prec.max(1);
    let exp = if abs == 0.0 {
        0
    } else {
        #[allow(clippy::cast_possible_truncation)]
        {
            abs.log10().floor() as i32
        }
    };
    let p_i32 = i32::try_from(p).unwrap_or(i32::MAX);
    if exp < -4 || exp >= p_i32 {
        let mut s = format_scientific_float(abs, p - 1, upper, alt_form);
        if !alt_form {
            let e_char = if upper { 'E' } else { 'e' };
            if let Some(e_pos) = s.find(e_char) {
                let trimmed = trim_trailing_zeros(&s[..e_pos]).to_owned();
                let exp_part = s[e_pos..].to_owned();
                s = format!("{trimmed}{exp_part}");
            }
        }
        format!("{sign_prefix}{s}")
    } else {
        let frac_digits = usize::try_from((p_i32 - 1 - exp).max(0)).unwrap_or(0);
        let mut s = format!("{abs:.frac_digits$}");
        if alt_form {
            if !s.contains('.') {
                s.push('.');
            }
        } else {
            s = trim_trailing_zeros(&s).to_owned();
        }
        format!("{sign_prefix}{s}")
    }
}

fn trim_trailing_zeros(s: &str) -> &str {
    if !s.contains('.') {
        return s;
    }
    let trimmed = s.trim_end_matches('0');
    trimmed.strip_suffix('.').unwrap_or(trimmed)
}

fn insert_thousands_commas(digits: &str) -> String {
    let len = digits.len();
    if len <= 3 {
        return digits.to_owned();
    }
    let mut out = String::with_capacity(len + (len - 1) / 3);
    for (idx, ch) in digits.chars().enumerate() {
        if idx > 0 && (len - idx).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

fn truncate_chars(s: &str, max_chars: usize) -> &str {
    match s.char_indices().nth(max_chars) {
        Some((byte_idx, _)) => &s[..byte_idx],
        None => s,
    }
}

fn push_padded(
    out: &mut String,
    prefix: &str,
    body: &str,
    width: usize,
    left_align: bool,
    zero_pad: bool,
) {
    let content_len = prefix.len() + body.len();
    let pad = width.saturating_sub(content_len);
    if left_align {
        out.push_str(prefix);
        out.push_str(body);
        for _ in 0..pad {
            out.push(' ');
        }
    } else if zero_pad {
        out.push_str(prefix);
        for _ in 0..pad {
            out.push('0');
        }
        out.push_str(body);
    } else {
        for _ in 0..pad {
            out.push(' ');
        }
        out.push_str(prefix);
        out.push_str(body);
    }
}

fn push_padded_chars(out: &mut String, text: &str, width: usize, left_align: bool) {
    let char_len = text.chars().count();
    let pad = width.saturating_sub(char_len);
    if left_align {
        out.push_str(text);
        for _ in 0..pad {
            out.push(' ');
        }
    } else {
        for _ in 0..pad {
            out.push(' ');
        }
        out.push_str(text);
    }
}

#[cfg(test)]
#[allow(
    clippy::approx_constant,
    clippy::needless_pass_by_value,
    clippy::too_many_lines,
    clippy::unreadable_literal
)]
mod tests {
    use super::*;

    fn call(name: &str, args: Vec<Value>) -> Value {
        eval_extra_scalar_function(name, &args).expect("scalar call should succeed")
    }

    #[test]
    fn concat_coercion_and_null_propagation() {
        assert_eq!(
            eval_concat(&Value::Integer(1), &Value::Integer(2)),
            Value::Text("12".to_owned())
        );
        assert_eq!(
            eval_concat(&Value::Real(1.0), &Value::Real(2.5)),
            Value::Text("1.02.5".to_owned())
        );
        assert_eq!(
            eval_concat(&Value::Real(1e20), &Value::Text(String::new())),
            Value::Text("1.0e+20".to_owned())
        );
        assert_eq!(
            eval_concat(&Value::Real(1e-5), &Value::Text(String::new())),
            Value::Text("1.0e-05".to_owned())
        );
        assert_eq!(
            eval_concat(&Value::Blob(b"ab".to_vec()), &Value::Text("c".to_owned())),
            Value::Text("abc".to_owned())
        );
        assert_eq!(
            eval_concat(&Value::Blob(b"ab".to_vec()), &Value::Blob(b"cd".to_vec())),
            Value::Text("abcd".to_owned())
        );
        assert_eq!(
            eval_concat(&Value::Text("a".to_owned()), &Value::Null),
            Value::Null
        );
        assert_eq!(
            eval_concat(&Value::Null, &Value::Text("b".to_owned())),
            Value::Null
        );
    }

    #[test]
    fn printf_and_format_parity() {
        assert_eq!(
            call(
                "printf",
                vec![
                    Value::Text("%d|%5d|%-5d|%05d|%+d|% d".to_owned()),
                    Value::Integer(42),
                    Value::Integer(42),
                    Value::Integer(42),
                    Value::Integer(42),
                    Value::Integer(42),
                    Value::Integer(42),
                ]
            ),
            Value::Text("42|   42|42   |00042|+42| 42".to_owned())
        );
        assert_eq!(
            call(
                "format",
                vec![
                    Value::Text("%05d|%+05d|% 05d|%05.3d|%.3d|%.0d".to_owned()),
                    Value::Integer(-42),
                    Value::Integer(42),
                    Value::Integer(42),
                    Value::Integer(7),
                    Value::Integer(7),
                    Value::Integer(0),
                ]
            ),
            Value::Text("-0042|+0042| 0042|00007|007|0".to_owned())
        );
        assert_eq!(
            call(
                "printf",
                vec![
                    Value::Text("%x|%X|%#x|%#X|%o|%#o|%#x|%#o".to_owned()),
                    Value::Integer(255),
                    Value::Integer(255),
                    Value::Integer(255),
                    Value::Integer(255),
                    Value::Integer(8),
                    Value::Integer(8),
                    Value::Integer(0),
                    Value::Integer(0),
                ]
            ),
            Value::Text("ff|FF|0xff|0XFF|10|010|0|0".to_owned())
        );
        assert_eq!(
            call(
                "printf",
                vec![Value::Text("%u".to_owned()), Value::Integer(-1)]
            ),
            Value::Text("18446744073709551615".to_owned())
        );
        assert_eq!(
            call(
                "printf",
                vec![
                    Value::Text("%f|%.2f|%+.2f|%#.0f|%10.2f|%-10.2f|%010.2f".to_owned()),
                    Value::Real(3.14159),
                    Value::Real(3.14159),
                    Value::Real(3.14),
                    Value::Real(3.0),
                    Value::Real(3.14),
                    Value::Real(3.14),
                    Value::Real(3.14),
                ]
            ),
            Value::Text("3.141590|3.14|+3.14|3.|      3.14|3.14      |0000003.14".to_owned())
        );
        assert_eq!(
            call(
                "printf",
                vec![
                    Value::Text("%e|%E|%.2e|%.2E".to_owned()),
                    Value::Real(1234.5),
                    Value::Real(1234.5),
                    Value::Real(0.00123),
                    Value::Real(0.0),
                ]
            ),
            Value::Text("1.234500e+03|1.234500E+03|1.23e-03|0.00E+00".to_owned())
        );
        assert_eq!(
            call(
                "printf",
                vec![
                    Value::Text("%g|%G|%.3g|%#g|%.4g".to_owned()),
                    Value::Real(1234.5),
                    Value::Real(1234.5),
                    Value::Real(0.00001234),
                    Value::Real(1.0),
                    Value::Real(1200.0),
                ]
            ),
            Value::Text("1234.5|1234.5|1.23e-05|1.00000|1200".to_owned())
        );
        assert_eq!(
            call(
                "printf",
                vec![
                    Value::Text("%*d|%.*f|%*.*s|%-*d|%*d".to_owned()),
                    Value::Integer(5),
                    Value::Integer(42),
                    Value::Integer(2),
                    Value::Real(3.14159),
                    Value::Integer(6),
                    Value::Integer(3),
                    Value::Text("abcdef".to_owned()),
                    Value::Integer(5),
                    Value::Integer(42),
                    Value::Integer(-5),
                    Value::Integer(42),
                ]
            ),
            Value::Text("   42|3.14|   abc|42   |42   ".to_owned())
        );
        assert_eq!(
            call(
                "printf",
                vec![
                    Value::Text("%q|%Q|%w".to_owned()),
                    Value::Text("it's".to_owned()),
                    Value::Text("it's".to_owned()),
                    Value::Text("a\"b".to_owned()),
                ]
            ),
            Value::Text("it''s|'it''s'|a\"\"b".to_owned())
        );
        assert_eq!(
            call(
                "printf",
                vec![
                    Value::Text("%q|%Q|%w".to_owned()),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ]
            ),
            Value::Text("(NULL)|NULL|(NULL)".to_owned())
        );
        assert_eq!(
            call(
                "printf",
                vec![
                    Value::Text("%c|%3c|%-3c|%c|%.3c".to_owned()),
                    Value::Text("abc".to_owned()),
                    Value::Text("x".to_owned()),
                    Value::Text("x".to_owned()),
                    Value::Null,
                    Value::Text("x".to_owned()),
                ]
            ),
            Value::Text("a|  x|x  |\0|xxx".to_owned())
        );
        assert_eq!(
            call("printf", vec![Value::Text("%d|%s|%f|%g|%x|%Q".to_owned())]),
            Value::Text("0||0.000000|0|0|NULL".to_owned())
        );
        assert_eq!(
            call("printf", vec![Value::Text("%%".to_owned())]),
            Value::Text("%".to_owned())
        );
        assert_eq!(
            call("printf", vec![Value::Null, Value::Integer(1)]),
            Value::Null
        );
        assert_eq!(
            call(
                "printf",
                vec![Value::Text("%,d".to_owned()), Value::Integer(1_234_567)]
            ),
            Value::Text("1,234,567".to_owned())
        );
        assert_eq!(
            call(
                "printf",
                vec![
                    Value::Text("%*.*f".to_owned()),
                    Value::Integer(8),
                    Value::Integer(-2),
                    Value::Real(3.14159),
                ]
            ),
            Value::Text("    3.14".to_owned())
        );
    }

    #[test]
    fn unicode_char_hex_unhex() {
        assert_eq!(call("unicode", vec![Value::Null]), Value::Null);
        assert_eq!(
            call("unicode", vec![Value::Text(String::new())]),
            Value::Null
        );
        assert_eq!(
            call("unicode", vec![Value::Text("A".to_owned())]),
            Value::Integer(65)
        );
        assert_eq!(
            call("unicode", vec![Value::Text("€".to_owned())]),
            Value::Integer(8364)
        );
        assert_eq!(
            call("unicode", vec![Value::Integer(123)]),
            Value::Integer(49)
        );

        assert_eq!(call("char", vec![]), Value::Text(String::new()));
        assert_eq!(
            call(
                "char",
                vec![Value::Integer(65), Value::Integer(66), Value::Integer(67)]
            ),
            Value::Text("ABC".to_owned())
        );
        assert_eq!(
            call(
                "char",
                vec![Value::Integer(65), Value::Null, Value::Integer(66)]
            ),
            Value::Text("A\0B".to_owned())
        );
        assert_eq!(
            call("char", vec![Value::Integer(-1)]),
            Value::Text("\u{FFFD}".to_owned())
        );

        assert_eq!(call("hex", vec![Value::Null]), Value::Text(String::new()));
        assert_eq!(
            call("hex", vec![Value::Blob(vec![0x00, 0xFF, 0x1A])]),
            Value::Text("00FF1A".to_owned())
        );
        assert_eq!(
            call("hex", vec![Value::Integer(123)]),
            Value::Text("313233".to_owned())
        );

        assert_eq!(
            call("unhex", vec![Value::Text("6162".to_owned())]),
            Value::Blob(b"ab".to_vec())
        );
        assert_eq!(
            call(
                "unhex",
                vec![Value::Text("61-62".to_owned()), Value::Text("-".to_owned())]
            ),
            Value::Blob(b"ab".to_vec())
        );
        assert_eq!(
            call("unhex", vec![Value::Text("zz".to_owned())]),
            Value::Null
        );
        assert_eq!(
            call("unhex", vec![Value::Text("123".to_owned())]),
            Value::Null
        );
        assert_eq!(call("unhex", vec![Value::Null]), Value::Null);
        assert_eq!(
            call("unhex", vec![Value::Text("6162".to_owned()), Value::Null]),
            Value::Null
        );
    }

    #[test]
    fn iif_sign_concat_concat_ws_octet_length() {
        assert_eq!(
            call(
                "iif",
                vec![
                    Value::Integer(1),
                    Value::Text("a".to_owned()),
                    Value::Text("b".to_owned()),
                ]
            ),
            Value::Text("a".to_owned())
        );
        assert_eq!(
            call(
                "iif",
                vec![
                    Value::Null,
                    Value::Text("a".to_owned()),
                    Value::Text("b".to_owned()),
                ]
            ),
            Value::Text("b".to_owned())
        );
        assert_eq!(
            call("iif", vec![Value::Integer(0), Value::Text("a".to_owned())]),
            Value::Null
        );
        assert_eq!(
            call(
                "iif",
                vec![
                    Value::Integer(0),
                    Value::Text("a".to_owned()),
                    Value::Integer(1),
                    Value::Text("b".to_owned()),
                    Value::Text("c".to_owned()),
                ]
            ),
            Value::Text("b".to_owned())
        );

        assert_eq!(call("sign", vec![Value::Null]), Value::Null);
        assert_eq!(call("sign", vec![Value::Integer(-5)]), Value::Integer(-1));
        assert_eq!(call("sign", vec![Value::Integer(0)]), Value::Integer(0));
        assert_eq!(call("sign", vec![Value::Integer(5)]), Value::Integer(1));
        assert_eq!(call("sign", vec![Value::Real(-0.0)]), Value::Integer(0));
        assert_eq!(call("sign", vec![Value::Real(f64::NAN)]), Value::Null);
        assert_eq!(
            call("sign", vec![Value::Text("-3.2".to_owned())]),
            Value::Integer(-1)
        );
        assert_eq!(
            call("sign", vec![Value::Text("abc".to_owned())]),
            Value::Null
        );

        assert_eq!(
            call(
                "concat",
                vec![
                    Value::Text("a".to_owned()),
                    Value::Null,
                    Value::Integer(1),
                    Value::Real(2.5),
                ]
            ),
            Value::Text("a12.5".to_owned())
        );
        assert_eq!(
            call("concat", vec![Value::Null, Value::Null]),
            Value::Text(String::new())
        );
        assert_eq!(
            call(
                "concat_ws",
                vec![
                    Value::Text(",".to_owned()),
                    Value::Text("a".to_owned()),
                    Value::Null,
                    Value::Text(String::new()),
                    Value::Integer(1),
                ]
            ),
            Value::Text("a,,1".to_owned())
        );
        assert_eq!(
            call("concat_ws", vec![Value::Null, Value::Text("a".to_owned())]),
            Value::Null
        );

        assert_eq!(call("octet_length", vec![Value::Null]), Value::Null);
        assert_eq!(
            call("octet_length", vec![Value::Text("abc".to_owned())]),
            Value::Integer(3)
        );
        assert_eq!(
            call("octet_length", vec![Value::Text("€".to_owned())]),
            Value::Integer(3)
        );
        assert_eq!(
            call("octet_length", vec![Value::Blob(vec![0, 1, 2, 3])]),
            Value::Integer(4)
        );
        assert_eq!(
            call("octet_length", vec![Value::Integer(12345)]),
            Value::Integer(5)
        );
    }

    #[test]
    fn arity_errors() {
        assert!(eval_extra_scalar_function("unicode", &[]).is_err());
        assert!(eval_extra_scalar_function("hex", &[Value::Null, Value::Null]).is_err());
        assert!(eval_extra_scalar_function("iif", &[Value::Integer(1)]).is_err());
        assert!(eval_extra_scalar_function("concat", &[]).is_err());
        assert!(eval_extra_scalar_function("concat_ws", &[Value::Text(",".to_owned())]).is_err());
        assert!(eval_extra_scalar_function("unknown_fn", &[]).is_err());
    }
}
