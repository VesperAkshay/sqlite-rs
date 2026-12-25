//! Pure-`std`, zero-dependency SQLite date and time functions.

use std::fmt::Write as _;

use sqlite_types::Value;

use crate::execution::EngineError;

/// Milliseconds per day (`86_400 * 1_000`).
const MS_PER_DAY: i64 = 86_400_000;
/// Milliseconds per half day (`43_200 * 1_000`).
const MS_PER_HALF_DAY: i64 = 43_200_000;
/// Milliseconds per hour.
const MS_PER_HOUR: i64 = 3_600_000;
/// Milliseconds per minute.
const MS_PER_MINUTE: i64 = 60_000;
/// Milliseconds per second.
const MS_PER_SECOND: i64 = 1_000;
/// Julian day of `1970-01-01 00:00:00 UTC` (`2440587.5`) expressed in integer milliseconds.
const UNIX_EPOCH_JD_MS: i64 = 2_440_587 * MS_PER_DAY + MS_PER_HALF_DAY;
/// Upper bound of Julian day values accepted by the `auto` modifier (year 9999-12-31).
const MAX_AUTO_JD: f64 = 5_373_484.5;

/// Internal date/time representation matching SQLite's `DateTime`.
#[derive(Debug, Clone, Copy)]
#[allow(clippy::struct_excessive_bools)]
struct DateTime {
    /// Julian Day Number scaled by `86_400_000` (milliseconds since JD `0.0`).
    i_jd: i64,
    /// Calendar year.
    y: i32,
    /// Calendar month (`1..=12`).
    m: i32,
    /// Calendar day (`1..=31`).
    d: i32,
    /// Hour (`0..=23`).
    h: i32,
    /// Minute (`0..=59`).
    min: i32,
    /// Second with fractional part (`0.0..60.0`).
    s: f64,
    /// Timezone offset in minutes east of UTC (pending application in `compute_jd`).
    tz: i32,
    /// True if `i_jd` is synchronized.
    valid_jd: bool,
    /// True if `y`, `m`, `d` are synchronized.
    valid_ymd: bool,
    /// True if `h`, `min`, `s` are synchronized.
    valid_hms: bool,
    /// True if `tz` should be subtracted when computing `i_jd`.
    valid_tz: bool,
    /// True if `'subsec'` / `'subsecond'` modifier is active.
    use_subsec: bool,
    /// Days to subtract on a subsequent `'floor'` modifier (SQLite `DateTime.nFloor`).
    n_floor: i32,
    /// Original numeric value when parsed from an integer/real/numeric string (for `unixepoch`/`auto`).
    raw_num: Option<f64>,
}

impl DateTime {
    const fn empty() -> Self {
        Self {
            i_jd: 0,
            y: 2000,
            m: 1,
            d: 1,
            h: 0,
            min: 0,
            s: 0.0,
            tz: 0,
            valid_jd: false,
            valid_ymd: false,
            valid_hms: false,
            valid_tz: false,
            use_subsec: false,
            n_floor: 0,
            raw_num: None,
        }
    }

    fn from_unix_ms(ms: i64) -> Self {
        let mut dt = Self::empty();
        dt.i_jd = UNIX_EPOCH_JD_MS.saturating_add(ms);
        dt.valid_jd = true;
        dt
    }

    fn now_utc() -> Self {
        let ms = crate::runtime::hooks(|h| h.now_unix_millis());
        Self::from_unix_ms(ms)
    }

    fn compute_jd(&mut self) {
        if self.valid_jd {
            return;
        }
        let (mut year, mut month, day) = if self.valid_ymd {
            (self.y, self.m, self.d)
        } else {
            (2000, 1, 1)
        };
        if month <= 2 {
            year -= 1;
            month += 12;
        }
        let century = year.div_euclid(100);
        let greg_adj = 2 - century + century.div_euclid(4);
        let x1 = 36_525_i64 * i64::from(year + 4_716) / 100;
        let x2 = 306_001_i64 * i64::from(month + 1) / 10_000;
        let jd_days_plus_half = x1 + x2 + i64::from(day + greg_adj) - 1_524;
        let mut i_jd = jd_days_plus_half * MS_PER_DAY - MS_PER_HALF_DAY;
        if self.valid_hms {
            let s_ms = f64_to_i64_round(self.s * 1_000.0);
            i_jd += i64::from(self.h) * MS_PER_HOUR + i64::from(self.min) * MS_PER_MINUTE + s_ms;
            if self.valid_tz {
                i_jd -= i64::from(self.tz) * MS_PER_MINUTE;
                self.valid_ymd = false;
                self.valid_hms = false;
                self.valid_tz = false;
            }
        }
        self.i_jd = i_jd;
        self.valid_jd = true;
    }

    fn compute_ymd(&mut self) {
        if self.valid_ymd {
            return;
        }
        self.compute_jd();
        let jdn = (self.i_jd + MS_PER_HALF_DAY).div_euclid(MS_PER_DAY);
        let alpha = (jdn * 100 - 186_721_625).div_euclid(3_652_425);
        let adj = jdn + 1 + alpha - alpha.div_euclid(4);
        let shifted = adj + 1_524;
        let year_idx = (shifted * 100 - 12_210).div_euclid(36_525);
        let day_acc = (36_525 * year_idx).div_euclid(100);
        let month_idx = ((shifted - day_acc) * 10_000).div_euclid(306_001);
        let day = shifted - day_acc - (306_001 * month_idx).div_euclid(10_000);
        let month = if month_idx < 14 {
            month_idx - 1
        } else {
            month_idx - 13
        };
        let year = if month > 2 {
            year_idx - 4_716
        } else {
            year_idx - 4_715
        };
        self.y = i32::try_from(year).unwrap_or(0);
        self.m = i32::try_from(month).unwrap_or(1);
        self.d = i32::try_from(day).unwrap_or(1);
        self.valid_ymd = true;
    }

    fn compute_hms(&mut self) {
        if self.valid_hms {
            return;
        }
        self.compute_jd();
        let s_ms = (self.i_jd + MS_PER_HALF_DAY).rem_euclid(MS_PER_DAY);
        let total_sec = s_ms / MS_PER_SECOND;
        let frac_ms = s_ms % MS_PER_SECOND;
        self.h = i32::try_from(total_sec / 3_600).unwrap_or(0);
        self.min = i32::try_from((total_sec % 3_600) / 60).unwrap_or(0);
        let whole_s = i32::try_from(total_sec % 60).unwrap_or(0);
        let frac = i32::try_from(frac_ms).unwrap_or(0);
        self.s = f64::from(whole_s) + f64::from(frac) / 1_000.0;
        self.valid_hms = true;
    }

    fn compute_ymd_hms(&mut self) {
        self.compute_ymd();
        self.compute_hms();
    }

    fn clear_ymd_hms(&mut self) {
        self.valid_ymd = false;
        self.valid_hms = false;
        self.valid_tz = false;
    }

    fn weekday_sun0(&mut self) -> i32 {
        self.compute_jd();
        let z = (self.i_jd + MS_PER_HALF_DAY).div_euclid(MS_PER_DAY) + 1;
        i32::try_from(z.rem_euclid(7)).unwrap_or(0)
    }

    fn day_of_year(&mut self) -> i32 {
        self.compute_ymd();
        let mut jan1 = Self::empty();
        jan1.y = self.y;
        jan1.m = 1;
        jan1.d = 1;
        jan1.valid_ymd = true;
        jan1.compute_jd();
        self.compute_jd();
        let diff_days = (self.i_jd + MS_PER_HALF_DAY).div_euclid(MS_PER_DAY)
            - (jan1.i_jd + MS_PER_HALF_DAY).div_euclid(MS_PER_DAY);
        i32::try_from(diff_days + 1).unwrap_or(1)
    }

    fn iso_week_date(&mut self) -> (i32, i32) {
        let dow_mon0 = (self.weekday_sun0() + 6) % 7;
        let mut thu = *self;
        thu.i_jd += i64::from(3 - dow_mon0) * MS_PER_DAY;
        thu.clear_ymd_hms();
        thu.compute_ymd();
        let doy = thu.day_of_year();
        let week = (doy - 1) / 7 + 1;
        (thu.y, week)
    }

    #[allow(clippy::cast_precision_loss)]
    fn julian_day(&mut self) -> f64 {
        self.compute_jd();
        self.i_jd as f64 / MS_PER_DAY as f64
    }

    fn unix_epoch_int(&mut self) -> i64 {
        self.compute_jd();
        (self.i_jd - UNIX_EPOCH_JD_MS).div_euclid(MS_PER_SECOND)
    }

    #[allow(clippy::cast_precision_loss)]
    fn unix_epoch_real(&mut self) -> f64 {
        self.compute_jd();
        (self.i_jd - UNIX_EPOCH_JD_MS) as f64 / MS_PER_SECOND as f64
    }
}

/// Returns `true` if `name` (case-insensitive) is a SQLite date/time function handled by this module.
#[must_use]
pub(crate) fn is_datetime_function(name: &str) -> bool {
    matches!(
        name.to_ascii_uppercase().as_str(),
        "DATE"
            | "TIME"
            | "DATETIME"
            | "JULIANDAY"
            | "UNIXEPOCH"
            | "STRFTIME"
            | "TIMEDIFF"
            | "CURRENT_DATE"
            | "CURRENT_TIME"
            | "CURRENT_TIMESTAMP"
    )
}

/// Returns the valid `(min_args, max_args)` arity bounds for a date/time function, or `None` if unknown.
#[must_use]
pub(crate) fn datetime_function_arity(name: &str) -> Option<(usize, Option<usize>)> {
    match name.to_ascii_uppercase().as_str() {
        "DATE" | "TIME" | "DATETIME" | "JULIANDAY" | "UNIXEPOCH" => Some((0, None)),
        "STRFTIME" => Some((1, None)),
        "TIMEDIFF" => Some((2, Some(2))),
        "CURRENT_DATE" | "CURRENT_TIME" | "CURRENT_TIMESTAMP" => Some((0, Some(0))),
        _ => None,
    }
}

/// Evaluates a SQLite date/time scalar function.
///
/// # Errors
///
/// Returns [`EngineError`] if the function name is unsupported or receives invalid argument counts.
pub(crate) fn eval_datetime_function(name: &str, args: &[Value]) -> Result<Value, EngineError> {
    validate_schema_time(name, args)?;
    let upper = name.to_ascii_uppercase();
    match upper.as_str() {
        "CURRENT_DATE" => {
            check_arity(&upper, args, 0, Some(0))?;
            Ok(current_date_utc())
        }
        "CURRENT_TIME" => {
            check_arity(&upper, args, 0, Some(0))?;
            Ok(current_time_utc())
        }
        "CURRENT_TIMESTAMP" => {
            check_arity(&upper, args, 0, Some(0))?;
            Ok(current_timestamp_utc())
        }
        "DATE" => {
            let Some(mut dt) = parse_datetime_args(args) else {
                return Ok(Value::Null);
            };
            dt.compute_ymd();
            if !is_valid_output_year(dt.y) {
                return Ok(Value::Null);
            }
            Ok(Value::Text(format!("{:04}-{:02}-{:02}", dt.y, dt.m, dt.d)))
        }
        "TIME" => {
            let Some(mut dt) = parse_datetime_args(args) else {
                return Ok(Value::Null);
            };
            dt.compute_hms();
            Ok(Value::Text(format_time(&dt)))
        }
        "DATETIME" => {
            let Some(mut dt) = parse_datetime_args(args) else {
                return Ok(Value::Null);
            };
            dt.compute_ymd_hms();
            if !is_valid_output_year(dt.y) {
                return Ok(Value::Null);
            }
            Ok(Value::Text(format!(
                "{:04}-{:02}-{:02} {}",
                dt.y,
                dt.m,
                dt.d,
                format_time(&dt)
            )))
        }
        "JULIANDAY" => {
            let Some(mut dt) = parse_datetime_args(args) else {
                return Ok(Value::Null);
            };
            let jd = dt.julian_day();
            if !jd.is_finite() {
                return Ok(Value::Null);
            }
            Ok(Value::Real(jd))
        }
        "UNIXEPOCH" => {
            let Some(mut dt) = parse_datetime_args(args) else {
                return Ok(Value::Null);
            };
            if dt.use_subsec {
                let ts = dt.unix_epoch_real();
                if !ts.is_finite() {
                    return Ok(Value::Null);
                }
                Ok(Value::Real(ts))
            } else {
                Ok(Value::Integer(dt.unix_epoch_int()))
            }
        }
        "STRFTIME" => {
            check_arity(&upper, args, 1, None)?;
            let Some(fmt) = value_to_text(&args[0]) else {
                return Ok(Value::Null);
            };
            let Some(mut dt) = parse_datetime_args(&args[1..]) else {
                return Ok(Value::Null);
            };
            dt.compute_ymd_hms();
            if !is_valid_output_year(dt.y) {
                return Ok(Value::Null);
            }
            Ok(Value::Text(format_strftime(&fmt, &mut dt)))
        }
        "TIMEDIFF" => {
            check_arity(&upper, args, 2, Some(2))?;
            let Some(t1) = parse_time_value(&args[0]) else {
                return Ok(Value::Null);
            };
            let Some(t2) = parse_time_value(&args[1]) else {
                return Ok(Value::Null);
            };
            Ok(Value::Text(compute_timediff(t1, t2)))
        }
        _ => Err(EngineError::Execution(format!(
            "unsupported datetime function: {name}"
        ))),
    }
}

/// Evaluates `CURRENT_DATE` (UTC `YYYY-MM-DD`).
#[must_use]
pub(crate) fn current_date_utc() -> Value {
    let mut dt = DateTime::now_utc();
    dt.compute_ymd();
    Value::Text(format!("{:04}-{:02}-{:02}", dt.y, dt.m, dt.d))
}

/// Evaluates `CURRENT_TIME` (UTC `HH:MM:SS`).
#[must_use]
pub(crate) fn current_time_utc() -> Value {
    let mut dt = DateTime::now_utc();
    dt.compute_hms();
    let sec = whole_second(dt.s);
    Value::Text(format!("{:02}:{:02}:{sec:02}", dt.h, dt.min))
}

/// Evaluates `CURRENT_TIMESTAMP` (UTC `YYYY-MM-DD HH:MM:SS`).
#[must_use]
pub(crate) fn current_timestamp_utc() -> Value {
    let mut dt = DateTime::now_utc();
    dt.compute_ymd_hms();
    let sec = whole_second(dt.s);
    Value::Text(format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{sec:02}",
        dt.y, dt.m, dt.d, dt.h, dt.min
    ))
}

fn check_arity(
    name: &str,
    args: &[Value],
    min: usize,
    max: Option<usize>,
) -> Result<(), EngineError> {
    if args.len() < min {
        return Err(EngineError::Execution(format!(
            "wrong number of arguments to function {name}()"
        )));
    }
    if let Some(m) = max
        && args.len() > m
    {
        return Err(EngineError::Execution(format!(
            "wrong number of arguments to function {name}()"
        )));
    }
    Ok(())
}

const fn is_valid_output_year(y: i32) -> bool {
    y >= 0 && y <= 9_999
}

const fn is_leap_year(y: i32) -> bool {
    (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

const fn days_in_month(y: i32, m: i32) -> i32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        2 => {
            if is_leap_year(y) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

#[allow(clippy::cast_possible_truncation)]
fn f64_to_i64_round(v: f64) -> i64 {
    v.round() as i64
}

#[allow(clippy::cast_possible_truncation)]
fn whole_second(s: f64) -> i32 {
    s.floor() as i32
}

fn format_time(dt: &DateTime) -> String {
    if dt.use_subsec {
        format!("{:02}:{:02}:{}", dt.h, dt.min, format_f_second(dt.s))
    } else {
        let sec = whole_second(dt.s);
        format!("{:02}:{:02}:{sec:02}", dt.h, dt.min)
    }
}

fn format_f_second(s: f64) -> String {
    // Round to nearest millisecond (half-away-from-zero to match SQLite's %.3f formatting).
    let total_ms = f64_to_i64_round(s * 1_000.0);
    let whole = total_ms.div_euclid(1_000);
    let ms = total_ms.rem_euclid(1_000);
    format!("{whole:02}.{ms:03}")
}

fn format_julian_day(jd: f64) -> String {
    let s = format!("{jd:.10}");
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    trimmed.to_string()
}

fn value_to_text(val: &Value) -> Option<String> {
    match val {
        Value::Text(s) => Some(s.clone()),
        Value::Integer(i) => Some(i.to_string()),
        Value::Real(r) => {
            if r.is_finite() {
                Some(r.to_string())
            } else {
                None
            }
        }
        Value::Null | Value::Blob(_) => None,
    }
}

fn parse_datetime_args(args: &[Value]) -> Option<DateTime> {
    let mut dt = if args.is_empty() {
        DateTime::now_utc()
    } else {
        parse_time_value(&args[0])?
    };

    for (idx, arg) in args.iter().skip(1).enumerate() {
        let modifier = value_to_text(arg)?;
        if !apply_modifier(&mut dt, &modifier, idx == 0) {
            return None;
        }
    }
    Some(dt)
}

#[allow(clippy::cast_precision_loss)]
fn parse_time_value(val: &Value) -> Option<DateTime> {
    match val {
        Value::Null | Value::Blob(_) => None,
        Value::Integer(i) => {
            let r = *i as f64;
            let mut dt = DateTime::empty();
            dt.raw_num = Some(r);
            dt.i_jd = f64_to_i64_round(r * (MS_PER_DAY as f64));
            dt.valid_jd = true;
            Some(dt)
        }
        Value::Real(r) => {
            if !r.is_finite() {
                return None;
            }
            let mut dt = DateTime::empty();
            dt.raw_num = Some(*r);
            dt.i_jd = f64_to_i64_round(*r * (MS_PER_DAY as f64));
            dt.valid_jd = true;
            Some(dt)
        }
        Value::Text(s) => parse_time_str(s),
    }
}

#[allow(clippy::cast_precision_loss)]
fn parse_time_str(raw: &str) -> Option<DateTime> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if s.eq_ignore_ascii_case("now") {
        return Some(DateTime::now_utc());
    }

    // Try ISO-style YYYY-MM-DD (optionally followed by time & timezone).
    if let Some(dt) = parse_ymd_hms(s) {
        return Some(dt);
    }

    // Try pure time HH:MM[:SS[.SSS]][Z|±HH:MM].
    if let Some(mut dt) = parse_hms_only(s) {
        dt.y = 2000;
        dt.m = 1;
        dt.d = 1;
        dt.valid_ymd = true;
        return Some(dt);
    }

    // Try numeric string (Julian day, or unixepoch if followed by 'unixepoch'/'auto' modifier).
    if let Ok(r) = s.parse::<f64>()
        && r.is_finite()
    {
        let mut dt = DateTime::empty();
        dt.raw_num = Some(r);
        dt.i_jd = f64_to_i64_round(r * (MS_PER_DAY as f64));
        dt.valid_jd = true;
        return Some(dt);
    }

    None
}

fn parse_fixed_digits(bytes: &[u8], count: usize) -> Option<(i32, &[u8])> {
    if bytes.len() < count {
        return None;
    }
    let mut val = 0_i32;
    for &b in &bytes[..count] {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val * 10 + i32::from(b - b'0');
    }
    Some((val, &bytes[count..]))
}

fn parse_ymd_hms(input: &str) -> Option<DateTime> {
    let bytes = input.as_bytes();
    let (year, rest) = parse_fixed_digits(bytes, 4)?;
    if rest.first() != Some(&b'-') {
        return None;
    }
    let (month, rest) = parse_fixed_digits(&rest[1..], 2)?;
    if rest.first() != Some(&b'-') {
        return None;
    }
    let (day, rest) = parse_fixed_digits(&rest[1..], 2)?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }

    let mut dt = DateTime::empty();
    dt.y = year;
    dt.m = month;
    dt.d = day;
    dt.valid_ymd = true;

    let rest_str = std::str::from_utf8(rest).ok()?;
    if rest_str.is_empty() {
        return Some(dt);
    }

    let first = rest[0];
    if first != b' ' && first != b'T' && first != b't' {
        return None;
    }
    let time_part = rest_str[1..].trim_start();
    if time_part.is_empty() {
        return Some(dt);
    }

    let (hour, min, sec, tz) = parse_hms_and_tz(time_part)?;
    dt.h = hour;
    dt.min = min;
    dt.s = sec;
    dt.valid_hms = true;
    if let Some(offset_min) = tz {
        dt.tz = offset_min;
        dt.valid_tz = true;
        dt.compute_jd();
    }
    Some(dt)
}

fn parse_hms_only(s: &str) -> Option<DateTime> {
    let (h, min, sec, tz) = parse_hms_and_tz(s)?;
    let mut dt = DateTime::empty();
    dt.h = h;
    dt.min = min;
    dt.s = sec;
    dt.valid_hms = true;
    if let Some(offset_min) = tz {
        dt.tz = offset_min;
        dt.valid_tz = true;
    }
    Some(dt)
}

fn parse_hms_and_tz(s: &str) -> Option<(i32, i32, f64, Option<i32>)> {
    let bytes = s.as_bytes();
    let (h, rest) = parse_fixed_digits(bytes, 2)?;
    if rest.first() != Some(&b':') {
        return None;
    }
    let (min, mut rest) = parse_fixed_digits(&rest[1..], 2)?;
    if !(0..=23).contains(&h) || !(0..=59).contains(&min) {
        return None;
    }

    let mut sec = 0.0_f64;
    if rest.first() == Some(&b':') {
        let (whole_s, after_s) = parse_fixed_digits(&rest[1..], 2)?;
        if !(0..=59).contains(&whole_s) {
            return None;
        }
        sec = f64::from(whole_s);
        rest = after_s;
        if rest.first() == Some(&b'.') {
            let mut idx = 1;
            while idx < rest.len() && rest[idx].is_ascii_digit() {
                idx += 1;
            }
            if idx == 1 {
                return None;
            }
            let frac_digits = &rest[1..idx];
            // SQLite stores timestamps in integer milliseconds and truncates
            // sub-millisecond digits (e.g. `.2345` -> `.234`, `.9999` -> `.999`).
            let mut ms = 0_u32;
            for pos in 0..3 {
                let d = frac_digits.get(pos).map_or(0, |&b| u32::from(b - b'0'));
                ms = ms * 10 + d;
            }
            sec += f64::from(ms) / 1_000.0;
            rest = &rest[idx..];
        }
    }

    let tz = match parse_timezone(rest) {
        TzParse::Absent => None,
        TzParse::Offset(minutes) => Some(minutes),
        TzParse::Invalid => return None,
    };
    Some((h, min, sec, tz))
}

enum TzParse {
    Absent,
    Offset(i32),
    Invalid,
}

fn parse_timezone(rest: &[u8]) -> TzParse {
    let Ok(rest_str) = std::str::from_utf8(rest) else {
        return TzParse::Invalid;
    };
    let rest_str = rest_str.trim_start();
    if rest_str.is_empty() {
        return TzParse::Absent;
    }
    let bytes = rest_str.as_bytes();
    if bytes.len() == 1 && (bytes[0] == b'Z' || bytes[0] == b'z') {
        return TzParse::Offset(0);
    }
    let sign = match bytes[0] {
        b'+' => 1_i32,
        b'-' => -1_i32,
        _ => return TzParse::Invalid,
    };
    let Some((tz_h, after_h)) = parse_fixed_digits(&bytes[1..], 2) else {
        return TzParse::Invalid;
    };
    if tz_h > 23 {
        return TzParse::Invalid;
    }
    let Some((tz_m, after_m)) = (if after_h.first() == Some(&b':') {
        parse_fixed_digits(&after_h[1..], 2)
    } else if after_h.is_empty() {
        Some((0, after_h))
    } else {
        parse_fixed_digits(after_h, 2)
    }) else {
        return TzParse::Invalid;
    };
    if tz_m > 59 || !after_m.is_empty() {
        return TzParse::Invalid;
    }
    TzParse::Offset(sign * (tz_h * 60 + tz_m))
}

#[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
#[allow(clippy::too_many_lines)]
fn apply_modifier(dt: &mut DateTime, raw: &str, is_first: bool) -> bool {
    let m = raw.trim();
    if m.is_empty() {
        return false;
    }
    let lower = m.to_ascii_lowercase();

    match lower.as_str() {
        "unixepoch" => {
            if !is_first {
                return false;
            }
            let Some(r) = dt.raw_num else {
                return false;
            };
            dt.i_jd = f64_to_i64_round(r * (MS_PER_SECOND as f64)) + UNIX_EPOCH_JD_MS;
            dt.valid_jd = true;
            dt.clear_ymd_hms();
            return true;
        }
        "julianday" => {
            if !is_first {
                return false;
            }
            return dt.raw_num.is_some();
        }
        "auto" => {
            if !is_first {
                return false;
            }
            let Some(r) = dt.raw_num else {
                return false;
            };
            if (0.0..MAX_AUTO_JD).contains(&r) {
                // Keep Julian day interpretation already stored in i_jd.
                return true;
            }
            dt.i_jd = f64_to_i64_round(r * (MS_PER_SECOND as f64)) + UNIX_EPOCH_JD_MS;
            dt.valid_jd = true;
            dt.clear_ymd_hms();
            return true;
        }
        "subsec" | "subsecond" => {
            dt.use_subsec = true;
            return true;
        }
        "ceiling" => {
            dt.compute_jd();
            dt.clear_ymd_hms();
            dt.n_floor = 0;
            return true;
        }
        "floor" => {
            dt.compute_jd();
            dt.i_jd -= i64::from(dt.n_floor) * MS_PER_DAY;
            dt.n_floor = 0;
            dt.clear_ymd_hms();
            return true;
        }
        "start of year" => {
            dt.compute_ymd_hms();
            dt.m = 1;
            dt.d = 1;
            dt.h = 0;
            dt.min = 0;
            dt.s = 0.0;
            dt.n_floor = 0;
            dt.valid_jd = false;
            dt.valid_tz = false;
            return true;
        }
        "start of month" => {
            dt.compute_ymd_hms();
            dt.d = 1;
            dt.h = 0;
            dt.min = 0;
            dt.s = 0.0;
            dt.n_floor = 0;
            dt.valid_jd = false;
            dt.valid_tz = false;
            return true;
        }
        "start of day" => {
            dt.compute_ymd_hms();
            dt.h = 0;
            dt.min = 0;
            dt.s = 0.0;
            dt.n_floor = 0;
            dt.valid_jd = false;
            dt.valid_tz = false;
            return true;
        }
        _ => {}
    }

    if let Some(rest) = lower.strip_prefix("weekday ") {
        let Ok(target_f) = rest.trim().parse::<f64>() else {
            return false;
        };
        if !target_f.is_finite() || !(0.0..7.0).contains(&target_f) || target_f.fract() != 0.0 {
            return false;
        }
        let target = target_f as i32;
        let cur = dt.weekday_sun0();
        let delta = (target - cur).rem_euclid(7);
        dt.i_jd += i64::from(delta) * MS_PER_DAY;
        dt.n_floor = 0;
        dt.clear_ymd_hms();
        return true;
    }

    // Numeric offset modifier: "[+-]NNN unit"
    apply_offset_modifier(dt, &lower)
}

#[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
fn apply_offset_modifier(dt: &mut DateTime, lower: &str) -> bool {
    let mut parts = lower.split_ascii_whitespace();
    let Some(num_str) = parts.next() else {
        return false;
    };
    let Some(unit) = parts.next() else {
        return false;
    };
    if parts.next().is_some() {
        return false;
    }
    let Ok(r) = num_str.parse::<f64>() else {
        return false;
    };
    if !r.is_finite() {
        return false;
    }

    match unit {
        "year" | "years" => {
            dt.compute_ymd_hms();
            let whole = r.trunc() as i32;
            let frac = r - r.trunc();
            dt.y = dt.y.saturating_add(whole);
            let max_d = days_in_month(dt.y, dt.m);
            dt.n_floor = if dt.d > max_d { dt.d - max_d } else { 0 };
            dt.valid_jd = false;
            dt.valid_tz = false;
            dt.compute_jd();
            dt.clear_ymd_hms();
            if frac != 0.0 {
                dt.i_jd += f64_to_i64_round(frac * 365.0 * (MS_PER_DAY as f64));
            }
            true
        }
        "month" | "months" => {
            dt.compute_ymd_hms();
            let whole = r.trunc() as i32;
            let frac = r - r.trunc();
            let total_months = i64::from(dt.y) * 12 + i64::from(dt.m - 1) + i64::from(whole);
            dt.y = i32::try_from(total_months.div_euclid(12)).unwrap_or(0);
            dt.m = i32::try_from(total_months.rem_euclid(12) + 1).unwrap_or(1);
            let max_d = days_in_month(dt.y, dt.m);
            dt.n_floor = if dt.d > max_d { dt.d - max_d } else { 0 };
            dt.valid_jd = false;
            dt.valid_tz = false;
            dt.compute_jd();
            dt.clear_ymd_hms();
            if frac != 0.0 {
                dt.i_jd += f64_to_i64_round(frac * 30.0 * (MS_PER_DAY as f64));
            }
            true
        }
        "day" | "days" => {
            dt.compute_jd();
            dt.i_jd += f64_to_i64_round(r * (MS_PER_DAY as f64));
            dt.n_floor = 0;
            dt.clear_ymd_hms();
            true
        }
        "hour" | "hours" => {
            dt.compute_jd();
            dt.i_jd += f64_to_i64_round(r * (MS_PER_HOUR as f64));
            dt.n_floor = 0;
            dt.clear_ymd_hms();
            true
        }
        "minute" | "minutes" => {
            dt.compute_jd();
            dt.i_jd += f64_to_i64_round(r * (MS_PER_MINUTE as f64));
            dt.n_floor = 0;
            dt.clear_ymd_hms();
            true
        }
        "second" | "seconds" => {
            dt.compute_jd();
            dt.i_jd += f64_to_i64_round(r * (MS_PER_SECOND as f64));
            dt.n_floor = 0;
            dt.clear_ymd_hms();
            true
        }
        _ => false,
    }
}

fn format_strftime(fmt: &str, dt: &mut DateTime) -> String {
    let mut out = String::with_capacity(fmt.len());
    let mut chars = fmt.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            out.push(ch);
            continue;
        }
        let Some(spec) = chars.next() else {
            out.push('%');
            break;
        };
        write_strftime_spec(&mut out, spec, dt);
    }
    out
}

fn write_strftime_spec(out: &mut String, spec: char, dt: &mut DateTime) {
    match spec {
        'd' => {
            let _ = write!(out, "{:02}", dt.d);
        }
        'e' => {
            let _ = write!(out, "{:2}", dt.d);
        }
        'f' => out.push_str(&format_f_second(dt.s)),
        'F' => {
            let _ = write!(out, "{:04}-{:02}-{:02}", dt.y, dt.m, dt.d);
        }
        'G' => {
            let (iso_y, _) = dt.iso_week_date();
            let _ = write!(out, "{iso_y:04}");
        }
        'g' => {
            let (iso_y, _) = dt.iso_week_date();
            let _ = write!(out, "{:02}", iso_y.rem_euclid(100));
        }
        'H' => {
            let _ = write!(out, "{:02}", dt.h);
        }
        'I' => {
            let h12 = match dt.h % 12 {
                0 => 12,
                v => v,
            };
            let _ = write!(out, "{h12:02}");
        }
        'j' => {
            let _ = write!(out, "{:03}", dt.day_of_year());
        }
        'J' => out.push_str(&format_julian_day(dt.julian_day())),
        'k' => {
            let _ = write!(out, "{:2}", dt.h);
        }
        'l' => {
            let h12 = match dt.h % 12 {
                0 => 12,
                v => v,
            };
            let _ = write!(out, "{h12:2}");
        }
        'm' => {
            let _ = write!(out, "{:02}", dt.m);
        }
        'M' => {
            let _ = write!(out, "{:02}", dt.min);
        }
        'p' => out.push_str(if dt.h < 12 { "AM" } else { "PM" }),
        'P' => out.push_str(if dt.h < 12 { "am" } else { "pm" }),
        'R' => {
            let _ = write!(out, "{:02}:{:02}", dt.h, dt.min);
        }
        's' => {
            let _ = write!(out, "{}", dt.unix_epoch_int());
        }
        'S' => {
            let _ = write!(out, "{:02}", whole_second(dt.s));
        }
        'T' => {
            let _ = write!(out, "{:02}:{:02}:{:02}", dt.h, dt.min, whole_second(dt.s));
        }
        'u' => {
            let dow_sun0 = dt.weekday_sun0();
            let u = if dow_sun0 == 0 { 7 } else { dow_sun0 };
            let _ = write!(out, "{u}");
        }
        'U' => {
            let dow_sun0 = dt.weekday_sun0();
            let doy0 = dt.day_of_year() - 1;
            let week = (doy0 - dow_sun0 + 7) / 7;
            let _ = write!(out, "{week:02}");
        }
        'V' => {
            let (_, iso_w) = dt.iso_week_date();
            let _ = write!(out, "{iso_w:02}");
        }
        'w' => {
            let _ = write!(out, "{}", dt.weekday_sun0());
        }
        'W' => {
            let dow_mon0 = (dt.weekday_sun0() + 6) % 7;
            let doy0 = dt.day_of_year() - 1;
            let week = (doy0 - dow_mon0 + 7) / 7;
            let _ = write!(out, "{week:02}");
        }
        'Y' => {
            let _ = write!(out, "{:04}", dt.y);
        }
        '%' => out.push('%'),
        other => {
            out.push('%');
            out.push(other);
        }
    }
}

fn compute_timediff(mut t1: DateTime, mut t2: DateTime) -> String {
    t1.compute_jd();
    t2.compute_jd();
    let (sign, mut a, mut b) = if t1.i_jd >= t2.i_jd {
        ('+', t1, t2)
    } else {
        ('-', t2, t1)
    };
    a.compute_ymd_hms();
    b.compute_ymd_hms();

    let mut dy = a.y - b.y;
    let mut dm = a.m - b.m;
    let mut dd = a.d - b.d;
    let mut time_ms = i64::from(a.h - b.h) * MS_PER_HOUR
        + i64::from(a.min - b.min) * MS_PER_MINUTE
        + f64_to_i64_round((a.s - b.s) * 1_000.0);

    if time_ms < 0 {
        time_ms += MS_PER_DAY;
        dd -= 1;
    }
    if dd < 0 {
        dm -= 1;
        dd += days_in_month(b.y, b.m);
    }
    if dm < 0 {
        dy -= 1;
        dm += 12;
    }

    let hh = time_ms / MS_PER_HOUR;
    let rem = time_ms % MS_PER_HOUR;
    let mm = rem / MS_PER_MINUTE;
    let rem = rem % MS_PER_MINUTE;
    let ss = rem / MS_PER_SECOND;
    let ms = rem % MS_PER_SECOND;

    format!("{sign}{dy:04}-{dm:02}-{dd:02} {hh:02}:{mm:02}:{ss:02}.{ms:03}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Value {
        Value::Text(s.to_string())
    }

    fn eval_text(func: &str, args: &[Value]) -> String {
        match eval_datetime_function(func, args).expect("eval succeeds") {
            Value::Text(s) => s,
            other => panic!("expected Text from {func}, got {other:?}"),
        }
    }

    #[test]
    fn basic_date_time_datetime() {
        assert_eq!(
            eval_text("date", &[text("2024-02-29 14:30:45")]),
            "2024-02-29"
        );
        assert_eq!(
            eval_text("time", &[text("2024-02-29 14:30:45")]),
            "14:30:45"
        );
        assert_eq!(
            eval_text("datetime", &[text("2024-02-29T14:30:45Z")]),
            "2024-02-29 14:30:45"
        );
        assert_eq!(eval_text("date", &[text("12:34:56")]), "2000-01-01");
        assert_eq!(eval_text("time", &[text("12:34:56")]), "12:34:56");
        assert_eq!(
            eval_text("datetime", &[text("12:34:56")]),
            "2000-01-01 12:34:56"
        );
        assert_eq!(
            eval_text("datetime", &[text("2024-01-15T14:30:00+05:30")]),
            "2024-01-15 09:00:00"
        );
        assert_eq!(
            eval_text("datetime", &[text("2024-01-15T14:30:00-04:00")]),
            "2024-01-15 18:30:00"
        );
    }

    #[test]
    fn leap_years_and_month_rollover() {
        assert_eq!(
            eval_text("date", &[text("1900-03-01"), text("-1 day")]),
            "1900-02-28"
        );
        assert_eq!(
            eval_text("date", &[text("2000-03-01"), text("-1 day")]),
            "2000-02-29"
        );
        assert_eq!(
            eval_text("date", &[text("2024-03-01"), text("-1 day")]),
            "2024-02-29"
        );
        assert_eq!(
            eval_text("date", &[text("1900-02-29"), text("+0 days")]),
            "1900-03-01"
        );
        // Default (ceiling)
        assert_eq!(
            eval_text("date", &[text("2024-01-31"), text("+1 month")]),
            "2024-03-02"
        );
        // Explicit ceiling is a no-op on overflowed date
        assert_eq!(
            eval_text(
                "date",
                &[text("2024-01-31"), text("+1 month"), text("ceiling")]
            ),
            "2024-03-02"
        );
        // Floor before +1 month has n_floor=0 (no-op), so default ceiling rollover applies
        assert_eq!(
            eval_text(
                "date",
                &[text("2024-01-31"), text("floor"), text("+1 month")]
            ),
            "2024-03-02"
        );
        assert_eq!(
            eval_text(
                "date",
                &[text("2023-01-31"), text("floor"), text("+1 month")]
            ),
            "2023-03-03"
        );
        // Floor after +1 month clamps to end of target month (leap & non-leap)
        assert_eq!(
            eval_text(
                "date",
                &[text("2024-01-31"), text("+1 month"), text("floor")]
            ),
            "2024-02-29"
        );
        assert_eq!(
            eval_text(
                "date",
                &[text("2023-01-31"), text("+1 month"), text("floor")]
            ),
            "2023-02-28"
        );
        assert_eq!(
            eval_text(
                "date",
                &[text("2024-02-29"), text("+1 year"), text("floor")]
            ),
            "2025-02-28"
        );
        assert_eq!(
            eval_text(
                "date",
                &[text("2024-02-29"), text("+1 year"), text("ceiling")]
            ),
            "2025-03-01"
        );
    }

    #[test]
    fn julian_day_and_unixepoch() {
        assert_eq!(
            eval_datetime_function("julianday", &[text("2000-01-01 12:00:00")]).unwrap(),
            Value::Real(2_451_545.0)
        );
        assert_eq!(
            eval_datetime_function("julianday", &[text("1970-01-01 00:00:00")]).unwrap(),
            Value::Real(2_440_587.5)
        );
        assert_eq!(
            eval_datetime_function("unixepoch", &[text("1970-01-01 00:00:00")]).unwrap(),
            Value::Integer(0)
        );
        assert_eq!(
            eval_datetime_function("unixepoch", &[text("1969-12-31 23:59:59")]).unwrap(),
            Value::Integer(-1)
        );
        assert_eq!(
            eval_datetime_function(
                "unixepoch",
                &[text("1970-01-01 00:00:01.250"), text("subsec")]
            )
            .unwrap(),
            Value::Real(1.25)
        );
        assert_eq!(
            eval_text("datetime", &[Value::Integer(0), text("unixepoch")]),
            "1970-01-01 00:00:00"
        );
        assert_eq!(
            eval_text("datetime", &[Value::Integer(-1), text("unixepoch")]),
            "1969-12-31 23:59:59"
        );
        assert_eq!(
            eval_text("datetime", &[Value::Integer(1_700_000_000), text("auto")]),
            "2023-11-14 22:13:20"
        );
        assert_eq!(
            eval_text("datetime", &[Value::Real(2_451_545.0), text("auto")]),
            "2000-01-01 12:00:00"
        );
    }

    #[test]
    fn modifiers_start_of_and_weekday() {
        assert_eq!(
            eval_text("date", &[text("2024-05-15"), text("start of year")]),
            "2024-01-01"
        );
        assert_eq!(
            eval_text(
                "date",
                &[
                    text("2024-01-01"),
                    text("start of month"),
                    text("+1 month"),
                    text("-1 day"),
                ]
            ),
            "2024-01-31"
        );
        assert_eq!(
            eval_text(
                "datetime",
                &[text("2024-01-15 13:45:30"), text("start of day")]
            ),
            "2024-01-15 00:00:00"
        );
        assert_eq!(
            eval_text("date", &[text("2024-01-01"), text("weekday 0")]),
            "2024-01-07"
        );
        assert_eq!(
            eval_text("date", &[text("2024-01-01"), text("weekday 1")]),
            "2024-01-01"
        );
        assert_eq!(
            eval_text("date", &[text("2024-01-07"), text("weekday 0")]),
            "2024-01-07"
        );
        assert_eq!(
            eval_text(
                "datetime",
                &[text("2024-01-15 10:00:00"), text("+1.5 hours")]
            ),
            "2024-01-15 11:30:00"
        );
        assert_eq!(
            eval_text(
                "datetime",
                &[text("2024-01-15 10:00:00"), text("+2.5 minutes")]
            ),
            "2024-01-15 10:02:30"
        );
    }

    #[test]
    fn strftime_specifiers_and_iso_weeks() {
        assert_eq!(
            eval_text(
                "strftime",
                &[
                    text("%Y-%m-%d %H:%M:%f %j %w %W %U %s %%"),
                    text("2024-01-01 00:00:00.500"),
                ]
            ),
            "2024-01-01 00:00:00.500 001 1 01 00 1704067200 %"
        );
        assert_eq!(
            eval_text(
                "strftime",
                &[
                    text("%e|%k|%l|%I|%p|%P|%R|%T|%F|%u"),
                    text("2024-01-07 09:05:03")
                ]
            ),
            " 7| 9| 9|09|AM|am|09:05|09:05:03|2024-01-07|7"
        );
        assert_eq!(
            eval_text(
                "strftime",
                &[text("%l|%I|%p|%P"), text("2024-01-07 00:05:03")]
            ),
            "12|12|AM|am"
        );
        assert_eq!(
            eval_text(
                "strftime",
                &[text("%l|%I|%p|%P"), text("2024-01-07 15:05:03")]
            ),
            " 3|03|PM|pm"
        );
        // ISO-8601 week numbering
        assert_eq!(
            eval_text("strftime", &[text("%G-%V (%g)"), text("2020-12-31")]),
            "2020-53 (20)"
        );
        assert_eq!(
            eval_text("strftime", &[text("%G-%V (%g)"), text("2021-01-01")]),
            "2020-53 (20)"
        );
        assert_eq!(
            eval_text("strftime", &[text("%G-%V (%g)"), text("2024-12-30")]),
            "2025-01 (25)"
        );
        // Sub-millisecond truncation matching SQLite 3.54.1
        assert_eq!(
            eval_text("strftime", &[text("%f"), text("2024-01-01 00:00:01.2345")]),
            "01.234"
        );
        assert_eq!(
            eval_text("strftime", &[text("%f"), text("2024-01-01 00:00:09.9999")]),
            "09.999"
        );
    }

    #[test]
    fn timediff_cases() {
        assert_eq!(
            eval_text(
                "timediff",
                &[
                    text("2024-05-10 12:30:45.500"),
                    text("2023-03-08 10:15:30.250")
                ]
            ),
            "+0001-02-02 02:15:15.250"
        );
        assert_eq!(
            eval_text(
                "timediff",
                &[
                    text("2023-03-08 10:15:30.250"),
                    text("2024-05-10 12:30:45.500")
                ]
            ),
            "-0001-02-02 02:15:15.250"
        );
        assert_eq!(
            eval_text(
                "timediff",
                &[text("2024-01-01 00:00:00"), text("2024-01-01 00:00:00")]
            ),
            "+0000-00-00 00:00:00.000"
        );
    }

    #[test]
    fn null_and_invalid_inputs() {
        assert_eq!(
            eval_datetime_function("date", &[Value::Null]).unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_datetime_function("date", &[text("not-a-date")]).unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_datetime_function("date", &[text("2024-01-01"), text("bad mod")]).unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_datetime_function("strftime", &[Value::Null, text("2024-01-01")]).unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_datetime_function("timediff", &[Value::Null, text("2024-01-01")]).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn current_utc_formats() {
        let Value::Text(d) = current_date_utc() else {
            panic!("expected Text");
        };
        assert_eq!(d.len(), 10);
        assert_eq!(&d[4..5], "-");
        assert_eq!(&d[7..8], "-");

        let Value::Text(t) = current_time_utc() else {
            panic!("expected Text");
        };
        assert_eq!(t.len(), 8);
        assert_eq!(&t[2..3], ":");
        assert_eq!(&t[5..6], ":");

        let Value::Text(dt) = current_timestamp_utc() else {
            panic!("expected Text");
        };
        assert_eq!(dt.len(), 19);
        assert_eq!(&dt[10..11], " ");
    }
}

thread_local! {static SCHEMA_EXPR:std::cell::Cell<bool>=const{std::cell::Cell::new(false)};}
pub(crate) fn schema_eval<T>(f: impl FnOnce() -> T) -> T {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            SCHEMA_EXPR.set(self.0);
        }
    }
    let _reset = Reset(SCHEMA_EXPR.replace(true));
    f()
}

fn validate_schema_time(name: &str, args: &[Value]) -> Result<(), EngineError> {
    if SCHEMA_EXPR.get() && !name.to_ascii_lowercase().starts_with("current_") {
        let time_args = if name.eq_ignore_ascii_case("strftime") {
            args.get(1..).unwrap_or_default()
        } else {
            args
        };
        let volatile = time_args.iter().enumerate().any(|(i, arg)| {
            let Value::Text(s) = arg else { return false };
            match s.to_ascii_lowercase().as_str() {
                "now" | "localtime" | "utc" => true,
                "subsec" | "subsecond" => i == 0,
                _ => false,
            }
        });
        if time_args.is_empty() || volatile {
            return Err(EngineError::Execution(format!(
                "non-deterministic use of {name}() in schema expression"
            )));
        }
    }
    Ok(())
}
