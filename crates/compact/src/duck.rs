//! JSON values read as the current compaction reads them (`DuckDB`'s `read_json` with typed columns,
//! then its casts), so the rows are the same:
//!
//! - a `VARCHAR` column takes a string as is, a number as `DuckDB` prints it (integers' digits, a
//!   double as Python does: `1e-05`, `100.0`), `true`/`false`, and arrays/objects as JSON text;
//! - a `JSON` column keeps the value, written back as `yyjson` writes it (`1e-7`, `0.000025`,
//!   `100000000000000000000.0`, `1e21`; non-ASCII as is, control characters as `\u001F`);
//! - `INTEGER`/`BIGINT` columns round doubles half away from zero and cast strings; `TRY_CAST` of a
//!   string to an integer allows spaces, `_`, `0x`/`0b`, fractions and exponents (rounded).
//!
//! A value of the wrong shape (an object where a number goes) fails the whole chunk, as it does today.

use std::fmt::Write as _;

use leasyd_ingest::json::{J, py_float_str};

/// Why a raw file can't be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadError(pub String);

/// A result of reading.
pub type R<T> = Result<T, ReadError>;

fn err<T>(m: impl Into<String>) -> R<T> {
    Err(ReadError(m.into()))
}

/// A `VARCHAR` column's value.
#[must_use]
pub fn varchar(v: Option<&J>) -> Option<String> {
    Some(match v? {
        J::Null => return None,
        J::Str(s) => s.clone(),
        J::Int(d) => d.clone(),
        J::Float(f) => double_text(*f),
        J::Bool(b) => b.to_string(),
        other => yyjson(other),
    })
}

/// A double as `DuckDB` casts it to text.
#[must_use]
pub fn double_text(f: f64) -> String {
    if f.is_nan() {
        "NaN".into()
    } else if f.is_infinite() {
        if f > 0.0 { "Infinity" } else { "-Infinity" }.into()
    } else {
        py_float_str(f)
    }
}

/// A `JSON` column's value as text (`json::VARCHAR`).
#[must_use]
pub fn json_text(v: Option<&J>) -> Option<String> {
    match v? {
        J::Null => None,
        other => Some(yyjson(other)),
    }
}

/// `json_extract_string(v, '$.key')`.
#[must_use]
pub fn extract_string(v: Option<&J>, key: &str) -> Option<String> {
    match v?.get(key)? {
        J::Null => None,
        J::Str(s) => Some(s.clone()),
        other => Some(yyjson(other)),
    }
}

/// `yyjson`'s writer (compact).
#[must_use]
pub fn yyjson(v: &J) -> String {
    let mut out = String::new();
    write_yy(v, &mut out);
    out
}

fn write_yy(v: &J, out: &mut String) {
    match v {
        J::Null => out.push_str("null"),
        J::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        J::Int(d) => out.push_str(d),
        J::Float(f) => out.push_str(&yy_double(*f)),
        J::Str(s) => yy_str(s, out),
        J::Arr(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_yy(x, out);
            }
            out.push(']');
        }
        J::Obj(o) => {
            out.push('{');
            for (i, (k, x)) in o.0.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                yy_str(k, out);
                out.push(':');
                write_yy(x, out);
            }
            out.push('}');
        }
    }
}

fn yy_str(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04X}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// A double as `yyjson` writes it: plain from 1e-6 up to 1e21 (`.0` on whole numbers), else
/// `1.5e-7` / `1e21`; `NaN`, `Infinity`.
#[must_use]
pub fn yy_double(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0" } else { "0.0" }.into();
    }
    let sci = format!("{f:e}");
    let (mantissa, exp) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let (sign, mantissa) = mantissa.strip_prefix('-').map_or(("", mantissa), |m| ("-", m));
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    if (-6..21).contains(&exp) {
        let n = i32::try_from(digits.len()).unwrap_or(0);
        let point = exp + 1;
        if point <= 0 {
            format!(
                "{sign}0.{}{digits}",
                "0".repeat(usize::try_from(-point).unwrap_or(0))
            )
        } else if point >= n {
            format!(
                "{sign}{digits}{}.0",
                "0".repeat(usize::try_from(point - n).unwrap_or(0))
            )
        } else {
            let (a, b) = digits.split_at(usize::try_from(point).unwrap_or(0));
            format!("{sign}{a}.{b}")
        }
    } else {
        let (a, b) = digits.split_at(1);
        let frac = if b.is_empty() {
            String::new()
        } else {
            format!(".{b}")
        };
        format!("{sign}{a}{frac}e{exp}")
    }
}

/// `TRY_CAST(text AS BIGINT)` (None when it doesn't fit `[lo, hi]`).
#[must_use]
pub fn try_int(text: Option<&str>, lo: i128, hi: i128) -> Option<i128> {
    let t = text?.trim();
    let (neg, body) = match t.as_bytes().first() {
        Some(b'-') => (true, &t[1..]),
        Some(b'+') => (false, &t[1..]),
        _ => (false, t),
    };
    let lower = body.to_ascii_lowercase();
    let radix = |prefix: &str, r: u32| -> Option<Option<i128>> {
        let d = lower.strip_prefix(prefix)?;
        Some(i128::from_str_radix(&d.replace('_', ""), r).ok())
    };
    let n = if let Some(v) = radix("0x", 16) {
        v?
    } else if let Some(v) = radix("0b", 2) {
        v?
    } else {
        round_decimal(body)?
    };
    let n = if neg { -n } else { n };
    (lo..=hi).contains(&n).then_some(n)
}

/// A decimal number (digits, `_` between them, a fraction, an exponent) rounded half away from zero.
fn round_decimal(s: &str) -> Option<i128> {
    let (mantissa, exp) = match s.find(['e', 'E']) {
        Some(i) => (&s[..i], s[i + 1..].parse::<i32>().ok()?),
        None => (s, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let int: String = int.chars().filter(|c| *c != '_').collect();
    if int.is_empty() && frac.is_empty() {
        return None;
    }
    if !int.bytes().all(|c| c.is_ascii_digit()) || !frac.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let mut digits = format!("{int}{frac}");
    let mut point = i32::try_from(int.len()).ok()? + exp; // digits before the decimal point
    if point < 0 {
        digits = format!("{}{digits}", "0".repeat(usize::try_from(-point).ok()?));
        point = 0;
    }
    let point = usize::try_from(point).ok()?;
    if digits.len() < point {
        digits.push_str(&"0".repeat(point - digits.len()));
    }
    let (whole, rest) = digits.split_at(point);
    let mut n: i128 = 0;
    for c in whole.bytes() {
        n = n.checked_mul(10)?.checked_add(i128::from(c - b'0'))?;
    }
    if rest.as_bytes().first().is_some_and(|c| *c >= b'5') {
        n = n.checked_add(1)?;
    }
    Some(n)
}

/// `TRY_CAST(text AS DOUBLE)`.
#[must_use]
pub fn try_double(text: Option<&str>) -> Option<f64> {
    let t = text?.trim();
    match t.to_ascii_lowercase().as_str() {
        "nan" | "+nan" | "-nan" => return Some(f64::NAN),
        "inf" | "infinity" | "+inf" | "+infinity" => return Some(f64::INFINITY),
        "-inf" | "-infinity" => return Some(f64::NEG_INFINITY),
        _ => {}
    }
    let clean: String = t.chars().filter(|c| *c != '_').collect();
    if clean.is_empty()
        || !clean
            .bytes()
            .all(|c| c.is_ascii_digit() || matches!(c, b'.' | b'e' | b'E' | b'+' | b'-'))
    {
        return None;
    }
    clean.parse().ok()
}

/// An `INTEGER`/`BIGINT` column's value.
pub fn int_col(v: Option<&J>, lo: i128, hi: i128, what: &str) -> R<Option<i128>> {
    let n = match v {
        None | Some(J::Null) => return Ok(None),
        Some(J::Int(d)) => d.parse::<i128>().ok(),
        #[allow(clippy::cast_possible_truncation, reason = "checked range below")]
        // A JSON double rounds half to even (2.5 -> 2); a string goes through the cast ("2.5" -> 3).
        Some(J::Float(f)) if f.is_finite() && f.abs() < 1e30 => Some(f.round_ties_even() as i128),
        Some(J::Bool(b)) => Some(i128::from(*b)),
        Some(J::Str(s)) => try_int(Some(s), lo, hi),
        Some(_) => None,
    };
    match n {
        Some(n) if (lo..=hi).contains(&n) => Ok(Some(n)),
        _ => err(format!("Failed to cast value to numerical ({what})")),
    }
}

/// A `BOOLEAN` column's value.
pub fn bool_col(v: Option<&J>) -> R<Option<bool>> {
    match v {
        None | Some(J::Null) => Ok(None),
        Some(J::Bool(b)) => Ok(Some(*b)),
        Some(J::Int(d)) => Ok(Some(d.trim_start_matches('-').bytes().any(|c| c != b'0'))),
        Some(J::Float(f)) => Ok(Some(*f != 0.0)),
        Some(J::Str(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "t" => Ok(Some(true)),
            "false" | "f" => Ok(Some(false)),
            _ => err("Failed to cast value to boolean"),
        },
        Some(_) => err("Failed to cast value to boolean"),
    }
}

/// A `STRUCT` column: the object, None for null; anything else fails.
pub fn obj<'a>(v: Option<&'a J>, what: &str) -> R<Option<&'a J>> {
    match v {
        None | Some(J::Null) => Ok(None),
        Some(o @ J::Obj(_)) => Ok(Some(o)),
        Some(_) => err(format!("Expected OBJECT ({what})")),
    }
}

/// A list column: the items, None for null; anything else fails.
pub fn arr<'a>(v: Option<&'a J>, what: &str) -> R<Option<&'a [J]>> {
    match v {
        None | Some(J::Null) => Ok(None),
        Some(J::Arr(a)) => Ok(Some(a)),
        Some(_) => err(format!("Expected ARRAY ({what})")),
    }
}

/// OTLP `AnyValue` as text: the first of `stringValue`, `intValue`, `doubleValue`, `boolValue` that is
/// set, else the value's JSON.
#[must_use]
pub fn any_value(v: Option<&J>) -> Option<String> {
    let v = v.filter(|v| !matches!(v, J::Null))?;
    if matches!(v, J::Obj(_)) {
        for k in ["stringValue", "intValue", "doubleValue", "boolValue"] {
            if let Some(s) = extract_string(Some(v), k) {
                return Some(s);
            }
        }
    }
    Some(yyjson(v))
}

/// An attribute list (`STRUCT(key VARCHAR, value JSON)[]`) as a map: the first value of each key, in
/// order. `drop_obs`: without `obs.*` keys (resource attributes).
pub fn attr_map(v: Option<&J>, drop_obs: bool, what: &str) -> R<Vec<(String, Option<String>)>> {
    let mut out: Vec<(String, Option<String>)> = Vec::new();
    for a in arr(v, what)?.unwrap_or(&[]) {
        let Some(a) = obj(Some(a), what)? else {
            continue; // a null entry: its key is NULL, so it's dropped (resource) or fails below
        };
        let key = varchar(a.get("key"));
        let Some(key) = key else {
            if drop_obs {
                continue;
            }
            return err("Map keys can not be NULL");
        };
        if drop_obs && key.starts_with("obs.") {
            continue;
        }
        if out.iter().any(|(k, _)| *k == key) {
            continue;
        }
        out.push((key, any_value(a.get("value"))));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_as_duckdb() {
        assert_eq!(yy_double(1e-7), "1e-7");
        assert_eq!(yy_double(2.5e-5), "0.000025");
        assert_eq!(yy_double(1e20), "100000000000000000000.0");
        assert_eq!(yy_double(1e21), "1e21");
        assert_eq!(yy_double(9.999_999e20), "999999900000000000000.0");
        assert_eq!(try_int(Some(" 1_000 "), i128::MIN, i128::MAX), Some(1000));
        assert_eq!(try_int(Some("-1.5"), i128::MIN, i128::MAX), Some(-2));
        assert_eq!(
            try_int(Some("1.2345678901234568e+16"), i128::MIN, i128::MAX),
            Some(12_345_678_901_234_568)
        );
        assert_eq!(try_int(Some("0b11"), i128::MIN, i128::MAX), Some(3));
        assert_eq!(try_int(Some("1,000"), i128::MIN, i128::MAX), None);
        assert_eq!(try_int(Some("1e-07"), i128::MIN, i128::MAX), Some(0));
    }
}
