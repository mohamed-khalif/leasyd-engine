//! JSON as the current (Python) ingest reads and writes it, so its records are byte for byte the
//! same: objects keep their keys' order (a repeated key keeps its first place and its last value),
//! integers keep every digit, and writing follows `json.dumps(obj, separators=(",", ":"))`: ASCII
//! only (`\uXXXX` escapes), floats as Python spells them (`100.0`, `1e-05`), `NaN` / `Infinity`.

use std::fmt::Write as _;

/// A JSON value.
#[derive(Debug, Clone, PartialEq)]
pub enum J {
    /// `null`.
    Null,
    /// `true` / `false`.
    Bool(bool),
    /// An integer, as its digits (any size).
    Int(String),
    /// A number with a fraction or exponent (Python's float).
    Float(f64),
    /// A string.
    Str(String),
    /// An array.
    Arr(Vec<J>),
    /// An object, in key order.
    Obj(Obj),
}

/// An object's members, in order.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Obj(pub Vec<(String, J)>);

impl Obj {
    /// A member's value.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&J> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    /// A member's value, to change.
    pub fn get_mut(&mut self, key: &str) -> Option<&mut J> {
        self.0.iter_mut().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    /// Sets a member: in its place if present (as a Python dict), else at the end.
    pub fn set(&mut self, key: &str, value: J) {
        match self.get_mut(key) {
            Some(v) => *v = value,
            None => self.0.push((key.to_owned(), value)),
        }
    }

    /// Whether the key is present.
    #[must_use]
    pub fn has(&self, key: &str) -> bool {
        self.get(key).is_some()
    }
}

impl J {
    /// The object, if this is one.
    #[must_use]
    pub fn as_obj(&self) -> Option<&Obj> {
        match self {
            J::Obj(o) => Some(o),
            _ => None,
        }
    }

    /// The object, to change.
    pub fn as_obj_mut(&mut self) -> Option<&mut Obj> {
        match self {
            J::Obj(o) => Some(o),
            _ => None,
        }
    }

    /// The array, if this is one.
    #[must_use]
    pub fn as_arr(&self) -> Option<&Vec<J>> {
        match self {
            J::Arr(a) => Some(a),
            _ => None,
        }
    }

    /// The string, if this is one.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            J::Str(s) => Some(s),
            _ => None,
        }
    }

    /// A member of an object (None for anything else), as Python's `d.get(key)`.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&J> {
        self.as_obj().and_then(|o| o.get(key))
    }

    /// Python's truthiness: `None`, `False`, `0`, `0.0`, `""`, `[]` and `{}` are false.
    #[must_use]
    pub fn truthy(&self) -> bool {
        match self {
            J::Null => false,
            J::Bool(b) => *b,
            J::Int(s) => s.trim_start_matches('-').bytes().any(|c| c != b'0'),
            J::Float(f) => *f != 0.0,
            J::Str(s) => !s.is_empty(),
            J::Arr(a) => !a.is_empty(),
            J::Obj(o) => !o.0.is_empty(),
        }
    }

    /// The array behind `x.get(key) or []`: an empty slice when missing or falsy.
    #[must_use]
    pub fn list<'a>(&'a self, key: &str) -> &'a [J] {
        match self.get(key) {
            Some(J::Arr(a)) => a,
            _ => &[],
        }
    }

    /// `json.dumps(self, separators=(",", ":"))`.
    #[must_use]
    pub fn dumps(&self) -> String {
        let mut out = String::new();
        write(self, &mut out, ",", ":");
        out
    }

    /// `json.dumps(self)` (`", "` and `": "` between items).
    #[must_use]
    pub fn dumps_spaced(&self) -> String {
        let mut out = String::new();
        write(self, &mut out, ", ", ": ");
        out
    }

    /// Python's `str(x)` of a value read from JSON.
    #[must_use]
    pub fn py_str(&self) -> String {
        match self {
            J::Str(s) => s.clone(),
            other => other.py_repr(),
        }
    }

    /// Python's `repr(x)`.
    #[must_use]
    pub fn py_repr(&self) -> String {
        match self {
            J::Null => "None".into(),
            J::Bool(true) => "True".into(),
            J::Bool(false) => "False".into(),
            J::Int(s) => s.clone(),
            J::Float(f) => py_float_str(*f),
            J::Str(s) => py_repr_str(s),
            J::Arr(a) => format!("[{}]", a.iter().map(J::py_repr).collect::<Vec<_>>().join(", ")),
            J::Obj(o) => format!(
                "{{{}}}",
                o.0.iter()
                    .map(|(k, v)| format!("{}: {}", py_repr_str(k), v.py_repr()))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }
}

/// Python's `repr(str)`: single quotes unless the text has one and no double quote.
fn py_repr_str(s: &str) -> String {
    let quote = if s.contains('\'') && !s.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::from(quote);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

/// Python's `str(float)` / `repr(float)`: the shortest digits that read back the same, plain from
/// 1e-4 up to 1e16 (`100.0`, `0.005`), else `1e-05` / `1.5e+16`; `nan`, `inf`.
#[must_use]
pub fn py_float_str(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf" } else { "-inf" }.into();
    }
    let sci = format!("{x:e}");
    let (mantissa, exp) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let (sign, mantissa) = mantissa.strip_prefix('-').map_or(("", mantissa), |m| ("-", m));
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    if (-4..16).contains(&exp) {
        let n = i32::try_from(digits.len()).unwrap_or(0);
        let point = exp + 1;
        if point <= 0 {
            let zeros = "0".repeat(usize::try_from(-point).unwrap_or(0));
            format!("{sign}0.{zeros}{digits}")
        } else if point >= n {
            let zeros = "0".repeat(usize::try_from(point - n).unwrap_or(0));
            format!("{sign}{digits}{zeros}.0")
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
        let esign = if exp < 0 { '-' } else { '+' };
        format!("{sign}{a}{frac}e{esign}{:02}", exp.abs())
    }
}

fn write(v: &J, out: &mut String, comma: &str, colon: &str) {
    match v {
        J::Null => out.push_str("null"),
        J::Bool(true) => out.push_str("true"),
        J::Bool(false) => out.push_str("false"),
        J::Int(s) => out.push_str(s),
        J::Float(f) => {
            if f.is_nan() {
                out.push_str("NaN");
            } else if f.is_infinite() {
                out.push_str(if *f > 0.0 { "Infinity" } else { "-Infinity" });
            } else {
                out.push_str(&py_float_str(*f));
            }
        }
        J::Str(s) => write_str(s, out),
        J::Arr(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push_str(comma);
                }
                write(x, out, comma, colon);
            }
            out.push(']');
        }
        J::Obj(o) => {
            out.push('{');
            for (i, (k, x)) in o.0.iter().enumerate() {
                if i > 0 {
                    out.push_str(comma);
                }
                write_str(k, out);
                out.push_str(colon);
                write(x, out, comma, colon);
            }
            out.push('}');
        }
    }
}

/// A string as `json.dumps` writes it (`ensure_ascii=True`).
pub fn write_str(s: &str, out: &mut String) {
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
            c if c.is_ascii() && (c as u32) >= 0x20 && c as u32 != 0x7f => out.push(c),
            c if c.is_ascii() => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => {
                let mut units = [0u16; 2];
                for u in c.encode_utf16(&mut units) {
                    let _ = write!(out, "\\u{u:04x}");
                }
            }
        }
    }
    out.push('"');
}

/// Why a body isn't JSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError(pub String);

const MAX_DEPTH: usize = 900;

/// Parses JSON bytes as Python's `json.loads` (UTF-8, an optional BOM, `NaN` / `Infinity`).
pub fn parse(bytes: &[u8]) -> Result<J, ParseError> {
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let text = std::str::from_utf8(bytes).map_err(|e| ParseError(format!("not UTF-8: {e}")))?;
    let mut p = Parser {
        s: text.as_bytes(),
        i: 0,
        text,
    };
    p.ws();
    let v = p.value(0)?;
    p.ws();
    if p.i != p.s.len() {
        return Err(p.err("Extra data"));
    }
    Ok(v)
}

/// Parses one JSON value starting at byte `pos` of `text` -> (value, the byte after it), as
/// Python's `json.JSONDecoder().raw_decode(text, pos)`.
pub fn parse_at(text: &str, pos: usize) -> Result<(J, usize), ParseError> {
    let mut p = Parser {
        s: text.as_bytes(),
        i: pos,
        text,
    };
    let v = p.value(0)?;
    Ok((v, p.i))
}

struct Parser<'a> {
    s: &'a [u8],
    i: usize,
    text: &'a str,
}

impl Parser<'_> {
    fn err(&self, what: &str) -> ParseError {
        ParseError(format!(
            "{what} (char {})",
            self.text[..self.i.min(self.text.len())].chars().count()
        ))
    }

    fn ws(&mut self) {
        while self.i < self.s.len() && matches!(self.s[self.i], b' ' | b'\t' | b'\n' | b'\r') {
            self.i += 1;
        }
    }

    fn eat(&mut self, lit: &str) -> bool {
        if self.s[self.i..].starts_with(lit.as_bytes()) {
            self.i += lit.len();
            true
        } else {
            false
        }
    }

    fn value(&mut self, depth: usize) -> Result<J, ParseError> {
        if depth > MAX_DEPTH {
            return Err(self.err("nested too deeply"));
        }
        let Some(&c) = self.s.get(self.i) else {
            return Err(self.err("Expecting value"));
        };
        match c {
            b'{' => {
                self.i += 1;
                let mut obj = Obj::default();
                self.ws();
                if self.eat("}") {
                    return Ok(J::Obj(obj));
                }
                loop {
                    self.ws();
                    if self.s.get(self.i) != Some(&b'"') {
                        return Err(self.err("Expecting property name enclosed in double quotes"));
                    }
                    let k = self.string()?;
                    self.ws();
                    if !self.eat(":") {
                        return Err(self.err("Expecting ':' delimiter"));
                    }
                    self.ws();
                    let v = self.value(depth + 1)?;
                    obj.set(&k, v);
                    self.ws();
                    if self.eat(",") {
                        continue;
                    }
                    if self.eat("}") {
                        return Ok(J::Obj(obj));
                    }
                    return Err(self.err("Expecting ',' delimiter"));
                }
            }
            b'[' => {
                self.i += 1;
                let mut arr = Vec::new();
                self.ws();
                if self.eat("]") {
                    return Ok(J::Arr(arr));
                }
                loop {
                    self.ws();
                    arr.push(self.value(depth + 1)?);
                    self.ws();
                    if self.eat(",") {
                        continue;
                    }
                    if self.eat("]") {
                        return Ok(J::Arr(arr));
                    }
                    return Err(self.err("Expecting ',' delimiter"));
                }
            }
            b'"' => Ok(J::Str(self.string()?)),
            b'n' if self.eat("null") => Ok(J::Null),
            b't' if self.eat("true") => Ok(J::Bool(true)),
            b'f' if self.eat("false") => Ok(J::Bool(false)),
            b'N' if self.eat("NaN") => Ok(J::Float(f64::NAN)),
            b'I' if self.eat("Infinity") => Ok(J::Float(f64::INFINITY)),
            b'-' if self.eat("-Infinity") => Ok(J::Float(f64::NEG_INFINITY)),
            b'-' | b'0'..=b'9' => self.number(),
            _ => Err(self.err("Expecting value")),
        }
    }

    fn number(&mut self) -> Result<J, ParseError> {
        let start = self.i;
        if self.s[self.i] == b'-' {
            self.i += 1;
        }
        let digits = |p: &mut Self| {
            let s = p.i;
            while p.i < p.s.len() && p.s[p.i].is_ascii_digit() {
                p.i += 1;
            }
            p.i - s
        };
        match self.s.get(self.i) {
            Some(b'0') => self.i += 1,
            Some(b'1'..=b'9') => {
                digits(self);
            }
            _ => return Err(self.err("Expecting value")),
        }
        let mut float = false;
        // Python's scanner takes a fraction or exponent only when digits follow.
        if self.s.get(self.i) == Some(&b'.') && self.s.get(self.i + 1).is_some_and(u8::is_ascii_digit) {
            self.i += 1;
            digits(self);
            float = true;
        }
        if matches!(self.s.get(self.i), Some(b'e' | b'E')) {
            let save = self.i;
            self.i += 1;
            if matches!(self.s.get(self.i), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if digits(self) == 0 {
                self.i = save;
            } else {
                float = true;
            }
        }
        let text = &self.text[start..self.i];
        if float {
            Ok(J::Float(text.parse().unwrap_or(f64::NAN)))
        } else if text == "-0" {
            Ok(J::Int("0".into()))
        } else {
            Ok(J::Int(text.to_owned()))
        }
    }

    fn string(&mut self) -> Result<String, ParseError> {
        self.i += 1; // the opening quote
        let mut out = String::new();
        loop {
            let Some(&c) = self.s.get(self.i) else {
                return Err(self.err("Unterminated string"));
            };
            match c {
                b'"' => {
                    self.i += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.i += 1;
                    let Some(&e) = self.s.get(self.i) else {
                        return Err(self.err("Unterminated string"));
                    };
                    self.i += 1;
                    match e {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{8}'),
                        b'f' => out.push('\u{c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let hi = self.hex4()?;
                            let cp = if (0xd800..0xdc00).contains(&hi) && self.s[self.i..].starts_with(b"\\u")
                            {
                                let save = self.i;
                                self.i += 2;
                                let lo = self.hex4()?;
                                if (0xdc00..0xe000).contains(&lo) {
                                    0x10000 + ((hi - 0xd800) << 10) + (lo - 0xdc00)
                                } else {
                                    self.i = save;
                                    hi
                                }
                            } else {
                                hi
                            };
                            // A lone surrogate: Python keeps it; a Rust string can't hold it.
                            let Some(ch) = char::from_u32(cp) else {
                                return Err(self.err("Unpaired surrogate"));
                            };
                            out.push(ch);
                        }
                        _ => return Err(self.err("Invalid \\escape")),
                    }
                }
                c if c < 0x20 => return Err(self.err("Invalid control character")),
                _ => {
                    // Copy the run of plain characters at once (UTF-8 continuation bytes included).
                    let start = self.i;
                    while self.i < self.s.len()
                        && !matches!(self.s[self.i], b'"' | b'\\')
                        && self.s[self.i] >= 0x20
                    {
                        self.i += 1;
                    }
                    out.push_str(&self.text[start..self.i]);
                }
            }
        }
    }

    fn hex4(&mut self) -> Result<u32, ParseError> {
        let h = self
            .s
            .get(self.i..self.i + 4)
            .and_then(|h| std::str::from_utf8(h).ok())
            .filter(|h| h.bytes().all(|c| c.is_ascii_hexdigit()))
            .and_then(|h| u32::from_str_radix(h, 16).ok());
        let Some(h) = h else {
            return Err(self.err("Invalid \\uXXXX escape"));
        };
        self.i += 4;
        Ok(h)
    }
}

/// Python's `int(x)` of a JSON value (None where Python raises `TypeError` / `ValueError`),
/// saturated to `i128`.
#[must_use]
pub fn py_int(v: &J) -> Option<i128> {
    match v {
        J::Int(s) => Some(parse_digits(s)),
        J::Bool(b) => Some(i128::from(*b)),
        #[allow(clippy::cast_possible_truncation, reason = "Python truncates toward zero")]
        J::Float(f) if f.is_finite() => Some(f.trunc() as i128),
        J::Str(s) => py_int_text(s),
        _ => None,
    }
}

fn parse_digits(s: &str) -> i128 {
    let (neg, d) = s.strip_prefix('-').map_or((false, s), |d| (true, d));
    let mut n: i128 = 0;
    for c in d.bytes() {
        n = n.saturating_mul(10).saturating_add(i128::from(c - b'0'));
    }
    if neg { -n } else { n }
}

/// `int("...")`: optional whitespace and sign, decimal digits with single underscores between.
fn py_int_text(s: &str) -> Option<i128> {
    let t = s.trim_matches(|c: char| c.is_whitespace());
    let (neg, d) = match t.as_bytes().first() {
        Some(b'-') => (true, &t[1..]),
        Some(b'+') => (false, &t[1..]),
        _ => (false, t),
    };
    if d.is_empty() || d.starts_with('_') || d.ends_with('_') || d.contains("__") {
        return None;
    }
    let digits: String = d.chars().filter(|c| *c != '_').collect();
    if !digits.bytes().all(|c| c.is_ascii_digit()) || digits.is_empty() {
        return None;
    }
    let n = parse_digits(&digits);
    Some(if neg { -n } else { n })
}

/// Python's `float(x)` of a JSON value (None where Python raises).
#[must_use]
pub fn py_float(v: &J) -> Option<f64> {
    match v {
        #[allow(clippy::cast_precision_loss, reason = "Python rounds big ints the same way")]
        J::Int(s) => s.parse::<f64>().ok(),
        J::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        J::Float(f) => Some(*f),
        J::Str(s) => py_float_text(s),
        _ => None,
    }
}

fn py_float_text(s: &str) -> Option<f64> {
    let t = s.trim_matches(|c: char| c.is_whitespace());
    let (sign, body) = match t.as_bytes().first() {
        Some(b'-') => (-1.0, &t[1..]),
        Some(b'+') => (1.0, &t[1..]),
        _ => (1.0, t),
    };
    match body.to_ascii_lowercase().as_str() {
        "inf" | "infinity" => return Some(sign * f64::INFINITY),
        "nan" => return Some(f64::NAN),
        _ => {}
    }
    // Underscores only between digits.
    let b = body.as_bytes();
    for (i, c) in b.iter().enumerate() {
        if *c == b'_' {
            let ok = i > 0 && i + 1 < b.len() && b[i - 1].is_ascii_digit() && b[i + 1].is_ascii_digit();
            if !ok {
                return None;
            }
        }
    }
    let clean: String = body.chars().filter(|c| *c != '_').collect();
    let valid = !clean.is_empty()
        && clean
            .bytes()
            .all(|c| c.is_ascii_digit() || matches!(c, b'.' | b'e' | b'E' | b'+' | b'-'))
        && clean.bytes().any(|c| c.is_ascii_digit());
    if !valid {
        return None;
    }
    clean.parse::<f64>().ok().map(|f| sign * f)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_like_python() {
        let v = parse(
            br#"{"a":1,"b":[1.50,1e2,-0,"\u00e9\ud83d\ude00\n"],"a":2,"c":1e-5,"d":12345678901234567890123}"#,
        )
        .unwrap();
        assert_eq!(
            v.dumps(),
            r#"{"a":2,"b":[1.5,100.0,0,"\u00e9\ud83d\ude00\n"],"c":1e-05,"d":12345678901234567890123}"#
        );
    }

    #[test]
    fn python_numbers() {
        assert_eq!(py_float_str(1e16), "1e+16");
        assert_eq!(py_float_str(0.0001), "0.0001");
        assert_eq!(py_int(&J::Str(" 1_000 ".into())), Some(1000));
        assert_eq!(py_int(&J::Str("1.5".into())), None);
        assert_eq!(py_float(&J::Str("1_0.5".into())), Some(10.5));
        assert!(parse(b"[1.]").is_err());
    }
}
