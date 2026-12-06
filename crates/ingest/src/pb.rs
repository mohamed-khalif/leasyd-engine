//! OTLP protobuf -> OTLP JSON, as the current ingest makes it
//! (`json_format.MessageToDict(msg, use_integers_for_enums=True)`, then ids as hex):
//!
//! - fields in field-number order, under their JSON names;
//! - a field without presence only when it isn't its default (0, "", empty), one with presence
//!   (a message, a oneof member, `optional`) whenever it is set;
//! - 64-bit integers as strings, other integers and enums as numbers, doubles as Python floats
//!   (`"NaN"`, `"Infinity"` as strings), bytes as base64 except `traceId` / `spanId` /
//!   `parentSpanId` (hex);
//! - as protobuf reads: the last value of a repeated singular field wins, a message seen twice is
//!   merged, setting a oneof member clears the others, unknown fields are skipped, packed and
//!   unpacked repeated numbers both read.

use crate::json::{J, Obj};
use crate::schema::MESSAGES;

/// A protobuf field type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(missing_docs)]
pub enum Kind {
    Double,
    Float,
    Int64,
    Uint64,
    Int32,
    Fixed64,
    Fixed32,
    Bool,
    Str,
    Msg,
    Bytes,
    Uint32,
    Enum,
    Sfixed32,
    Sfixed64,
    Sint32,
    Sint64,
}

/// One field of a message (see `schema.rs`).
#[derive(Debug)]
pub struct Field {
    /// Field number.
    pub num: u32,
    /// JSON name.
    pub name: &'static str,
    /// Name in the `.proto` file.
    pub proto: &'static str,
    /// Type.
    pub kind: Kind,
    /// `repeated`.
    pub repeated: bool,
    /// Whether being set is tracked (messages, oneof members, `optional`).
    pub presence: bool,
    /// The oneof it belongs to.
    pub oneof: Option<&'static str>,
    /// Its message type (an index into `MESSAGES`), for `Msg`.
    pub msg: usize,
}

/// Why a body isn't a valid message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeError(pub String);

fn err<T>(what: &str) -> Result<T, DecodeError> {
    Err(DecodeError(what.to_owned()))
}

/// Decodes `bytes` as message `msg` into OTLP JSON.
pub fn decode(msg: usize, bytes: &[u8]) -> Result<J, DecodeError> {
    decode_depth(msg, bytes, 0)
}

enum Slot {
    One(Scalar),
    Many(Vec<Scalar>),
}

#[derive(Clone)]
enum Scalar {
    Varint(u64),
    Fixed64(u64),
    Fixed32(u32),
    Bytes(Vec<u8>),
}

const MAX_DEPTH: usize = 100;

fn decode_depth(msg: usize, bytes: &[u8], depth: usize) -> Result<J, DecodeError> {
    if depth > MAX_DEPTH {
        return err("message nested too deeply");
    }
    let fields = MESSAGES[msg].1;
    let mut slots: Vec<Option<Slot>> = (0..fields.len()).map(|_| None).collect();
    let mut r = Reader { b: bytes, i: 0 };
    while !r.done() {
        let tag = r.varint()?;
        let num = u32::try_from(tag >> 3).map_err(|_| DecodeError("bad field number".into()))?;
        let wire = (tag & 7) as u8;
        if num == 0 {
            return err("field number 0");
        }
        let value = match wire {
            0 => Scalar::Varint(r.varint()?),
            1 => Scalar::Fixed64(r.fixed64()?),
            2 => Scalar::Bytes(r.len_delimited()?.to_vec()),
            5 => Scalar::Fixed32(r.fixed32()?),
            3 => {
                r.skip_group(num)?;
                continue;
            }
            _ => return err("bad wire type"),
        };
        let Some(fi) = fields.iter().position(|f| f.num == num) else {
            continue; // unknown field
        };
        let f = &fields[fi];
        if f.repeated {
            let mut add: Vec<Scalar> = Vec::new();
            match (&value, packable(f.kind)) {
                (Scalar::Bytes(b), true) => unpack(f.kind, b, &mut add)?,
                (v, _) if wire_ok(f.kind, v) => add.push(v.clone()),
                _ => continue, // a wire type the field can't have: unknown
            }
            match &mut slots[fi] {
                Some(Slot::Many(v)) => v.extend(add),
                s => *s = Some(Slot::Many(add)),
            }
            continue;
        }
        if !wire_ok(f.kind, &value) {
            continue;
        }
        if let Some(group) = f.oneof {
            for (j, g) in fields.iter().enumerate() {
                if j != fi && g.oneof == Some(group) {
                    slots[j] = None;
                }
            }
        }
        match (&mut slots[fi], value) {
            // A message seen twice is merged: its bytes read one after the other.
            (Some(Slot::One(Scalar::Bytes(prev))), Scalar::Bytes(b)) if f.kind == Kind::Msg => prev.extend(b),
            (s, v) => *s = Some(Slot::One(v)),
        }
    }
    let mut out = Obj::default();
    for (f, slot) in fields.iter().zip(slots) {
        let Some(slot) = slot else { continue };
        match slot {
            Slot::Many(vs) => {
                if vs.is_empty() {
                    continue;
                }
                let mut arr = Vec::with_capacity(vs.len());
                for v in vs {
                    arr.push(convert(f, v, depth)?);
                }
                out.0.push((f.name.to_owned(), J::Arr(arr)));
            }
            Slot::One(v) => {
                if !f.presence && is_default(f.kind, &v) {
                    continue;
                }
                let j = convert(f, v, depth)?;
                out.0.push((f.name.to_owned(), j));
            }
        }
    }
    Ok(J::Obj(out))
}

fn packable(k: Kind) -> bool {
    !matches!(k, Kind::Str | Kind::Bytes | Kind::Msg)
}

fn wire_ok(k: Kind, v: &Scalar) -> bool {
    match v {
        Scalar::Varint(_) => matches!(
            k,
            Kind::Int64
                | Kind::Uint64
                | Kind::Int32
                | Kind::Uint32
                | Kind::Bool
                | Kind::Enum
                | Kind::Sint32
                | Kind::Sint64
        ),
        Scalar::Fixed64(_) => matches!(k, Kind::Double | Kind::Fixed64 | Kind::Sfixed64),
        Scalar::Fixed32(_) => matches!(k, Kind::Float | Kind::Fixed32 | Kind::Sfixed32),
        Scalar::Bytes(_) => matches!(k, Kind::Str | Kind::Bytes | Kind::Msg),
    }
}

fn unpack(k: Kind, b: &[u8], out: &mut Vec<Scalar>) -> Result<(), DecodeError> {
    let mut r = Reader { b, i: 0 };
    while !r.done() {
        out.push(match k {
            Kind::Double | Kind::Fixed64 | Kind::Sfixed64 => Scalar::Fixed64(r.fixed64()?),
            Kind::Float | Kind::Fixed32 | Kind::Sfixed32 => Scalar::Fixed32(r.fixed32()?),
            _ => Scalar::Varint(r.varint()?),
        });
    }
    Ok(())
}

fn is_default(k: Kind, v: &Scalar) -> bool {
    match v {
        Scalar::Varint(x) => match k {
            Kind::Int32 | Kind::Enum | Kind::Sint32 => truncate32(*x, k) == 0,
            Kind::Uint32 => (*x as u32) == 0,
            Kind::Bool => *x == 0,
            _ => *x == 0,
        },
        // -0.0 is not the default in proto3 (its bits aren't zero).
        Scalar::Fixed64(x) => *x == 0,
        Scalar::Fixed32(x) => *x == 0,
        Scalar::Bytes(b) => k != Kind::Msg && b.is_empty(),
    }
}

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "protobuf's 32-bit fields"
)]
fn truncate32(x: u64, k: Kind) -> i64 {
    match k {
        Kind::Sint32 => {
            let u = x as u32;
            i64::from(((u >> 1) as i32) ^ -((u & 1) as i32))
        }
        _ => i64::from(x as u32 as i32),
    }
}

const ID_KEYS: [&str; 3] = ["traceId", "spanId", "parentSpanId"];

#[allow(
    clippy::cast_possible_wrap,
    clippy::cast_possible_truncation,
    reason = "protobuf's integer types"
)]
fn convert(f: &Field, v: Scalar, depth: usize) -> Result<J, DecodeError> {
    Ok(match (f.kind, v) {
        (Kind::Msg, Scalar::Bytes(b)) => decode_depth(f.msg, &b, depth + 1)?,
        (Kind::Str, Scalar::Bytes(b)) => match String::from_utf8(b) {
            Ok(s) => J::Str(s),
            Err(_) => return err("string field is not valid UTF-8"),
        },
        (Kind::Bytes, Scalar::Bytes(b)) => {
            if ID_KEYS.contains(&f.name) {
                J::Str(hex(&b))
            } else {
                use base64::Engine as _;
                J::Str(base64::engine::general_purpose::STANDARD.encode(b))
            }
        }
        (Kind::Double, Scalar::Fixed64(x)) => float(f64::from_bits(x)),
        (Kind::Float, Scalar::Fixed32(x)) => {
            let v = f32::from_bits(x);
            if v.is_finite() {
                // Python: the shortest float32 spelling, read as a double.
                J::Float(format!("{v}").parse().unwrap_or(f64::from(v)))
            } else {
                float(f64::from(v))
            }
        }
        (Kind::Fixed64, Scalar::Fixed64(x)) | (Kind::Uint64, Scalar::Varint(x)) => J::Str(x.to_string()),
        (Kind::Sfixed64, Scalar::Fixed64(x)) | (Kind::Int64, Scalar::Varint(x)) => {
            J::Str((x as i64).to_string())
        }
        (Kind::Sint64, Scalar::Varint(x)) => J::Str((((x >> 1) as i64) ^ -((x & 1) as i64)).to_string()),
        (Kind::Fixed32, Scalar::Fixed32(x)) => J::Int(x.to_string()),
        (Kind::Sfixed32, Scalar::Fixed32(x)) => J::Int((x as i32).to_string()),
        (Kind::Uint32, Scalar::Varint(x)) => J::Int((x as u32).to_string()),
        (k @ (Kind::Int32 | Kind::Enum | Kind::Sint32), Scalar::Varint(x)) => {
            J::Int(truncate32(x, k).to_string())
        }
        (Kind::Bool, Scalar::Varint(x)) => J::Bool(x != 0),
        _ => return err("wire type mismatch"),
    })
}

fn float(x: f64) -> J {
    if x.is_nan() {
        J::Str("NaN".into())
    } else if x.is_infinite() {
        J::Str(if x > 0.0 { "Infinity" } else { "-Infinity" }.into())
    } else {
        J::Float(x)
    }
}

/// Lower-case hex.
#[must_use]
pub fn hex(b: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        let _ = write!(s, "{x:02x}");
    }
    s
}

struct Reader<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> Reader<'a> {
    fn done(&self) -> bool {
        self.i >= self.b.len()
    }

    fn varint(&mut self) -> Result<u64, DecodeError> {
        let mut x: u64 = 0;
        for shift in (0..70).step_by(7) {
            let Some(&c) = self.b.get(self.i) else {
                return err("truncated message");
            };
            self.i += 1;
            if shift < 64 {
                x |= u64::from(c & 0x7f) << shift;
            }
            if c & 0x80 == 0 {
                return Ok(x);
            }
        }
        err("varint too long")
    }

    fn fixed64(&mut self) -> Result<u64, DecodeError> {
        let Some(s) = self.b.get(self.i..self.i + 8) else {
            return err("truncated message");
        };
        self.i += 8;
        Ok(u64::from_le_bytes(s.try_into().unwrap_or([0; 8])))
    }

    fn fixed32(&mut self) -> Result<u32, DecodeError> {
        let Some(s) = self.b.get(self.i..self.i + 4) else {
            return err("truncated message");
        };
        self.i += 4;
        Ok(u32::from_le_bytes(s.try_into().unwrap_or([0; 4])))
    }

    fn len_delimited(&mut self) -> Result<&'a [u8], DecodeError> {
        let n = usize::try_from(self.varint()?).map_err(|_| DecodeError("bad length".into()))?;
        let end = self.i.checked_add(n).filter(|e| *e <= self.b.len());
        let Some(end) = end else {
            return err("truncated message");
        };
        let s = &self.b[self.i..end];
        self.i = end;
        Ok(s)
    }

    fn skip_group(&mut self, num: u32) -> Result<(), DecodeError> {
        loop {
            if self.done() {
                return err("unterminated group");
            }
            let tag = self.varint()?;
            let (n, w) = (tag >> 3, tag & 7);
            match w {
                0 => {
                    self.varint()?;
                }
                1 => {
                    self.fixed64()?;
                }
                2 => {
                    self.len_delimited()?;
                }
                5 => {
                    self.fixed32()?;
                }
                3 => self.skip_group(u32::try_from(n).unwrap_or(0))?,
                4 if n == u64::from(num) => return Ok(()),
                _ => return err("bad group"),
            }
        }
    }
}

/// OTLP JSON -> protobuf bytes for message `msg`, reading it as `json_format.Parse(...,
/// ignore_unknown_fields=True)` does: JSON or `.proto` field names, unknown names skipped, `null`
/// as unset, 64-bit integers as numbers or strings, doubles also as `"NaN"` / `"Infinity"`, bytes
/// as base64. `decode` of the result gives the canonical OTLP JSON.
pub fn encode_json(msg: usize, value: &J) -> Result<Vec<u8>, DecodeError> {
    let mut out = Vec::new();
    encode_obj(msg, value, &mut out, 0)?;
    Ok(out)
}

fn encode_obj(msg: usize, value: &J, out: &mut Vec<u8>, depth: usize) -> Result<(), DecodeError> {
    if depth > MAX_DEPTH {
        return err("message nested too deeply");
    }
    let J::Obj(o) = value else {
        return err(&format!("expected an object for {}", MESSAGES[msg].0));
    };
    let fields = MESSAGES[msg].1;
    for (k, v) in &o.0 {
        let Some(f) = fields.iter().find(|f| f.name == k || f.proto == k) else {
            continue;
        };
        if matches!(v, J::Null) {
            continue;
        }
        if f.repeated {
            let J::Arr(items) = v else {
                return err(&format!("repeated field {} must be a list", f.name));
            };
            for item in items {
                if matches!(item, J::Null) {
                    return err("null is not allowed in a repeated field");
                }
                encode_field(f, item, out, depth)?;
            }
        } else {
            encode_field(f, v, out, depth)?;
        }
    }
    Ok(())
}

fn put_varint(mut x: u64, out: &mut Vec<u8>) {
    while x >= 0x80 {
        out.push((x as u8) | 0x80);
        x >>= 7;
    }
    out.push(x as u8);
}

fn json_int(v: &J, lo: i128, hi: i128) -> Result<i128, DecodeError> {
    let n = match v {
        J::Int(s) => s.parse::<i128>().ok(),
        #[allow(clippy::cast_possible_truncation, reason = "checked whole")]
        J::Float(f) if f.is_finite() && f.fract() == 0.0 => Some(*f as i128),
        J::Str(s) if !s.contains(' ') => crate::json::py_int(&J::Str(s.clone())).or_else(|| {
            s.parse::<f64>()
                .ok()
                .filter(|f| f.fract() == 0.0)
                .map(|f| f as i128)
        }),
        _ => None,
    };
    match n {
        Some(n) if (lo..=hi).contains(&n) => Ok(n),
        _ => err(&format!("couldn't parse integer: {}", v.dumps())),
    }
}

fn json_float(v: &J) -> Result<f64, DecodeError> {
    match v {
        J::Int(s) => s.parse().map_err(|_| DecodeError("bad number".into())),
        J::Float(f) => Ok(*f),
        J::Str(s) => match s.as_str() {
            "NaN" => Ok(f64::NAN),
            "Infinity" => Ok(f64::INFINITY),
            "-Infinity" => Ok(f64::NEG_INFINITY),
            t => t
                .parse()
                .map_err(|_| DecodeError(format!("couldn't parse float: {t}"))),
        },
        _ => err(&format!("couldn't parse float: {}", v.dumps())),
    }
}

#[allow(
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation,
    reason = "protobuf's two's complement"
)]
fn encode_field(f: &Field, v: &J, out: &mut Vec<u8>, depth: usize) -> Result<(), DecodeError> {
    let tag = |wire: u64, out: &mut Vec<u8>| put_varint((u64::from(f.num) << 3) | wire, out);
    let (i32r, u32r, i64r, u64r) = (
        (i128::from(i32::MIN), i128::from(i32::MAX)),
        (0, i128::from(u32::MAX)),
        (i128::from(i64::MIN), i128::from(i64::MAX)),
        (0, i128::from(u64::MAX)),
    );
    match f.kind {
        Kind::Msg => {
            let mut inner = Vec::new();
            encode_obj(f.msg, v, &mut inner, depth + 1)?;
            tag(2, out);
            put_varint(inner.len() as u64, out);
            out.extend(inner);
        }
        Kind::Str => {
            let J::Str(s) = v else {
                return err(&format!("field {} must be a string", f.name));
            };
            tag(2, out);
            put_varint(s.len() as u64, out);
            out.extend_from_slice(s.as_bytes());
        }
        Kind::Bytes => {
            use base64::Engine as _;
            let J::Str(s) = v else {
                return err(&format!("field {} must be base64", f.name));
            };
            let std: String = s
                .chars()
                .map(|c| match c {
                    '-' => '+',
                    '_' => '/',
                    c => c,
                })
                .collect();
            let b = base64::engine::GeneralPurpose::new(
                &base64::alphabet::STANDARD,
                base64::engine::GeneralPurposeConfig::new()
                    .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent),
            )
            .decode(std.as_bytes())
            .map_err(|e| DecodeError(format!("bad base64 in {}: {e}", f.name)))?;
            tag(2, out);
            put_varint(b.len() as u64, out);
            out.extend(b);
        }
        Kind::Bool => {
            let J::Bool(b) = v else {
                return err(&format!("field {} must be true or false", f.name));
            };
            tag(0, out);
            put_varint(u64::from(*b), out);
        }
        Kind::Double => {
            tag(1, out);
            out.extend_from_slice(&json_float(v)?.to_le_bytes());
        }
        Kind::Float => {
            tag(5, out);
            out.extend_from_slice(&(json_float(v)? as f32).to_le_bytes());
        }
        Kind::Int32 | Kind::Enum => {
            tag(0, out);
            put_varint(json_int(v, i32r.0, i32r.1)? as i64 as u64, out);
        }
        Kind::Sint32 => {
            let n = json_int(v, i32r.0, i32r.1)? as i32;
            tag(0, out);
            put_varint(u64::from(((n << 1) ^ (n >> 31)) as u32), out);
        }
        Kind::Uint32 => {
            tag(0, out);
            put_varint(json_int(v, u32r.0, u32r.1)? as u64, out);
        }
        Kind::Int64 => {
            tag(0, out);
            put_varint(json_int(v, i64r.0, i64r.1)? as i64 as u64, out);
        }
        Kind::Sint64 => {
            let n = json_int(v, i64r.0, i64r.1)? as i64;
            tag(0, out);
            put_varint(((n << 1) ^ (n >> 63)) as u64, out);
        }
        Kind::Uint64 => {
            tag(0, out);
            put_varint(json_int(v, u64r.0, u64r.1)? as u64, out);
        }
        Kind::Fixed64 => {
            tag(1, out);
            out.extend_from_slice(&(json_int(v, u64r.0, u64r.1)? as u64).to_le_bytes());
        }
        Kind::Sfixed64 => {
            tag(1, out);
            out.extend_from_slice(&(json_int(v, i64r.0, i64r.1)? as i64).to_le_bytes());
        }
        Kind::Fixed32 => {
            tag(5, out);
            out.extend_from_slice(&(json_int(v, u32r.0, u32r.1)? as u32).to_le_bytes());
        }
        Kind::Sfixed32 => {
            tag(5, out);
            out.extend_from_slice(&(json_int(v, i32r.0, i32r.1)? as i32).to_le_bytes());
        }
    }
    Ok(())
}
