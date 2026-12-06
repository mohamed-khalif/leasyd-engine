//! The ingest (`obs-ingest`), as the current one (`services/ingest/ingest.py`), writing each
//! request's records to the write-ahead log (S3 Express) instead of Firehose; the merger
//! (`wal.rs`) turns them into the same `_incoming/` files Firehose writes. See `docs/INGEST.md`.
//!
//! The code follows the Python line by line (its numbers, truncations and long conversions), so the
//! lints against those are off here.
#![allow(
    clippy::too_many_lines,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::type_complexity,
    clippy::match_same_arms,
    clippy::items_after_statements,
    reason = "a faithful port of the Python ingest"
)]

pub mod droprules;
pub mod json;
pub mod meter;
pub mod otlp;
pub mod pb;
#[allow(missing_docs, clippy::all, clippy::pedantic, reason = "generated")]
pub mod schema;
pub mod wal;

use std::io::Read as _;

use async_trait::async_trait;
use base64::Engine as _;
use serde_json::{Value, json};

use crate::json::J;
use crate::meter::Meter;
use crate::otlp::{HttpError, Signal};

/// Largest body after gunzip.
pub const MAX_DECOMPRESSED_BYTES: usize = 64 * 1024 * 1024;

/// Where accepted records go: one object per request.
#[async_trait]
pub trait Wal: Send + Sync {
    /// Stores `body` (the request's records, back to back) for `tenant`'s `signal` at `now`.
    async fn put(&self, tenant: &str, signal: &str, body: Vec<u8>, now: f64) -> Result<(), String>;
}

/// Settings (the current ingest's environment variables).
#[derive(Debug, Clone)]
pub struct Config {
    /// `RETENTION_DAYS`: older items are refused.
    pub retention_days: i64,
    /// `MAX_FUTURE_SECONDS`: and items this far ahead.
    pub max_future_s: i64,
    /// `RECORD_COMPRESSION == "gzip"`: each record gzipped.
    pub gzip_records: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            retention_days: 30,
            max_future_s: 3600,
            gzip_records: true,
        }
    }
}

/// What a handler needs.
pub struct Deps<'a> {
    /// Settings.
    pub config: &'a Config,
    /// The container's meter (caps, rules, counts).
    pub meter: &'a Meter,
    /// The write-ahead log.
    pub wal: &'a dyn Wal,
    /// Random numbers for sampling without a trace id.
    pub rng: &'a mut dyn droprules::Random,
    /// Now (epoch seconds).
    pub now: f64,
}

fn tenant_ok(t: &str) -> bool {
    let b = t.as_bytes();
    (3..=40).contains(&b.len())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && b[0] != b'-'
        && b[b.len() - 1] != b'-'
}

fn log(v: &Value) {
    println!("{v}");
}

/// An API Gateway response with a JSON body.
fn respond(status: u16, error: Option<&str>) -> Value {
    let body = match error {
        None if status == 200 => "{}".to_owned(),
        e => J::Obj(json::Obj(vec![(
            "message".into(),
            J::Str(e.unwrap_or_default().to_owned()),
        )]))
        .dumps_spaced(),
    };
    json!({"statusCode": status, "headers": {"Content-Type": "application/json"}, "body": body})
}

/// The OTLP answer: 200 (with `partial_success` when items were refused) in the request's format.
fn otlp_response(signal: Signal, ctype: &str, partial: Option<(u64, &str)>) -> Value {
    if let Some((rejected, message)) = partial {
        let field = match signal {
            Signal::Logs => "rejectedLogRecords",
            Signal::Traces => "rejectedSpans",
            Signal::Metrics => "rejectedDataPoints",
        };
        if ctype == "application/x-protobuf" {
            let mut inner = Vec::new();
            inner.push(0x08);
            varint(rejected, &mut inner);
            if !message.is_empty() {
                inner.push(0x12);
                varint(message.len() as u64, &mut inner);
                inner.extend_from_slice(message.as_bytes());
            }
            let mut msg = vec![0x0a];
            varint(inner.len() as u64, &mut msg);
            msg.extend(inner);
            return json!({"statusCode": 200, "headers": {"Content-Type": ctype},
                          "body": base64::engine::general_purpose::STANDARD.encode(msg), "isBase64Encoded": true});
        }
        let mut p = json::Obj::default();
        p.set(field, J::Str(rejected.to_string()));
        if !message.is_empty() {
            p.set("errorMessage", J::Str(message.to_owned()));
        }
        let body = J::Obj(json::Obj(vec![("partialSuccess".into(), J::Obj(p))])).dumps_spaced();
        return json!({"statusCode": 200, "headers": {"Content-Type": "application/json"}, "body": body});
    }
    if ctype == "application/x-protobuf" {
        // An empty Export*ServiceResponse is zero bytes.
        return json!({"statusCode": 200, "headers": {"Content-Type": ctype}, "body": "", "isBase64Encoded": true});
    }
    respond(200, None)
}

pub(crate) fn varint(mut x: u64, out: &mut Vec<u8>) {
    while x >= 0x80 {
        out.push((x as u8) | 0x80);
        x >>= 7;
    }
    out.push(x as u8);
}

/// Lower-cased headers.
#[must_use]
pub fn headers(event: &Value) -> Vec<(String, String)> {
    event["headers"]
        .as_object()
        .map(|h| {
            h.iter()
                .map(|(k, v)| (k.to_lowercase(), v.as_str().unwrap_or_default().to_owned()))
                .collect()
        })
        .unwrap_or_default()
}

/// A header's value.
#[must_use]
pub fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    // A Python dict built from the headers keeps the last of repeated names.
    headers
        .iter()
        .rev()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

/// The raw body length as Python's `len(event.get("body") or "")` (characters).
fn body_len(event: &Value) -> i64 {
    i64::try_from(event["body"].as_str().unwrap_or_default().chars().count()).unwrap_or(i64::MAX)
}

/// The request body: base64-decoded, gunzipped when gzip (by its magic bytes, as API Gateway may
/// already have decompressed it).
pub fn body(event: &Value, headers: &[(String, String)]) -> Result<Vec<u8>, HttpError> {
    let raw = event["body"].as_str().unwrap_or_default();
    let data = if event["isBase64Encoded"].as_bool().unwrap_or(false) {
        // Python's b64decode skips characters outside the alphabet.
        let clean: String = raw
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '='))
            .collect();
        base64::engine::GeneralPurpose::new(
            &base64::alphabet::STANDARD,
            base64::engine::GeneralPurposeConfig::new()
                .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent)
                .with_decode_allow_trailing_bits(true),
        )
        .decode(clean.trim_end_matches('='))
        .map_err(|e| HttpError::new(400, format!("bad base64 body: {e}")))?
    } else {
        raw.as_bytes().to_vec()
    };
    if header(headers, "content-encoding").is_some_and(|e| e.eq_ignore_ascii_case("gzip"))
        && data.starts_with(b"\x1f\x8b")
    {
        let mut out = Vec::new();
        let limit = (MAX_DECOMPRESSED_BYTES + 1) as u64;
        flate2::read::MultiGzDecoder::new(&data[..])
            .take(limit)
            .read_to_end(&mut out)
            .map_err(|e| HttpError::new(400, format!("bad gzip body: {e}")))?;
        if out.len() > MAX_DECOMPRESSED_BYTES {
            return Err(HttpError::new(413, "decompressed body too large"));
        }
        return Ok(out);
    }
    Ok(data)
}

fn size_text(n: i64) -> String {
    for (unit, size) in [("GB", 1e9), ("MB", 1e6), ("KB", 1e3)] {
        #[allow(clippy::cast_precision_loss, reason = "a size for people")]
        let x = n as f64;
        if x >= size {
            return format!("{} {unit}", py_g(x / size));
        }
    }
    format!("{n} bytes")
}

/// Python's `f"{x:g}"` (6 significant digits).
pub(crate) fn py_g(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf" } else { "-inf" }.into();
    }
    let sci = format!("{x:.5e}");
    let (m, e) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = e.parse().unwrap_or(0);
    let strip = |s: &str| -> String {
        if s.contains('.') {
            s.trim_end_matches('0').trim_end_matches('.').to_owned()
        } else {
            s.to_owned()
        }
    };
    if (-4..6).contains(&exp) {
        let decimals = usize::try_from(5 - exp).unwrap_or(0);
        strip(&format!("{x:.decimals$}"))
    } else {
        format!("{}e{}{:02}", strip(m), if exp < 0 { '-' } else { '+' }, exp.abs())
    }
}

/// What `accept` stored.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Accepted {
    /// Records.
    pub records: usize,
    /// Their bytes before compression (metered).
    pub bytes: i64,
    /// Bytes stored.
    pub sent_bytes: i64,
    /// Items received.
    pub items: u64,
    /// Items the drop rules dropped.
    pub dropped: u64,
}

impl Accepted {
    fn log_fields(&self) -> Value {
        json!({"records": self.records, "bytes": self.bytes, "sent_bytes": self.sent_bytes,
               "items": self.items, "dropped": self.dropped})
    }
}

/// The records `accept` would store for a document (drop rules applied) -> (records, received, dropped).
pub fn records_of(
    signal: Signal,
    doc: &mut J,
    rules: &[J],
    rng: &mut dyn droprules::Random,
) -> (Vec<Vec<u8>>, u64, u64) {
    let (received, dropped) = droprules::apply(signal, doc, rules, rng);
    let (records, oversized) = otlp::to_records(signal, doc);
    for _ in 0..oversized {
        log(&json!({"dropped_oversized_item": signal.name()}));
    }
    (records, received, dropped)
}

/// Gzips one record as the current ingest does (level 6).
#[must_use]
pub fn gzip(record: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(6));
    let _ = enc.write_all(record);
    enc.finish().unwrap_or_default()
}

/// Applies the drop rules, stores what is left and meters it.
pub async fn accept(
    tenant: &str,
    signal: Signal,
    doc: &mut J,
    rejected: u64,
    deps: &mut Deps<'_>,
) -> Result<Accepted, HttpError> {
    let rules = deps.meter.drop_rules(tenant, deps.now).await;
    let (records, received, dropped) = records_of(signal, doc, &rules, deps.rng);
    store(tenant, signal.name(), records, received, dropped, rejected, deps).await
}

/// Stores records (gzipped each when configured) as one WAL object and meters them.
pub async fn store(
    tenant: &str,
    signal: &str,
    records: Vec<Vec<u8>>,
    items: u64,
    dropped: u64,
    rejected: u64,
    deps: &mut Deps<'_>,
) -> Result<Accepted, HttpError> {
    let raw_bytes = i64::try_from(records.iter().map(Vec::len).sum::<usize>()).unwrap_or(i64::MAX);
    let n = records.len();
    let stored: Vec<u8> = if deps.config.gzip_records {
        records.iter().flat_map(|r| gzip(r)).collect()
    } else {
        records.concat()
    };
    let sent = i64::try_from(stored.len()).unwrap_or(i64::MAX);
    if n > 0 {
        deps.wal
            .put(tenant, signal, stored, deps.now)
            .await
            .map_err(|e| HttpError::new(503, format!("the data couldn't be stored; retry ({e})")))?;
    }
    let as_i64 = |x: u64| i64::try_from(x).unwrap_or(i64::MAX);
    deps.meter
        .add(
            tenant,
            raw_bytes,
            as_i64(items),
            0,
            Some(signal),
            as_i64(dropped),
            as_i64(rejected),
            deps.now,
        )
        .await;
    Ok(Accepted {
        records: n,
        bytes: raw_bytes,
        sent_bytes: sent,
        items,
        dropped,
    })
}

/// Answers one API Gateway event to the ingest.
pub async fn handle(event: &Value, deps: &mut Deps<'_>) -> Value {
    let path = event["path"].as_str().unwrap_or_default();
    let path_trimmed = path.trim_end_matches('/');
    if path_trimmed.ends_with("/v1/rum") {
        return rum::handle(event, deps).await;
    }
    match handle_otlp(event, path, path_trimmed, deps).await {
        Ok(v) => v,
        Err(e) => {
            log(&json!({"status": e.status, "error": e.message}));
            respond(e.status, Some(&e.message))
        }
    }
}

async fn handle_otlp(
    event: &Value,
    path: &str,
    trimmed: &str,
    deps: &mut Deps<'_>,
) -> Result<Value, HttpError> {
    let tenant = event["requestContext"]["authorizer"]["tenant"]
        .as_str()
        .unwrap_or_default();
    if !tenant_ok(tenant) {
        return Err(HttpError::new(401, "no tenant for this API key"));
    }
    let last = trimmed.rsplit('/').next().unwrap_or_default();
    if last == "cloudwatch-metrics" || last == "cloudwatch-logs" {
        return Ok(cloudwatch::firehose_handler(event, tenant, last, deps).await);
    }
    let signal = Signal::from_path(last);
    if signal.is_none() && last != "profiles" {
        return Err(HttpError::new(
            404,
            format!("unknown signal path {}", otlp::py_repr(path)),
        ));
    }
    let hs = headers(event);
    let ctype = header(&hs, "content-type")
        .filter(|c| !c.is_empty())
        .unwrap_or("application/x-protobuf")
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    let now = deps.now;
    if let Some(closed) = deps.meter.closed(tenant, now).await {
        deps.meter
            .add(tenant, 0, 0, body_len(event), None, 0, 0, now)
            .await;
        log(&json!({"tenant": tenant, "signal": last, "refused": closed}));
        // 403: not retryable, so exporters drop the data instead of retrying it forever.
        return Ok(respond(403, Some(&closed)));
    }
    if let Some(cap) = deps.meter.over_cap(tenant, now).await {
        deps.meter
            .add(tenant, 0, 0, body_len(event), None, 0, 0, now)
            .await;
        #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
        let wait = 86400 - (now as i64).rem_euclid(86400);
        log(&json!({"tenant": tenant, "signal": last, "refused": "daily cap", "cap_bytes": cap}));
        let mut out = respond(
            429,
            Some(&format!(
                "daily data limit reached ({} a day for this account); data is accepted again from 00:00 UTC, or raise the limit in Leasyd",
                size_text(cap)
            )),
        );
        out["headers"]["Retry-After"] = json!(wait.to_string());
        return Ok(out);
    }
    let body = body(event, &hs)?;
    let Some(signal) = signal else {
        return profiles::accept(tenant, &body, &ctype, deps).await;
    };
    let mut doc = otlp::parse(signal, &body, &ctype)?;
    let (rejected, why) = otlp::reject_out_of_range(
        signal,
        &mut doc,
        now,
        deps.config.retention_days,
        deps.config.max_future_s,
    );
    let out = accept(tenant, signal, &mut doc, rejected, deps).await?;
    let mut line = json!({"tenant": tenant, "signal": signal.name()});
    merge(&mut line, out.log_fields());
    if rejected > 0 {
        line["rejected"] = json!(rejected);
    }
    log(&line);
    Ok(otlp_response(
        signal,
        &ctype,
        why.as_deref().map(|w| (rejected, w)),
    ))
}

fn merge(a: &mut Value, b: Value) {
    if let (Some(a), Value::Object(b)) = (a.as_object_mut(), b) {
        a.extend(b);
    }
}

pub mod cloudwatch;
pub mod profiles;
pub mod rum;
