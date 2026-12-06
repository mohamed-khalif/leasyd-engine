//! OTLP requests -> records, as the current ingest (`services/ingest/ingest.py`): `parse`,
//! `reject_out_of_range`, `to_records`.

use crate::json::{self, J, Obj};
use crate::{pb, schema};

/// Firehose's record limit (1,000 KiB) less room for the wrapping: the same records as today.
pub const MAX_RECORD_BYTES: usize = 1000 * 1024 - 4096;
/// A log body longer than a record is cut to this many characters.
pub const TRUNCATED_BODY_CHARS: usize = 256 * 1024;
const METRIC_KINDS: [&str; 5] = ["gauge", "sum", "histogram", "exponentialHistogram", "summary"];

/// One of the OTLP signals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    /// Log records.
    Logs,
    /// Spans.
    Traces,
    /// Metric data points.
    Metrics,
}

impl Signal {
    /// From the path's last part.
    #[must_use]
    pub fn from_path(s: &str) -> Option<Self> {
        match s {
            "logs" => Some(Self::Logs),
            "traces" => Some(Self::Traces),
            "metrics" => Some(Self::Metrics),
            _ => None,
        }
    }

    /// `logs`, `traces`, `metrics`.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Logs => "logs",
            Self::Traces => "traces",
            Self::Metrics => "metrics",
        }
    }

    /// (top-level key, scope list key, item list key).
    #[must_use]
    pub fn keys(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Logs => ("resourceLogs", "scopeLogs", "logRecords"),
            Self::Traces => ("resourceSpans", "scopeSpans", "spans"),
            Self::Metrics => ("resourceMetrics", "scopeMetrics", "metrics"),
        }
    }

    fn request(self) -> usize {
        match self {
            Self::Logs => schema::LOGS_REQUEST,
            Self::Traces => schema::TRACES_REQUEST,
            Self::Metrics => schema::METRICS_REQUEST,
        }
    }

    /// All three.
    pub const ALL: [Signal; 3] = [Signal::Logs, Signal::Traces, Signal::Metrics];
}

/// A refused request: its HTTP status and message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpError {
    /// HTTP status.
    pub status: u16,
    /// Message for the client.
    pub message: String,
}

impl HttpError {
    /// A refusal.
    #[must_use]
    pub fn new(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
}

/// An OTLP request (protobuf or JSON) -> `{top: [resources]}`, `obs.*` resource attributes removed.
pub fn parse(signal: Signal, body: &[u8], ctype: &str) -> Result<J, HttpError> {
    let (top, _, _) = signal.keys();
    let doc = match ctype {
        "application/x-protobuf" => pb::decode(signal.request(), body)
            .map_err(|e| HttpError::new(400, format!("bad protobuf body: {}", e.0)))?,
        "application/json" => {
            let doc =
                json::parse(body).map_err(|e| HttpError::new(400, format!("bad JSON body: {}", e.0)))?;
            if !matches!(doc, J::Obj(_)) {
                return Err(HttpError::new(400, "JSON body must be an object"));
            }
            if !doc.get(top).is_some_and(J::truthy) {
                let other = Signal::ALL
                    .into_iter()
                    .find(|s| *s != signal && doc.get(s.keys().0).is_some_and(J::truthy));
                if let Some(o) = other {
                    return Err(HttpError::new(
                        400,
                        format!(
                            "this is OTLP {} ({}); send it to /v1/{}, not /v1/{}",
                            o.name(),
                            o.keys().0,
                            o.name(),
                            signal.name()
                        ),
                    ));
                }
            }
            doc
        }
        other => {
            return Err(HttpError::new(
                415,
                format!("unsupported content type {}", py_repr(other)),
            ));
        }
    };
    let mut resources = match doc.get(top) {
        Some(v) if v.truthy() => v.clone(),
        _ => J::Arr(Vec::new()),
    };
    if let J::Arr(list) = &mut resources {
        for r in list.iter_mut() {
            strip_reserved(r);
        }
    }
    Ok(J::Obj(Obj(vec![(top.to_owned(), resources)])))
}

/// Python's `repr(str)` for messages.
#[must_use]
pub fn py_repr(s: &str) -> String {
    J::Str(s.to_owned()).py_repr()
}

fn strip_reserved(entry: &mut J) {
    let Some(res) = entry
        .as_obj_mut()
        .and_then(|o| o.get_mut("resource"))
        .and_then(J::as_obj_mut)
    else {
        return;
    };
    if let Some(J::Arr(attrs)) = res.get_mut("attributes") {
        attrs.retain(|a| {
            !a.get("key")
                .map(J::py_str)
                .unwrap_or_default()
                .starts_with("obs.")
        });
    }
}

/// Why items were refused, for the answer's `partial_success`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Refused {
    /// Before 1973 (milliseconds or seconds, not nanoseconds).
    pub unit: u64,
    /// Older than the retention.
    pub old: u64,
    /// Too far ahead.
    pub future: u64,
}

/// Removes items Leasyd could never show (older than `retention_days`, a smaller unit than
/// nanoseconds, more than `max_future_s` ahead) -> (how many, why). Items without a time are kept.
#[allow(clippy::cast_possible_truncation, reason = "nanosecond bounds")]
pub fn reject_out_of_range(
    signal: Signal,
    doc: &mut J,
    now: f64,
    retention_days: i64,
    max_future_s: i64,
) -> (u64, Option<String>) {
    #[allow(clippy::cast_precision_loss, reason = "as Python")]
    let lo = ((now - (retention_days * 86400) as f64) * 1e9) as i128;
    #[allow(clippy::cast_precision_loss, reason = "as Python")]
    let hi = ((now + max_future_s as f64) * 1e9) as i128;
    let mut why = Refused::default();
    let mut refused = |t: Option<i128>| -> bool {
        let Some(t) = t.filter(|t| *t != 0) else {
            return false;
        };
        if t < lo {
            if t < 100_000_000_000_000_000 {
                why.unit += 1;
            } else {
                why.old += 1;
            }
            return true;
        }
        if t > hi {
            why.future += 1;
            return true;
        }
        false
    };
    let (top, scope_key, item_key) = signal.keys();
    let mut n: u64 = 0;
    let Some(J::Arr(resources)) = doc.as_obj_mut().and_then(|d| d.get_mut(top)) else {
        return (0, None);
    };
    for res in resources {
        let Some(J::Arr(scopes)) = res.as_obj_mut().and_then(|r| r.get_mut(scope_key)) else {
            continue;
        };
        for scope in scopes {
            let Some(scope) = scope.as_obj_mut() else { continue };
            if signal == Signal::Metrics {
                let Some(J::Arr(metrics)) = scope.get_mut(item_key) else {
                    continue;
                };
                for m in metrics {
                    let Some(m) = m.as_obj_mut() else { continue };
                    for kind in METRIC_KINDS {
                        let Some(J::Obj(k)) = m.get_mut(kind) else {
                            continue;
                        };
                        let Some(J::Arr(points)) = k.get_mut("dataPoints") else {
                            continue;
                        };
                        if points.is_empty() {
                            continue;
                        }
                        let before = points.len();
                        points.retain(|p| !refused(p.get("timeUnixNano").and_then(json::py_int)));
                        n += (before - points.len()) as u64;
                    }
                }
            } else {
                let field = if signal == Signal::Logs {
                    "timeUnixNano"
                } else {
                    "startTimeUnixNano"
                };
                let items = match scope.get(item_key) {
                    Some(J::Arr(a)) => a.clone(),
                    _ => Vec::new(),
                };
                let before = items.len();
                let keep: Vec<J> = items
                    .into_iter()
                    .filter(|it| {
                        let t = it
                            .get(field)
                            .and_then(json::py_int)
                            .filter(|t| *t != 0)
                            .or_else(|| {
                                if signal == Signal::Logs {
                                    it.get("observedTimeUnixNano").and_then(json::py_int)
                                } else {
                                    None
                                }
                            });
                        !refused(t)
                    })
                    .collect();
                n += (before - keep.len()) as u64;
                scope.set(item_key, J::Arr(keep));
            }
        }
    }
    if n == 0 {
        return (0, None);
    }
    let noun = match signal {
        Signal::Logs => "log records",
        Signal::Traces => "spans",
        Signal::Metrics => "data points",
    };
    let mut parts = Vec::new();
    if why.unit > 0 {
        parts.push(format!(
            "{} with timestamps before 1973: timestamps must be nanoseconds since 1970 (these look like milliseconds or seconds)",
            why.unit
        ));
    }
    if why.old > 0 {
        parts.push(format!(
            "{} older than {retention_days} days (Leasyd keeps {retention_days} days)",
            why.old
        ));
    }
    if why.future > 0 {
        parts.push(format!(
            "{} more than {} minutes in the future (check the sender's clock)",
            why.future,
            max_future_s.div_euclid(60)
        ));
    }
    (n, Some(format!("{n} {noun} not accepted: {}", parts.join("; "))))
}

/// Log records, spans or metric data points in a document.
#[must_use]
pub fn count(signal: Signal, doc: &J) -> u64 {
    let (top, scope_key, item_key) = signal.keys();
    let mut n = 0;
    for res in doc.list(top) {
        for scope in res.list(scope_key) {
            for item in scope.list(item_key) {
                if signal == Signal::Metrics {
                    for kind in METRIC_KINDS {
                        n += item.get(kind).map_or(0, |k| k.list("dataPoints").len()) as u64;
                    }
                } else {
                    n += 1;
                }
            }
        }
    }
    n
}

fn line(obj: &J) -> Vec<u8> {
    let mut s = obj.dumps();
    s.push('\n');
    s.into_bytes()
}

fn wrap(top: &str, resources: Vec<J>) -> J {
    J::Obj(Obj(vec![(top.to_owned(), J::Arr(resources))]))
}

fn without(o: &Obj, key: &str) -> Obj {
    Obj(o.0.iter().filter(|(k, _)| k != key).cloned().collect())
}

fn with(mut o: Obj, key: &str, v: J) -> J {
    o.set(key, v);
    J::Obj(o)
}

/// One newline-terminated OTLP JSON document per record, each at most `MAX_RECORD_BYTES`: the
/// whole request if it fits, else one per resource, else batches of items within each scope.
#[must_use]
pub fn to_records(signal: Signal, doc: &J) -> (Vec<Vec<u8>>, u64) {
    let (top, scope_key, item_key) = signal.keys();
    let mut out = Vec::new();
    let mut dropped = 0;
    let whole = line(doc);
    if whole.len() <= MAX_RECORD_BYTES {
        if doc.get(top).is_some_and(J::truthy) {
            out.push(whole);
        }
        return (out, 0);
    }
    for resource in doc.list(top) {
        let one = line(&wrap(top, vec![resource.clone()]));
        if one.len() <= MAX_RECORD_BYTES {
            out.push(one);
            continue;
        }
        let empty = Obj::default();
        let r = resource.as_obj().unwrap_or(&empty);
        let shell = without(r, scope_key);
        for scope in resource.list(scope_key) {
            let s = scope.as_obj().unwrap_or(&empty);
            let scope_shell = without(s, item_key);
            let record = |batch: Vec<J>| {
                line(&wrap(
                    top,
                    vec![with(
                        shell.clone(),
                        scope_key,
                        J::Arr(vec![with(scope_shell.clone(), item_key, J::Arr(batch))]),
                    )],
                ))
            };
            let base = record(Vec::new()).len();
            let mut batch: Vec<J> = Vec::new();
            let mut size = base;
            for item in scope.list(item_key) {
                let Some(item) = fit(signal, item, MAX_RECORD_BYTES.saturating_sub(base)) else {
                    dropped += 1;
                    continue;
                };
                let n = item.dumps().len() + 1;
                if !batch.is_empty() && size + n > MAX_RECORD_BYTES {
                    out.push(record(std::mem::take(&mut batch)));
                    size = base;
                }
                batch.push(item);
                size += n;
            }
            if !batch.is_empty() {
                out.push(record(batch));
            }
        }
    }
    (out, dropped)
}

/// A single item bigger than a record: a log body is cut, anything else dropped (None).
fn fit(signal: Signal, item: &J, room: usize) -> Option<J> {
    if item.dumps().len() <= room {
        return Some(item.clone());
    }
    if signal == Signal::Logs
        && let Some(J::Str(body)) = item.get("body").and_then(|b| b.get("stringValue"))
        && matches!(item.get("body"), Some(J::Obj(_)))
    {
        let mut o = item.as_obj()?.clone();
        let cut: String = body.chars().take(TRUNCATED_BODY_CHARS).collect();
        o.set("body", J::Obj(Obj(vec![("stringValue".into(), J::Str(cut))])));
        let mut attrs = match o.get("attributes") {
            Some(J::Arr(a)) => a.clone(),
            _ => Vec::new(),
        };
        attrs.push(J::Obj(Obj(vec![
            ("key".into(), J::Str("log.body.truncated".into())),
            (
                "value".into(),
                J::Obj(Obj(vec![("boolValue".into(), J::Bool(true))])),
            ),
        ])));
        o.set("attributes", J::Arr(attrs));
        let item = J::Obj(o);
        if item.dumps().len() <= room {
            return Some(item);
        }
    }
    None
}
