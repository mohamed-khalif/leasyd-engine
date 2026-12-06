//! What a selector reads (its signal, kind and name conditions) and how `PromQL` labels map to the
//! engine's fields and back, as the current engine's `promql.py`.

use serde_json::{Value, json};

use crate::PromQLError;
use crate::parse::Matcher;

/// Severity ranges for the `severity_range` label.
pub const SEVERITY_RANGES: [(&str, i64, i64); 5] = [
    ("ERROR_FATAL", 17, 24),
    ("WARN", 13, 16),
    ("INFO", 9, 12),
    ("TRACE_DEBUG", 1, 8),
    ("UNKNOWN", 0, 0),
];
/// Span kinds by number.
pub const SPAN_KINDS: [&str; 6] = [
    "UNSPECIFIED",
    "INTERNAL",
    "SERVER",
    "CLIENT",
    "PRODUCER",
    "CONSUMER",
];
/// Span status codes by number.
pub const STATUS_CODES: [&str; 3] = ["UNSET", "OK", "ERROR"];

/// What a selector's values are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// One per record (logs, spans): counted.
    Count,
    /// Span durations (histograms).
    Duration,
    /// A metric's value.
    Value,
    /// A histogram's count.
    CountField,
    /// A histogram's sum.
    SumField,
    /// A histogram's buckets.
    Bucket,
}

impl Kind {
    /// The metrics column it reads.
    #[must_use]
    pub fn field(self) -> &'static str {
        match self {
            Kind::CountField => "count",
            Kind::SumField => "sum",
            _ => "value",
        }
    }
}

fn err(msg: impl Into<String>) -> PromQLError {
    PromQLError(msg.into())
}

fn pseudo(name: &str) -> Option<(&'static str, Kind)> {
    Some(match name {
        "leasyd.logs" | "leasyd_logs" | "leasyd_logs_total" => ("logs", Kind::Count),
        "leasyd.spans" | "leasyd_spans" | "leasyd_spans_total" => ("traces", Kind::Count),
        "leasyd.span.duration" | "leasyd_span_duration" | "leasyd_span_duration_seconds" => {
            ("traces", Kind::Duration)
        }
        _ => return None,
    })
}

/// A selector's signal, kind and the conditions its metric name sets.
///
/// # Errors
/// Not exactly one metric name.
pub fn source(matchers: &[Matcher]) -> Result<(&'static str, Kind, Vec<Value>), PromQLError> {
    let names: Vec<&Matcher> = matchers.iter().filter(|m| m.0 == "__name__").collect();
    let [(_, op, name)] = names.as_slice() else {
        return Err(err("give exactly one metric name per selector"));
    };
    if op == "=" {
        if let Some((signal, kind)) = pseudo(name) {
            return Ok((signal, kind, vec![]));
        }
    } else {
        // A regex over metric names.
        let (o, v) = match op.as_str() {
            "=~" => ("regex", json!(name)),
            "!~" => ("not_regex", json!(name)),
            _ => ("not_in", json!([name])),
        };
        return Ok((
            "metrics",
            Kind::Value,
            vec![json!({"field": "metric_name", "op": o, "value": v})],
        ));
    }
    let mut name = name.clone();
    let mut kind = Kind::Value;
    for (suffix, k) in [
        ("_count", Kind::CountField),
        ("_sum", Kind::SumField),
        ("_bucket", Kind::Bucket),
    ] {
        if let Some(base) = name.strip_suffix(suffix) {
            name = base.to_owned();
            kind = k;
        }
    }
    let mut candidates = vec![name.clone(), name.replace('_', ".")];
    if let Some(base) = name.strip_suffix("_total") {
        candidates.extend([base.to_owned(), base.replace('_', ".")]);
    }
    candidates.sort();
    candidates.dedup();
    Ok((
        "metrics",
        kind,
        vec![json!({"field": "metric_name", "op": "in", "value": candidates})],
    ))
}

/// How a label's values are written in the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum How {
    /// As they are.
    Plain,
    /// A span kind number.
    SpanKind,
    /// A status code number.
    Status,
    /// A severity number, shown as its range.
    Range,
}

fn attr_key_ok(k: &str) -> bool {
    (1..=128).contains(&k.len())
        && k.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-' | '/' | ':'))
}

/// A `PromQL` label -> the engine field and how its values are written.
///
/// # Errors
/// A label name the engine can't take.
pub fn label_field(signal: &str, label: &str) -> Result<(String, How), PromQLError> {
    let special = match (signal, label) {
        (_, "service_name" | "service.name") => Some(("service", How::Plain)),
        ("traces", "span_name" | "span.name") => Some(("name", How::Plain)),
        ("traces", "span_kind" | "span.kind") => Some(("kind", How::SpanKind)),
        ("traces", "status_code" | "otel.status_code") => Some(("status_code", How::Status)),
        ("logs", "severity_text") => Some(("severity_text", How::Plain)),
        ("logs", "severity_number") => Some(("severity_number", How::Plain)),
        ("logs", "severity_range") => Some(("severity_number", How::Range)),
        _ => None,
    };
    if let Some((f, how)) = special {
        return Ok((f.to_owned(), how));
    }
    if !attr_key_ok(label) {
        return Err(err(format!("bad label name '{label}'")));
    }
    let mut keys = vec![label.to_owned()];
    if label.contains('_') {
        keys.push(label.replace('_', "."));
    }
    Ok((format!("label.{}", keys.join("|")), How::Plain))
}

fn encode(how: How, value: &str) -> String {
    let names: &[&str] = match how {
        How::SpanKind => &SPAN_KINDS,
        How::Status => &STATUS_CODES,
        _ => return value.to_owned(),
    };
    let prefix = if how == How::SpanKind {
        "SPAN_KIND_"
    } else {
        "STATUS_CODE_"
    };
    let upper = value.to_uppercase();
    let v = upper.strip_prefix(prefix).unwrap_or(&upper);
    names
        .iter()
        .position(|n| *n == v)
        .map_or_else(|| value.to_owned(), |i| i.to_string())
}

/// A group value from the engine -> the label value shown (None: no value).
#[must_use]
pub fn decode(how: How, value: &Value) -> Option<String> {
    if value.is_null() {
        return None;
    }
    let num = value
        .as_f64()
        .or_else(|| value.as_str().and_then(|s| s.parse().ok()));
    #[allow(
        clippy::cast_possible_truncation,
        reason = "as the current engine, int(float(v))"
    )]
    let index = num.map(|x| x.trunc() as i64);
    match how {
        How::SpanKind | How::Status => {
            let names: &[&str] = if how == How::SpanKind {
                &SPAN_KINDS
            } else {
                &STATUS_CODES
            };
            Some(
                index
                    .and_then(|i| usize::try_from(i).ok())
                    .and_then(|i| names.get(i))
                    .map_or_else(|| plain(value), |n| (*n).to_owned()),
            )
        }
        How::Range => {
            let n = index.unwrap_or(0);
            Some(
                SEVERITY_RANGES
                    .iter()
                    .find(|(_, lo, hi)| (*lo..=*hi).contains(&n))
                    .map_or("UNKNOWN", |r| r.0)
                    .to_owned(),
            )
        }
        How::Plain => Some(plain(value)),
    }
}

fn plain(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => i.to_string(),
            (None, Some(x)) => crate::fmt_number(x),
            _ => n.to_string(),
        },
        Value::Bool(b) => if *b { "True" } else { "False" }.to_owned(),
        other => other.to_string(),
    }
}

/// Label matchers -> (engine conditions, services).
///
/// # Errors
/// A bad label or severity range.
pub fn conditions(
    signal: &str,
    matchers: &[Matcher],
) -> Result<(Vec<Value>, Option<Vec<String>>), PromQLError> {
    let mut wh = Vec::new();
    let mut services: Option<Vec<String>> = None;
    for (label, op, value) in matchers {
        if label == "__name__" {
            continue;
        }
        let (field, how) = label_field(signal, label)?;
        if how == How::Range {
            if op != "=" && op != "!=" {
                return Err(err("severity_range takes = or !="));
            }
            let Some((_, lo, hi)) = SEVERITY_RANGES.iter().find(|r| r.0 == value) else {
                return Err(err(
                    "severity_range is one of ['ERROR_FATAL', 'INFO', 'TRACE_DEBUG', 'UNKNOWN', 'WARN']",
                ));
            };
            let mut nums: Vec<String> = (*lo..=*hi).map(|n| n.to_string()).collect();
            if value == "UNKNOWN" {
                nums.push("0".into());
            }
            wh.push(json!({"field": "severity_number", "op": if op == "=" { "in" } else { "not_in" }, "value": nums}));
            continue;
        }
        let value = if (op == "=" || op == "!=") && matches!(how, How::SpanKind | How::Status) {
            encode(how, value)
        } else {
            value.clone()
        };
        match op.as_str() {
            "=" if field == "service" && !value.is_empty() => {
                // As the current engine: a second service= keeps the value only if both agree (an
                // empty list then means no service filter at all).
                services = Some(match services {
                    Some(s) if !s.is_empty() && !s.contains(&value) => vec![],
                    _ => vec![value],
                });
            }
            "=" if value.is_empty() => wh.push(json!({"field": field, "op": "not_exists"})),
            "=" => wh.push(json!({"field": field, "op": "=", "value": value})),
            "!=" if value.is_empty() => wh.push(json!({"field": field, "op": "exists"})),
            "!=" => wh.push(json!({"field": field, "op": "not_in", "value": [value]})),
            _ => wh.push(
                json!({"field": field, "op": if op == "=~" { "regex" } else { "not_regex" }, "value": value}),
            ),
        }
    }
    Ok((wh, services))
}

/// Whether the selector asks for runs that count (`check_excluded=""`), so hand-excluded runs are
/// left out too.
#[must_use]
pub fn wants_not_excluded(matchers: &[Matcher]) -> bool {
    matchers
        .iter()
        .any(|(l, op, v)| l.replace('_', ".") == "check.excluded" && op == "=" && v.is_empty())
}
