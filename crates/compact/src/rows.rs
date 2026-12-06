//! Raw OTLP JSON (newline-delimited documents, as Firehose and the merger write them) -> one row per
//! item, per signal, as `compact.py`'s SQL makes them (`_logs_sql`, `_traces_sql`, `_metrics_sql`,
//! `_profiles_sql`).

use std::sync::Arc;

use leasyd_ingest::json::{self, J};
use leasyd_schema::Signal;

use crate::duck::{
    R, ReadError, any_value, arr, attr_map, bool_col, int_col, json_text, obj, try_double, try_int, varchar,
};

/// Attributes: key -> text, in order.
pub type Map = Vec<(String, Option<String>)>;

const I32: (i128, i128) = (i32::MIN as i128, i32::MAX as i128);
const I64: (i128, i128) = (i64::MIN as i128, i64::MAX as i128);

/// A span event.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// Microseconds.
    pub ts: Option<i64>,
    /// Name.
    pub name: Option<String>,
    /// Attributes.
    pub attributes: Map,
}

/// A span link.
#[derive(Debug, Clone, PartialEq)]
pub struct Link {
    /// Its trace.
    pub trace_id: Option<String>,
    /// Its span.
    pub span_id: Option<String>,
    /// Trace state.
    pub trace_state: Option<String>,
    /// Attributes.
    pub attributes: Map,
}

/// A summary quantile.
#[derive(Debug, Clone, PartialEq)]
pub struct Quantile {
    /// Quantile.
    pub quantile: Option<f64>,
    /// Value.
    pub value: Option<f64>,
}

/// The columns particular to a signal.
#[derive(Debug, Clone, PartialEq)]
#[allow(missing_docs)]
pub enum Cols {
    Log {
        observed_ns: Option<i64>,
        severity_number: Option<i32>,
        severity_text: Option<String>,
        body: Option<String>,
        trace_id: Option<String>,
        span_id: Option<String>,
        scope_name: Option<String>,
        attributes: Map,
    },
    Span {
        end_ns: Option<i64>,
        name: Option<String>,
        kind: Option<i32>,
        status_code: i32,
        status_message: Option<String>,
        trace_id: Option<String>,
        span_id: Option<String>,
        parent_span_id: Option<String>,
        trace_state: Option<String>,
        scope_name: Option<String>,
        attributes: Map,
        events: Vec<Event>,
        links: Vec<Link>,
    },
    Metric(Box<Metric>),
    Profile {
        profile_type: String,
        value: Option<i64>,
        weight_ns: Option<i64>,
        frames: Vec<Option<String>>,
    },
}

/// A metric point's columns.
#[derive(Debug, Clone, PartialEq, Default)]
#[allow(missing_docs)]
pub struct Metric {
    pub start_ns: Option<i64>,
    pub metric_name: Option<String>,
    pub metric_type: &'static str,
    pub unit: Option<String>,
    pub description: Option<String>,
    pub temporality: Option<i32>,
    pub is_monotonic: Option<bool>,
    pub value: Option<f64>,
    pub count: Option<i64>,
    pub sum: Option<f64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub bucket_counts: Option<Vec<Option<i64>>>,
    pub explicit_bounds: Option<Vec<Option<f64>>>,
    pub exp_scale: Option<i32>,
    pub exp_zero_count: Option<i64>,
    pub exp_positive_offset: Option<i32>,
    pub exp_positive_bucket_counts: Option<Vec<Option<i64>>>,
    pub exp_negative_offset: Option<i32>,
    pub exp_negative_bucket_counts: Option<Vec<Option<i64>>>,
    pub quantiles: Option<Vec<Quantile>>,
    pub flags: Option<i32>,
    pub scope_name: Option<String>,
    pub attributes: Map,
}

/// One row.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// Nanoseconds (the item's time, else the arrival hour's start).
    pub ts_ns: i64,
    /// `service.name`, or `unknown` (shared by the resource's rows).
    pub service: Arc<str>,
    /// Resource attributes without `obs.*` (shared by the resource's rows).
    pub resource_attributes: Arc<Map>,
    /// The rest.
    pub cols: Cols,
}

impl Row {
    /// `ts`: microseconds (`make_timestamp(ns // 1000)`).
    #[must_use]
    pub fn ts_us(&self) -> i64 {
        self.ts_ns / 1000
    }
}

/// `nullif(TRY_CAST(v AS BIGINT), 0)` of a `VARCHAR` field.
fn ns(v: Option<&J>) -> Option<i64> {
    try_int(varchar(v).as_deref(), I64.0, I64.1)
        .filter(|n| *n != 0)
        .map(|n| n as i64)
}

/// `TRY_CAST(({json})->>'$' AS DOUBLE)`.
fn num(v: Option<&J>) -> Option<f64> {
    let text = match v? {
        J::Null => return None,
        J::Str(s) => s.clone(),
        other => json_text(Some(other))?,
    };
    try_double(Some(&text))
}

/// An enum given as a number or its name.
fn enum_col(v: Option<&J>, names: &[&str]) -> Option<i32> {
    let text = varchar(v)?;
    try_int(Some(&text), I32.0, I32.1)
        .map(|n| n as i32)
        .or_else(|| names.iter().position(|n| *n == text).map(|i| i as i32))
}

const SPAN_KINDS: [&str; 6] = [
    "SPAN_KIND_UNSPECIFIED",
    "SPAN_KIND_INTERNAL",
    "SPAN_KIND_SERVER",
    "SPAN_KIND_CLIENT",
    "SPAN_KIND_PRODUCER",
    "SPAN_KIND_CONSUMER",
];
const STATUS_CODES: [&str; 3] = ["STATUS_CODE_UNSET", "STATUS_CODE_OK", "STATUS_CODE_ERROR"];
const TEMPORALITIES: [&str; 3] = [
    "AGGREGATION_TEMPORALITY_UNSPECIFIED",
    "AGGREGATION_TEMPORALITY_DELTA",
    "AGGREGATION_TEMPORALITY_CUMULATIVE",
];

fn service_of(res: &Map) -> String {
    res.iter()
        .find(|(k, _)| k == "service.name")
        .and_then(|(_, v)| v.clone())
        .unwrap_or_else(|| "unknown".to_owned())
}

fn nonempty(s: Option<String>) -> Option<String> {
    s.filter(|s| !s.is_empty())
}

/// A resource's service and attributes, shared by its rows.
type Res = (Arc<str>, Arc<Map>);

/// Each document's resources, with their attributes (and the resource's list of scopes).
fn resources<'a>(doc: &'a J, top: &str) -> R<Vec<(Res, Option<&'a J>)>> {
    let mut out = Vec::new();
    for r in arr(doc.get(top), top)?.unwrap_or(&[]) {
        let Some(r) = obj(Some(r), top)? else { continue };
        let res = obj(r.get("resource"), "resource")?;
        let attrs = attr_map(res.and_then(|x| x.get("attributes")), true, "resource.attributes")?;
        let service: Arc<str> = Arc::from(service_of(&attrs).as_str());
        out.push(((service, Arc::new(attrs)), Some(r)));
    }
    Ok(out)
}

/// Each scope of a resource: (scope name, the scope).
fn scopes<'a>(r: &'a J, key: &str) -> R<Vec<(Option<String>, &'a J)>> {
    let mut out = Vec::new();
    for s in arr(r.get(key), key)?.unwrap_or(&[]) {
        let Some(s) = obj(Some(s), key)? else { continue };
        let scope = obj(s.get("scope"), "scope")?;
        out.push((varchar(scope.and_then(|x| x.get("name"))), s));
    }
    Ok(out)
}

fn items<'a>(v: Option<&'a J>, what: &str) -> R<Vec<&'a J>> {
    let mut out = Vec::new();
    for x in arr(v, what)?.unwrap_or(&[]) {
        if let Some(x) = obj(Some(x), what)? {
            out.push(x);
        } else {
            out.push(&J::Null);
        }
    }
    Ok(out)
}

/// Every row of one raw file's text. `fallback_ns`: the arrival hour's start.
pub fn rows(signal: Signal, text: &[u8], fallback_ns: i64) -> R<Vec<Row>> {
    let mut out = Vec::new();
    for line in text.split(|c| *c == b'\n') {
        rows_of_line(signal, line, fallback_ns, &mut out)?;
    }
    Ok(out)
}

/// The rows of one line (one document) of a raw file.
pub fn rows_of_line(signal: Signal, line: &[u8], fallback_ns: i64, out: &mut Vec<Row>) -> R<()> {
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(());
    }
    let doc = json::parse(line).map_err(|e| ReadError(format!("bad JSON: {}", e.0)))?;
    if !matches!(doc, J::Obj(_)) {
        return Err(ReadError("a line is not a JSON object".into()));
    }
    match signal {
        Signal::Logs => logs(&doc, fallback_ns, out),
        Signal::Spans => spans(&doc, fallback_ns, out),
        Signal::Metrics => metrics(&doc, fallback_ns, out),
        Signal::Profiles => profiles(&doc, fallback_ns, out),
    }
}

fn logs(doc: &J, fallback: i64, out: &mut Vec<Row>) -> R<()> {
    for (res, r) in resources(doc, "resourceLogs")? {
        let Some(r) = r else { continue };
        for (scope_name, s) in scopes(r, "scopeLogs")? {
            for lr in items(s.get("logRecords"), "logRecords")? {
                let observed = ns(lr.get("observedTimeUnixNano"));
                out.push(Row {
                    ts_ns: ns(lr.get("timeUnixNano")).or(observed).unwrap_or(fallback),
                    service: Arc::clone(&res.0),
                    resource_attributes: Arc::clone(&res.1),
                    cols: Cols::Log {
                        observed_ns: observed,
                        severity_number: int_col(lr.get("severityNumber"), I32.0, I32.1, "severityNumber")?
                            .map(|n| n as i32),
                        severity_text: varchar(lr.get("severityText")),
                        body: any_value(lr.get("body")),
                        trace_id: nonempty(varchar(lr.get("traceId"))),
                        span_id: nonempty(varchar(lr.get("spanId"))),
                        scope_name: scope_name.clone(),
                        attributes: attr_map(lr.get("attributes"), false, "attributes")?,
                    },
                });
            }
        }
    }
    Ok(())
}

fn spans(doc: &J, fallback: i64, out: &mut Vec<Row>) -> R<()> {
    for (res, r) in resources(doc, "resourceSpans")? {
        let Some(r) = r else { continue };
        for (scope_name, s) in scopes(r, "scopeSpans")? {
            for sp in items(s.get("spans"), "spans")? {
                let status = obj(sp.get("status"), "status")?;
                let mut events = Vec::new();
                for ev in items(sp.get("events"), "events")? {
                    events.push(Event {
                        ts: ns(ev.get("timeUnixNano")).map(|n| n / 1000),
                        name: varchar(ev.get("name")),
                        attributes: attr_map(ev.get("attributes"), false, "events.attributes")?,
                    });
                }
                let mut links = Vec::new();
                for lk in items(sp.get("links"), "links")? {
                    links.push(Link {
                        trace_id: varchar(lk.get("traceId")),
                        span_id: varchar(lk.get("spanId")),
                        trace_state: nonempty(varchar(lk.get("traceState"))),
                        attributes: attr_map(lk.get("attributes"), false, "links.attributes")?,
                    });
                }
                out.push(Row {
                    ts_ns: ns(sp.get("startTimeUnixNano")).unwrap_or(fallback),
                    service: Arc::clone(&res.0),
                    resource_attributes: Arc::clone(&res.1),
                    cols: Cols::Span {
                        end_ns: ns(sp.get("endTimeUnixNano")),
                        name: varchar(sp.get("name")),
                        kind: enum_col(sp.get("kind"), &SPAN_KINDS),
                        status_code: enum_col(status.and_then(|s| s.get("code")), &STATUS_CODES).unwrap_or(0),
                        status_message: nonempty(varchar(status.and_then(|s| s.get("message")))),
                        trace_id: nonempty(varchar(sp.get("traceId"))),
                        span_id: nonempty(varchar(sp.get("spanId"))),
                        parent_span_id: nonempty(varchar(sp.get("parentSpanId"))),
                        trace_state: nonempty(varchar(sp.get("traceState"))),
                        scope_name: scope_name.clone(),
                        attributes: attr_map(sp.get("attributes"), false, "attributes")?,
                        events,
                        links,
                    },
                });
            }
        }
    }
    Ok(())
}

fn counts(v: Option<&J>, what: &str) -> R<Vec<Option<i64>>> {
    Ok(arr(v, what)?
        .unwrap_or(&[])
        .iter()
        .map(|c| try_int(varchar(Some(c)).as_deref(), I64.0, I64.1).map(|n| n as i64))
        .collect())
}

fn metrics(doc: &J, fallback: i64, out: &mut Vec<Row>) -> R<()> {
    for (res, r) in resources(doc, "resourceMetrics")? {
        let Some(r) = r else { continue };
        for (scope_name, s) in scopes(r, "scopeMetrics")? {
            for m in items(s.get("metrics"), "metrics")? {
                let base = Metric {
                    metric_name: varchar(m.get("name")),
                    unit: varchar(m.get("unit")),
                    description: varchar(m.get("description")),
                    scope_name: scope_name.clone(),
                    ..Metric::default()
                };
                for (kind, ty) in [
                    ("gauge", "gauge"),
                    ("sum", "sum"),
                    ("histogram", "histogram"),
                    ("exponentialHistogram", "exponential_histogram"),
                    ("summary", "summary"),
                ] {
                    let Some(k) = obj(m.get(kind), kind)? else {
                        continue;
                    };
                    let temporality = if kind == "gauge" || kind == "summary" {
                        None
                    } else {
                        enum_col(k.get("aggregationTemporality"), &TEMPORALITIES)
                    };
                    let is_monotonic = if kind == "sum" {
                        bool_col(k.get("isMonotonic"))?
                    } else {
                        None
                    };
                    for p in items(k.get("dataPoints"), "dataPoints")? {
                        let mut row = Metric {
                            metric_type: ty,
                            temporality,
                            is_monotonic,
                            start_ns: ns(p.get("startTimeUnixNano")),
                            flags: try_int(varchar(p.get("flags")).as_deref(), I32.0, I32.1)
                                .map(|n| n as i32),
                            attributes: attr_map(p.get("attributes"), false, "attributes")?,
                            ..base.clone()
                        };
                        let stats = |row: &mut Metric| {
                            row.count =
                                try_int(varchar(p.get("count")).as_deref(), I64.0, I64.1).map(|n| n as i64);
                            row.sum = num(p.get("sum"));
                        };
                        match kind {
                            "gauge" | "sum" => {
                                row.value = num(p.get("asDouble"))
                                    .or_else(|| try_double(varchar(p.get("asInt")).as_deref()));
                            }
                            "histogram" => {
                                stats(&mut row);
                                row.min = num(p.get("min"));
                                row.max = num(p.get("max"));
                                row.bucket_counts = Some(counts(p.get("bucketCounts"), "bucketCounts")?);
                                row.explicit_bounds = Some(
                                    arr(p.get("explicitBounds"), "explicitBounds")?
                                        .unwrap_or(&[])
                                        .iter()
                                        .map(|b| num(Some(b)))
                                        .collect(),
                                );
                            }
                            "exponentialHistogram" => {
                                stats(&mut row);
                                row.min = num(p.get("min"));
                                row.max = num(p.get("max"));
                                row.exp_scale =
                                    int_col(p.get("scale"), I32.0, I32.1, "scale")?.map(|n| n as i32);
                                row.exp_zero_count =
                                    try_int(varchar(p.get("zeroCount")).as_deref(), I64.0, I64.1)
                                        .map(|n| n as i64);
                                let pos = obj(p.get("positive"), "positive")?;
                                let neg = obj(p.get("negative"), "negative")?;
                                row.exp_positive_offset =
                                    int_col(pos.and_then(|b| b.get("offset")), I32.0, I32.1, "offset")?
                                        .map(|n| n as i32);
                                row.exp_positive_bucket_counts =
                                    Some(counts(pos.and_then(|b| b.get("bucketCounts")), "bucketCounts")?);
                                row.exp_negative_offset =
                                    int_col(neg.and_then(|b| b.get("offset")), I32.0, I32.1, "offset")?
                                        .map(|n| n as i32);
                                row.exp_negative_bucket_counts =
                                    Some(counts(neg.and_then(|b| b.get("bucketCounts")), "bucketCounts")?);
                            }
                            _ => {
                                stats(&mut row);
                                let mut qs = Vec::new();
                                for q in items(p.get("quantileValues"), "quantileValues")? {
                                    qs.push(Quantile {
                                        quantile: num(q.get("quantile")),
                                        value: num(q.get("value")),
                                    });
                                }
                                row.quantiles = Some(qs);
                            }
                        }
                        out.push(Row {
                            ts_ns: ns(p.get("timeUnixNano")).unwrap_or(fallback),
                            service: Arc::clone(&res.0),
                            resource_attributes: Arc::clone(&res.1),
                            cols: Cols::Metric(Box::new(row)),
                        });
                    }
                }
            }
        }
    }
    Ok(())
}

fn profiles(doc: &J, fallback: i64, out: &mut Vec<Row>) -> R<()> {
    for (res, r) in resources(doc, "resourceProfileRows")? {
        let Some(r) = r else { continue };
        for pr in items(r.get("rows"), "rows")? {
            let value = int_col(pr.get("value"), I64.0, I64.1, "value")?.map(|n| n as i64);
            let frames: Vec<Option<String>> = arr(pr.get("frames"), "frames")?
                .unwrap_or(&[])
                .iter()
                .map(|f| varchar(Some(f)))
                .collect();
            if value.is_none_or(|v| v <= 0) || frames.is_empty() {
                continue;
            }
            out.push(Row {
                ts_ns: ns(pr.get("t")).unwrap_or(fallback),
                service: Arc::clone(&res.0),
                resource_attributes: Arc::clone(&res.1),
                cols: Cols::Profile {
                    profile_type: varchar(pr.get("type")).unwrap_or_else(|| "cpu".to_owned()),
                    value,
                    weight_ns: try_int(varchar(pr.get("weight_ns")).as_deref(), I64.0, I64.1)
                        .map(|n| n as i64),
                    frames,
                },
            });
        }
    }
    Ok(())
}
