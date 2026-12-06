//! `CloudWatch` metrics and logs from a customer's AWS account, through their Firehose's HTTP endpoint
//! destination (`services/ingest/cloudwatch.py`, `cloudwatch_logs.py`, `firehose_handler`).

use std::io::Read as _;
use std::sync::LazyLock;

use base64::Engine as _;
use regex::Regex;
use serde_json::{Value, json};

use crate::json::{self, J, Obj};
use crate::otlp::{self, HttpError, Signal};
use crate::{Accepted, Deps, header, headers};

const DEFAULT_SERVICE: &str = "aws-cloudwatch";
const MAX_LINES: usize = 200_000;
const MAX_EVENTS: usize = 100_000;
const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const MAX_JSON_ATTRS: usize = 50;
const MAX_ATTR_CHARS: usize = 2000;

fn re(p: &str) -> Regex {
    Regex::new(p).unwrap_or_else(|e| unreachable!("bad pattern {p}: {e}"))
}

/// A request the endpoint can't read (400).
#[derive(Debug)]
pub struct BadRequest(pub String);

fn bad<T>(m: impl Into<String>) -> Result<T, BadRequest> {
    Err(BadRequest(m.into()))
}

/// `{"requestId", "timestamp", "records": [{"data": base64}]}` -> (request id, each record's data).
fn firehose_records(body: &[u8]) -> Result<(String, Vec<Vec<u8>>), BadRequest> {
    let req = json::parse(body).map_err(|e| BadRequest(format!("bad JSON body: {}", e.0)))?;
    let Some(J::Arr(records)) = req.get("records") else {
        return bad("expected a Firehose request: {requestId, timestamp, records: [{data}]}");
    };
    let mut out = Vec::with_capacity(records.len());
    for rec in records {
        let data = match rec.get("data") {
            None => String::new(),
            Some(d) if !d.truthy() => String::new(),
            Some(J::Str(s)) => s.clone(),
            Some(_) => return bad("bad record data: argument should be a bytes-like object or ASCII string"),
        };
        // validate=True: only the alphabet, with correct padding.
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(data.as_bytes())
            .map_err(|e| BadRequest(format!("bad record data: {e}")))?;
        out.push(bytes);
    }
    let rid = req
        .get("requestId")
        .filter(|v| v.truthy())
        .map(J::py_str)
        .unwrap_or_default();
    Ok((rid, out))
}

// ------------------------------------------------------------------ metrics

fn snake(name: &str) -> String {
    static A: LazyLock<Regex> = LazyLock::new(|| re(r"([A-Z]+)([A-Z][a-z])"));
    static B: LazyLock<Regex> = LazyLock::new(|| re(r"([a-z0-9])([A-Z])"));
    static C: LazyLock<Regex> = LazyLock::new(|| re(r"[^a-z0-9]+"));
    let s = A.replace_all(name, "${1}_${2}");
    let s = B.replace_all(&s, "${1}_${2}");
    C.replace_all(&s.to_lowercase(), "_").trim_matches('_').to_owned()
}

fn metric_name(namespace: &str, name: &str) -> String {
    let mut parts: Vec<String> = namespace
        .split('/')
        .filter(|p| !p.is_empty())
        .map(snake)
        .collect();
    if parts.first().is_some_and(|p| p == "aws") {
        parts.remove(0);
    }
    let mut all = vec!["aws".to_owned()];
    all.extend(parts);
    all.push(snake(name));
    all.join(".")
}

fn unit(u: Option<&J>) -> &'static str {
    let Some(J::Str(u)) = u else { return "1" };
    match u.as_str() {
        "Seconds" => "s",
        "Microseconds" => "us",
        "Milliseconds" => "ms",
        "Bytes" => "By",
        "Kilobytes" => "kBy",
        "Megabytes" => "MBy",
        "Gigabytes" => "GBy",
        "Terabytes" => "TBy",
        "Bits" => "bit",
        "Kilobits" => "kbit",
        "Megabits" => "Mbit",
        "Gigabits" => "Gbit",
        "Terabits" => "Tbit",
        "Percent" => "%",
        "Bytes/Second" => "By/s",
        "Kilobytes/Second" => "kBy/s",
        "Megabytes/Second" => "MBy/s",
        "Gigabytes/Second" => "GBy/s",
        "Terabytes/Second" => "TBy/s",
        "Bits/Second" => "bit/s",
        "Kilobits/Second" => "kbit/s",
        "Megabits/Second" => "Mbit/s",
        "Gigabits/Second" => "Gbit/s",
        "Terabits/Second" => "Tbit/s",
        "Count/Second" => "1/s",
        _ => "1",
    }
}

fn attr(k: &str, v: &str) -> J {
    obj(vec![
        ("key", J::Str(k.into())),
        ("value", obj(vec![("stringValue", J::Str(v.into()))])),
    ])
}

fn obj(members: Vec<(&str, J)>) -> J {
    J::Obj(Obj(members.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()))
}

/// The metric stream's JSON lines in each record.
fn metric_lines(records: &[Vec<u8>]) -> Result<Vec<J>, BadRequest> {
    let mut out = Vec::new();
    for data in records {
        for line in split_lines(data) {
            let line = line.trim_ascii();
            if line.is_empty() {
                continue;
            }
            let Ok(obj) = json::parse(line) else {
                return bad("records must be CloudWatch metric stream JSON lines (output format json)");
            };
            if matches!(obj, J::Obj(_)) {
                out.push(obj);
            }
            if out.len() > MAX_LINES {
                return bad("too many metrics in one request");
            }
        }
    }
    Ok(out)
}

/// `bytes.splitlines()`: on `\n`, `\r` and `\r\n`.
fn split_lines(b: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\n' || b[i] == b'\r' {
            out.push(&b[start..i]);
            if b[i] == b'\r' && b.get(i + 1) == Some(&b'\n') {
                i += 1;
            }
            start = i + 1;
        }
        i += 1;
    }
    if start < b.len() {
        out.push(&b[start..]);
    }
    out
}

fn float_or_zero(v: Option<&J>) -> Option<f64> {
    match v.filter(|v| v.truthy()) {
        None => Some(0.0),
        Some(v) => json::py_float(v),
    }
}

/// Python's `round(x)`: half to even.
#[allow(clippy::cast_possible_truncation, reason = "a count")]
fn py_round(x: f64) -> Option<i128> {
    x.is_finite().then(|| x.round_ties_even() as i128)
}

/// `CloudWatch` metric stream lines -> an OTLP JSON metrics document.
#[must_use]
pub fn metrics_to_otlp(lines: &[J]) -> J {
    type Key = (String, String, String, String);
    let mut resources: Vec<(Key, Vec<(String, J)>)> = Vec::new();
    for m in lines {
        let (Some(J::Str(ns)), Some(J::Str(name)), Some(value @ J::Obj(_))) =
            (m.get("namespace"), m.get("metric_name"), m.get("value"))
        else {
            continue;
        };
        let Some(t) = m.get("timestamp").and_then(json::py_int) else {
            continue;
        };
        let t = t.saturating_mul(1_000_000);
        let (Some(count), Some(total), Some(lo), Some(hi)) = (
            float_or_zero(value.get("count")),
            float_or_zero(value.get("sum")),
            float_or_zero(value.get("min")),
            float_or_zero(value.get("max")),
        ) else {
            continue;
        };
        let Some(rounded) = py_round(count) else { continue };
        let empty = Obj::default();
        let dims = match m.get("dimensions") {
            Some(J::Obj(d)) => d,
            _ => &empty,
        };
        let service = dims
            .get("FunctionName")
            .filter(|v| v.truthy())
            .map_or_else(|| DEFAULT_SERVICE.to_owned(), J::py_str);
        let s = |k: &str| m.get(k).filter(|v| v.truthy()).map(J::py_str).unwrap_or_default();
        let key = (s("account_id"), s("region"), service, ns.clone());
        let idx = if let Some(i) = resources.iter().position(|(k, _)| *k == key) {
            i
        } else {
            resources.push((key, Vec::new()));
            resources.len() - 1
        };
        let metrics = &mut resources[idx].1;
        let otel = metric_name(ns, name);
        let mi = if let Some(i) = metrics.iter().position(|(n, _)| *n == otel) {
            i
        } else {
            metrics.push((
                otel.clone(),
                obj(vec![
                    ("name", J::Str(otel.clone())),
                    ("unit", J::Str(unit(m.get("unit")).into())),
                    ("description", J::Str(format!("CloudWatch {ns} {name}"))),
                    (
                        "histogram",
                        obj(vec![
                            ("aggregationTemporality", J::Int("1".into())),
                            ("dataPoints", J::Arr(vec![])),
                        ]),
                    ),
                ]),
            ));
            metrics.len() - 1
        };
        let mut sorted: Vec<&(String, J)> = dims.0.iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        let mut attrs = vec![attr("aws.namespace", ns), attr("aws.metric_name", name)];
        attrs.extend(sorted.iter().map(|(k, v)| attr(k, &v.py_str())));
        let point = obj(vec![
            ("startTimeUnixNano", J::Str((t - 60_000_000_000).to_string())),
            ("timeUnixNano", J::Str(t.to_string())),
            ("attributes", J::Arr(attrs)),
            ("count", J::Str(rounded.to_string())),
            ("sum", J::Float(total)),
            ("min", J::Float(lo)),
            ("max", J::Float(hi)),
            ("explicitBounds", J::Arr(vec![])),
            ("bucketCounts", J::Arr(vec![J::Str(rounded.to_string())])),
        ]);
        if let Some(J::Arr(points)) = metrics[mi]
            .1
            .as_obj_mut()
            .and_then(|o| o.get_mut("histogram"))
            .and_then(J::as_obj_mut)
            .and_then(|h| h.get_mut("dataPoints"))
        {
            points.push(point);
        }
    }
    resources.sort_by(|a, b| a.0.cmp(&b.0));
    let mut out = Vec::new();
    for ((account, region, service, ns), metrics) in resources {
        let mut attrs = vec![attr("service.name", &service), attr("cloud.provider", "aws")];
        if !account.is_empty() {
            attrs.push(attr("cloud.account.id", &account));
        }
        if !region.is_empty() {
            attrs.push(attr("cloud.region", &region));
        }
        if ns == "AWS/Lambda" && service != DEFAULT_SERVICE {
            attrs.push(attr("cloud.platform", "aws_lambda"));
            attrs.push(attr("faas.name", &service));
        }
        out.push(obj(vec![
            ("resource", obj(vec![("attributes", J::Arr(attrs))])),
            (
                "scopeMetrics",
                J::Arr(vec![obj(vec![
                    ("scope", obj(vec![("name", J::Str("leasyd.cloudwatch".into()))])),
                    ("metrics", J::Arr(metrics.into_iter().map(|(_, m)| m).collect())),
                ])]),
            ),
        ]));
    }
    obj(vec![("resourceMetrics", J::Arr(out))])
}

// ------------------------------------------------------------------ logs

const LEVEL_WORD: &str = "(TRACE|DEBUG|INFO|NOTICE|WARN|WARNING|ERROR|ERR|CRITICAL|FATAL|PANIC)";

fn severity_of(word: &str) -> Option<i64> {
    Some(match word {
        "TRACE" => 1,
        "DEBUG" => 5,
        "INFO" => 9,
        "NOTICE" => 10,
        "WARN" | "WARNING" => 13,
        "ERROR" | "ERR" => 17,
        "CRITICAL" | "FATAL" | "PANIC" => 21,
        _ => return None,
    })
}

fn severity_text(n: i64) -> &'static str {
    match n {
        1 => "TRACE",
        5 => "DEBUG",
        9 | 10 => "INFO",
        13 => "WARN",
        17 => "ERROR",
        21 => "FATAL",
        _ => "",
    }
}

static XRAY: LazyLock<Regex> = LazyLock::new(|| re(r"\b1-([0-9a-f]{8})-([0-9a-f]{24})\b"));

/// Python's `re.match(r"^...$", s)`: `$` also matches before a final newline.
fn full(rx: &str) -> Regex {
    re(&format!("^(?:{rx})\n?\\z"))
}

/// One record's data -> its subscription messages (gzipped or plain; several may share a record).
fn messages(data: &[u8]) -> Result<Vec<J>, BadRequest> {
    let mut buf;
    let mut data = data;
    if data.starts_with(b"\x1f\x8b") {
        buf = Vec::new();
        flate2::read::MultiGzDecoder::new(data)
            .take((MAX_MESSAGE_BYTES + 1) as u64)
            .read_to_end(&mut buf)
            .map_err(|e| BadRequest(format!("bad gzip record: {e}")))?;
        data = &buf;
    }
    if data.len() > MAX_MESSAGE_BYTES {
        return bad("a record is too large once decompressed");
    }
    let text = String::from_utf8_lossy(data);
    let mut pos = 0;
    let mut out = Vec::new();
    loop {
        while let Some(c) = text[pos..].chars().next().filter(|c| py_space(*c)) {
            pos += c.len_utf8();
        }
        if pos >= text.len() {
            return Ok(out);
        }
        let Ok((obj, end)) = json::parse_at(&text, pos) else {
            return bad("records must be CloudWatch Logs subscription messages (from a subscription filter)");
        };
        pos = end;
        if matches!(obj, J::Obj(_)) {
            out.push(obj);
        }
    }
}

/// Python's `str.isspace()`.
fn py_space(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

fn py_strip(s: &str) -> &str {
    s.trim_matches(py_space)
}

fn log_messages(records: &[Vec<u8>]) -> Result<Vec<J>, BadRequest> {
    let mut out = Vec::new();
    let mut events = 0;
    for data in records {
        for msg in messages(data)? {
            let Some(J::Arr(evs)) = msg.get("logEvents") else {
                continue;
            };
            if msg.get("messageType").and_then(J::as_str) != Some("DATA_MESSAGE") {
                continue;
            }
            events += evs.len();
            if events > MAX_EVENTS {
                return bad("too many log events in one request");
            }
            out.push(msg);
        }
    }
    Ok(out)
}

/// (service, extra attributes) from a log group and stream.
fn service_of(group: &str, stream: &str) -> (String, Vec<(String, String)>) {
    static ECS: LazyLock<Regex> = LazyLock::new(|| full(r"([^/]+)/([^/]+)/([0-9a-f]{32}|[0-9a-f-]{36})"));
    static RDS: LazyLock<Regex> = LazyLock::new(|| full(r"/aws/rds/(?:instance|cluster)/([^/]+)/([^/]+)"));
    static APIGW: LazyLock<Regex> = LazyLock::new(|| full(r"API-Gateway-Execution-Logs_([^/]+)/(.+)"));
    let p = |a: &str, b: &str| (a.to_owned(), b.to_owned());
    if let Some(fn_name) = group.strip_prefix("/aws/lambda/").filter(|f| !f.is_empty()) {
        return (
            fn_name.to_owned(),
            vec![p("cloud.platform", "aws_lambda"), p("faas.name", fn_name)],
        );
    }
    if let Some(m) = ECS.captures(stream) {
        return (
            m[2].to_owned(),
            vec![
                p("cloud.platform", "aws_ecs"),
                p("container.name", &m[2]),
                p("aws.ecs.task.id", &m[3]),
            ],
        );
    }
    if let Some(m) = RDS.captures(group) {
        return (
            m[1].to_owned(),
            vec![p("cloud.platform", "aws_rds"), p("db.log.type", &m[2])],
        );
    }
    if let Some(m) = APIGW.captures(group) {
        return (
            format!("apigateway-{}", &m[1]),
            vec![
                p("cloud.platform", "aws_api_gateway"),
                p("aws.apigateway.stage", &m[2]),
            ],
        );
    }
    let s = group.trim_start_matches('/');
    (
        if s.is_empty() {
            "aws-cloudwatch-logs".into()
        } else {
            s.to_owned()
        },
        vec![],
    )
}

fn take_chars(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

fn value(v: &J) -> J {
    match v {
        J::Bool(b) => obj(vec![("boolValue", J::Bool(*b))]),
        J::Int(i) => obj(vec![("intValue", J::Str(i.clone()))]),
        J::Float(f) => obj(vec![("doubleValue", J::Float(*f))]),
        J::Str(s) => obj(vec![("stringValue", J::Str(take_chars(s, MAX_ATTR_CHARS)))]),
        other => obj(vec![(
            "stringValue",
            J::Str(take_chars(&other.dumps(), MAX_ATTR_CHARS)),
        )]),
    }
}

fn empty_or_none(v: &J) -> bool {
    matches!(v, J::Null) || matches!(v, J::Str(s) if s.is_empty())
}

fn attrs_list(d: &Obj) -> Vec<J> {
    d.0.iter()
        .filter(|(_, v)| !empty_or_none(v))
        .map(|(k, v)| obj(vec![("key", J::Str(k.clone())), ("value", value(v))]))
        .collect()
}

/// Python's `_num`: a float, as an int when whole.
fn num(v: Option<&J>) -> Option<J> {
    let f = json::py_float(v?)?;
    if f.is_finite() && f.fract() == 0.0 {
        #[allow(clippy::cast_possible_truncation, reason = "a whole number")]
        Some(J::Int(format!("{}", f as i128)))
    } else {
        Some(J::Float(f))
    }
}

fn severity(v: &J) -> i64 {
    let t = if v.truthy() { v.py_str() } else { String::new() };
    let t = py_strip(&t).to_uppercase();
    if let Some(n) = severity_of(&t) {
        return n;
    }
    match num(Some(&J::Str(t))) {
        Some(J::Int(n)) => n
            .parse::<i64>()
            .ok()
            .filter(|n| (1..=24).contains(n))
            .unwrap_or(0),
        _ => 0,
    }
}

fn text_severity(msg: &str) -> i64 {
    static RXS: LazyLock<[Regex; 4]> = LazyLock::new(|| {
        [
            re(&format!(r"(?i)^\s*\[{LEVEL_WORD}\]")),
            re(&format!(r"(?i)^\S+\t[0-9a-f-]{{36}}\t{LEVEL_WORD}\t")),
            re(&format!(r"^\s*(?:\S+\s+){{0,2}}?{LEVEL_WORD}\b[:\s]")),
            re(&format!(r#"(?i)\blevel="?{LEVEL_WORD}\b"#)),
        ]
    });
    let head = take_chars(msg, 300);
    for rx in RXS.iter() {
        if let Some(m) = rx.captures(&head) {
            return severity_of(&m[1].to_uppercase()).unwrap_or(0);
        }
    }
    0
}

fn trace(v: &J) -> String {
    static HEX32: LazyLock<Regex> = LazyLock::new(|| full("[0-9a-f]{32}"));
    let s = if v.truthy() { v.py_str() } else { String::new() };
    let s = py_strip(&s).to_lowercase();
    if HEX32.is_match(&s) {
        return s;
    }
    XRAY.captures(&s)
        .map(|m| format!("{}{}", &m[1], &m[2]))
        .unwrap_or_default()
}

fn or_chain(o: &Obj, keys: &[&str]) -> J {
    let mut last = J::Null;
    for k in keys {
        let v = o.get(k).cloned().unwrap_or(J::Null);
        if v.truthy() {
            return v;
        }
        last = v;
    }
    last
}

fn lambda_report(msg: &str, attrs: &mut Obj) {
    static START: LazyLock<Regex> = LazyLock::new(|| re(r"^(START|END|REPORT) RequestId: ([0-9a-f-]{36})"));
    const FIELDS: [(&str, &str); 5] = [
        ("Duration", "aws.lambda.duration_ms"),
        ("Billed Duration", "aws.lambda.billed_duration_ms"),
        ("Memory Size", "aws.lambda.memory_size_mb"),
        ("Max Memory Used", "aws.lambda.max_memory_used_mb"),
        ("Init Duration", "aws.lambda.init_duration_ms"),
    ];
    static FIELD_RX: LazyLock<Vec<Regex>> = LazyLock::new(|| {
        FIELDS
            .iter()
            .map(|(l, _)| re(&format!(r"\t{l}: ([0-9.]+)")))
            .collect()
    });
    let Some(m) = START.captures(msg) else { return };
    attrs.set("faas.invocation_id", J::Str(m[2].to_owned()));
    attrs.set("aws.lambda.platform", J::Str(m[1].to_lowercase()));
    if &m[1] == "REPORT" {
        for ((_, key), rx) in FIELDS.iter().zip(FIELD_RX.iter()) {
            if let Some(f) = rx.captures(msg)
                && let Some(n) = num(Some(&J::Str(f[1].to_owned())))
            {
                attrs.set(key, n);
            }
        }
        let cold = attrs.has("aws.lambda.init_duration_ms");
        attrs.set("faas.coldstart", J::Bool(cold));
    }
}

/// A JSON message -> (body, severity, trace id, span id); other fields become attributes.
fn structured(o: &Obj, attrs: &mut Obj) -> (String, i64, String, String) {
    static HEX16: LazyLock<Regex> = LazyLock::new(|| full("[0-9a-f]{16}"));
    const PLATFORM: [(&str, &str); 5] = [
        ("durationMs", "aws.lambda.duration_ms"),
        ("billedDurationMs", "aws.lambda.billed_duration_ms"),
        ("memorySizeMB", "aws.lambda.memory_size_mb"),
        ("maxMemoryUsedMB", "aws.lambda.max_memory_used_mb"),
        ("initDurationMs", "aws.lambda.init_duration_ms"),
    ];
    let mut body: J = match o.get("message") {
        Some(v) => v.clone(),
        None => o.get("msg").cloned().unwrap_or(J::Null),
    };
    let sev = severity(&or_chain(o, &["level", "severity", "levelname", "log.level"]));
    let tr = trace(&or_chain(
        o,
        &[
            "trace_id",
            "traceId",
            "traceid",
            "xray_trace_id",
            "AWS-XRAY-TRACE-ID",
        ],
    ));
    let span_v = or_chain(o, &["span_id", "spanId"]);
    let span = if span_v.truthy() {
        span_v.py_str().to_lowercase()
    } else {
        String::new()
    };
    let typ = o.get("type");
    let record = o.get("record").and_then(J::as_obj);
    if typ.and_then(J::as_str) == Some("platform.report")
        && let Some(rec) = record
    {
        let empty = Obj::default();
        let metrics = match rec.get("metrics") {
            Some(J::Obj(m)) => m,
            _ => &empty,
        };
        attrs.set(
            "faas.invocation_id",
            rec.get("requestId").cloned().unwrap_or(J::Null),
        );
        attrs.set("aws.lambda.platform", J::Str("report".into()));
        for (k, key) in PLATFORM {
            if let Some(n) = num(metrics.get(k)) {
                attrs.set(key, n);
            }
        }
        let cold = attrs.has("aws.lambda.init_duration_ms");
        attrs.set("faas.coldstart", J::Bool(cold));
        if !body.truthy() {
            let rid = rec.get("requestId").map_or_else(|| "None".to_owned(), J::py_str);
            body = J::Str(format!("REPORT RequestId: {rid}"));
        }
    } else if let Some(J::Str(t)) = typ.filter(|t| t.truthy())
        && let Some(rest) = t.strip_prefix("platform.")
        && let Some(rec) = record
    {
        attrs.set(
            "faas.invocation_id",
            rec.get("requestId").cloned().unwrap_or(J::Null),
        );
        attrs.set("aws.lambda.platform", J::Str(rest.to_owned()));
        if !body.truthy() {
            body = J::Str(t.clone());
        }
    }
    const SKIP: [&str; 15] = [
        "message",
        "msg",
        "level",
        "severity",
        "levelname",
        "log.level",
        "trace_id",
        "traceId",
        "traceid",
        "span_id",
        "spanId",
        "timestamp",
        "time",
        "record",
        "type",
    ];
    for (k, v) in o.0.iter().take(MAX_JSON_ATTRS) {
        if !SKIP.contains(&k.as_str()) && !empty_or_none(v) {
            let key = if k == "requestId" {
                "faas.invocation_id".to_owned()
            } else {
                take_chars(k, 100)
            };
            if !attrs.has(&key) {
                attrs.set(&key, v.clone());
            }
        }
    }
    let body = match body {
        J::Null => J::Obj(o.clone()).dumps(),
        J::Str(s) => s,
        other => other.dumps_spaced(),
    };
    let span = if HEX16.is_match(&span) {
        span
    } else {
        String::new()
    };
    (body, sev, tr, span)
}

/// One subscription logEvent -> an OTLP JSON log record (None without a usable timestamp).
fn to_record(ev: &J) -> Option<J> {
    let t = ev
        .get("timestamp")
        .and_then(json::py_int)?
        .saturating_mul(1_000_000);
    let msg_v = ev.get("message").filter(|m| m.truthy());
    let msg = msg_v.map(J::py_str).unwrap_or_default();
    let msg = msg.trim_end_matches(['\r', '\n']).to_owned();
    let mut attrs = Obj(vec![(
        "aws.log.event.id".into(),
        ev.get("id").cloned().unwrap_or(J::Null),
    )]);
    let (mut sev, mut tr, mut span, mut body) = (0, String::new(), String::new(), msg.clone());
    let mut is_structured = false;
    let s = msg.trim_start_matches(py_space);
    if s.starts_with('{')
        && s.ends_with('}')
        && let Ok(J::Obj(o)) = json::parse(s.as_bytes())
    {
        (body, sev, tr, span) = structured(&o, &mut attrs);
        is_structured = true;
    }
    if !is_structured {
        lambda_report(&msg, &mut attrs);
        sev = if attrs.has("aws.lambda.platform") {
            9
        } else {
            text_severity(&msg)
        };
        tr = if XRAY.is_match(&msg) {
            trace(&J::Str(msg.clone()))
        } else {
            String::new()
        };
    }
    let mut rec = Obj(vec![
        ("timeUnixNano".into(), J::Str(t.to_string())),
        ("body".into(), obj(vec![("stringValue", J::Str(body))])),
        ("attributes".into(), J::Arr(attrs_list(&attrs))),
    ]);
    if sev != 0 {
        rec.set("severityNumber", J::Int(sev.to_string()));
        rec.set("severityText", J::Str(severity_text(sev).into()));
    }
    if !tr.is_empty() {
        rec.set("traceId", J::Str(tr));
        if !span.is_empty() {
            rec.set("spanId", J::Str(span));
        }
    }
    Some(J::Obj(rec))
}

/// Subscription `DATA_MESSAGEs` -> an OTLP JSON logs document, one resource per (account, group,
/// service).
#[must_use]
pub fn logs_to_otlp(messages: &[J], region: &str) -> J {
    type Key = (String, String, String, Vec<(String, String)>);
    let mut resources: Vec<(Key, J, Vec<J>)> = Vec::new();
    for m in messages {
        let s = |k: &str| m.get(k).filter(|v| v.truthy()).map(J::py_str).unwrap_or_default();
        let (group, stream) = (s("logGroup"), s("logStream"));
        let (service, mut extra) = service_of(&group, &stream);
        let extra_attrs = extra.clone();
        extra.sort();
        let key = (s("owner"), group.clone(), service.clone(), extra);
        let idx = if let Some(i) = resources.iter().position(|(k, _, _)| *k == key) {
            i
        } else {
            let mut a = Obj::default();
            a.set("service.name", J::Str(service.clone()));
            a.set("cloud.provider", J::Str("aws".into()));
            a.set("cloud.account.id", J::Str(key.0.clone()));
            a.set("cloud.region", J::Str(region.to_owned()));
            a.set("aws.log.group.names", J::Str(group.clone()));
            for (k, v) in extra_attrs {
                a.set(&k, J::Str(v));
            }
            let res = obj(vec![(
                "resource",
                obj(vec![("attributes", J::Arr(attrs_list(&a)))]),
            )]);
            resources.push((key, res, Vec::new()));
            resources.len() - 1
        };
        for ev in m.list("logEvents") {
            let rec = if matches!(ev, J::Obj(_)) {
                to_record(ev)
            } else {
                None
            };
            if let Some(mut rec) = rec {
                if let Some(J::Arr(a)) = rec.as_obj_mut().and_then(|r| r.get_mut("attributes")) {
                    a.push(obj(vec![
                        ("key", J::Str("aws.log.stream.names".into())),
                        ("value", obj(vec![("stringValue", J::Str(stream.clone()))])),
                    ]));
                }
                resources[idx].2.push(rec);
            }
        }
    }
    let out = resources
        .into_iter()
        .filter(|(_, _, recs)| !recs.is_empty())
        .map(|(_, mut res, recs)| {
            if let Some(o) = res.as_obj_mut() {
                o.set(
                    "scopeLogs",
                    J::Arr(vec![obj(vec![
                        (
                            "scope",
                            obj(vec![("name", J::Str("leasyd.cloudwatch-logs".into()))]),
                        ),
                        ("logRecords", J::Arr(recs)),
                    ])]),
                );
            }
            res
        })
        .collect();
    obj(vec![("resourceLogs", J::Arr(out))])
}

fn common_attributes(hs: &[(String, String)]) -> Vec<(String, String)> {
    let text = header(hs, "x-amz-firehose-common-attributes")
        .filter(|t| !t.is_empty())
        .unwrap_or("{}");
    let Ok(J::Obj(o)) = json::parse(text.as_bytes()) else {
        return vec![];
    };
    match o.get("commonAttributes") {
        Some(J::Obj(a)) => a.0.iter().map(|(k, v)| (k.clone(), v.py_str())).collect(),
        _ => vec![],
    }
}

/// `POST /v1/aws/cloudwatch-metrics` | `/v1/aws/cloudwatch-logs`: answers as Firehose expects
/// (`{requestId, timestamp[, errorMessage]}`).
pub async fn firehose_handler(event: &Value, tenant: &str, path: &str, deps: &mut Deps<'_>) -> Value {
    let hs = headers(event);
    let mut request_id = header(&hs, "x-amz-firehose-request-id")
        .unwrap_or_default()
        .to_owned();
    let (signal, source) = if path == "cloudwatch-logs" {
        (Signal::Logs, "cloudwatch-logs")
    } else {
        (Signal::Metrics, "cloudwatch")
    };
    let now = deps.now;
    let answer = |status: u16, error: Option<&str>, rid: &str| {
        #[allow(clippy::cast_possible_truncation, reason = "epoch milliseconds")]
        let mut body = Obj(vec![
            ("requestId".into(), J::Str(rid.to_owned())),
            ("timestamp".into(), J::Int(((now * 1000.0) as i64).to_string())),
        ]);
        if let Some(e) = error {
            body.set("errorMessage", J::Str(e.to_owned()));
            println!("{}", json!({"status": status, "error": e, "source": source}));
        }
        json!({"statusCode": status, "headers": {"Content-Type": "application/json"}, "body": J::Obj(body).dumps_spaced()})
    };
    if let Some(closed) = deps.meter.closed(tenant, now).await {
        return answer(403, Some(&closed), &request_id);
    }
    if deps.meter.over_cap(tenant, now).await.is_some() {
        return answer(
            429,
            Some("daily data limit reached; accepted again from 00:00 UTC"),
            &request_id,
        );
    }
    let body = match crate::body(event, &hs) {
        Ok(b) => b,
        Err(e) => return answer(e.status, Some(&e.message), &request_id),
    };
    let (rid, records) = match firehose_records(&body) {
        Ok(r) => r,
        Err(BadRequest(m)) => return answer(400, Some(&m), &request_id),
    };
    let (mut doc, lines, rejected) = if signal == Signal::Logs {
        let msgs = match log_messages(&records) {
            Ok(m) => m,
            Err(BadRequest(m)) => return answer(400, Some(&m), &request_id),
        };
        let region = common_attributes(&hs)
            .into_iter()
            .find(|(k, _)| k == "cloud.region")
            .map(|(_, v)| v)
            .unwrap_or_default();
        let mut doc = logs_to_otlp(&msgs, &region);
        let (rejected, _) = otlp::reject_out_of_range(
            Signal::Logs,
            &mut doc,
            now,
            deps.config.retention_days,
            deps.config.max_future_s,
        );
        (doc, msgs.len(), rejected)
    } else {
        let lines = match metric_lines(&records) {
            Ok(l) => l,
            Err(BadRequest(m)) => return answer(400, Some(&m), &request_id),
        };
        (metrics_to_otlp(&lines), lines.len(), 0)
    };
    if request_id.is_empty() {
        request_id = rid;
    }
    let top = signal.keys().0;
    let out = if doc.get(top).is_some_and(J::truthy) {
        match crate::accept(tenant, signal, &mut doc, rejected, deps).await {
            Ok(a) => Some(a),
            Err(HttpError { status, message }) => return answer(status, Some(&message), &request_id),
        }
    } else {
        None
    };
    let mut line = json!({"tenant": tenant, "signal": signal.name(), "source": source, "lines": lines});
    match out {
        Some(a) => {
            let Accepted {
                records,
                bytes,
                sent_bytes,
                items,
                dropped,
            } = a;
            for (k, v) in [
                ("records", json!(records)),
                ("bytes", json!(bytes)),
                ("sent_bytes", json!(sent_bytes)),
                ("items", json!(items)),
                ("dropped", json!(dropped)),
            ] {
                line[k] = v;
            }
        }
        None => line["records"] = json!(0),
    }
    if rejected > 0 {
        line["rejected"] = json!(rejected);
    }
    println!("{line}");
    answer(200, None, &request_id)
}
