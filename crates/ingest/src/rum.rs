//! Web monitoring (`services/ingest/rum.py`): `POST /v1/rum` from the browser script, with a public
//! browser key naming the tenant and its allowed origins. Events become OTLP log records.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use regex::Regex;
use serde_json::{Value, json};
use sha2::Digest as _;

use crate::json::{self, J, Obj};
use crate::meter::BrowserKey;
use crate::otlp::Signal;
use crate::{Deps, header, headers, otlp};

const MAX_BODY: usize = 64 * 1024;
const MAX_EVENTS: usize = 200;
const KEY_TTL_S: f64 = 60.0;
const TYPES: [&str; 4] = ["page_view", "web_vital", "js_error", "api_call"];
const VITALS: [&str; 5] = ["LCP", "CLS", "INP", "FCP", "TTFB"];

fn re(p: &str) -> Regex {
    Regex::new(p).unwrap_or_else(|e| unreachable!("bad pattern {p}: {e}"))
}

/// Python's `re.match(r"^...$", s)` (`$` also before a final newline).
fn full(rx: &str) -> Regex {
    re(&format!("^(?:{rx})\n?\\z"))
}

static KEYS: LazyLock<Mutex<HashMap<String, (f64, Option<BrowserKey>)>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn cors(status: u16, origin: &str, error: Option<&str>, preflight: bool) -> Value {
    let mut h = json!({"Content-Type": "application/json", "Vary": "Origin"});
    if !origin.is_empty() {
        h["Access-Control-Allow-Origin"] = json!(origin);
    }
    if preflight {
        h["Access-Control-Allow-Methods"] = json!("POST");
        h["Access-Control-Allow-Headers"] = json!("Content-Type");
        h["Access-Control-Max-Age"] = json!("86400");
        return json!({"statusCode": status, "headers": h, "body": ""});
    }
    let body = match error {
        None => "{}".to_owned(),
        Some(e) => J::Obj(Obj(vec![("message".into(), J::Str(e.to_owned()))])).dumps_spaced(),
    };
    json!({"statusCode": status, "headers": h, "body": body})
}

fn origin_of(hs: &[(String, String)]) -> String {
    static REF: LazyLock<Regex> = LazyLock::new(|| re(r"^(https?://[^/]+)"));
    let o = header(hs, "origin").unwrap_or_default().trim().to_lowercase();
    let o = o.trim_end_matches('/');
    if !o.is_empty() && o != "null" {
        return o.to_owned();
    }
    let r = header(hs, "referer").unwrap_or_default().trim().to_lowercase();
    REF.captures(&r).map(|m| m[1].to_owned()).unwrap_or_default()
}

fn tenant_ok(t: &str) -> bool {
    static T: LazyLock<Regex> = LazyLock::new(|| full("[a-z0-9][a-z0-9-]{1,38}[a-z0-9]"));
    T.is_match(t)
}

async fn key_item(key: &str, deps: &Deps<'_>) -> Result<Option<BrowserKey>, String> {
    static K: LazyLock<Regex> = LazyLock::new(|| full("pub_[A-Za-z0-9]{20,64}"));
    if !K.is_match(key) {
        return Ok(None);
    }
    let now = deps.now;
    if let Some((exp, item)) = KEYS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(key)
        && *exp > now
    {
        return Ok(item.clone());
    }
    let Some(table) = &deps.meter.table else {
        return Ok(None);
    };
    let sha = crate::pb::hex(&sha2::Sha256::digest(key.as_bytes()));
    let item = table.browser_key(&sha).await?.unwrap_or_default();
    let ok = item.scope == "browser" && item.status == "active" && tenant_ok(&item.tenant);
    let mut keys = KEYS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if keys.len() > 1000 {
        keys.clear();
    }
    let item = ok.then_some(item);
    keys.insert(key.to_owned(), (now + KEY_TTL_S, item.clone()));
    Ok(item)
}

/// Answers `POST /v1/rum` (and its CORS preflight).
pub async fn handle(event: &Value, deps: &mut Deps<'_>) -> Value {
    let hs = headers(event);
    let origin = origin_of(&hs);
    if event["httpMethod"] == "OPTIONS" {
        return cors(204, &origin, None, true);
    }
    let raw = match crate::body(event, &hs) {
        Ok(b) => b,
        Err(e) => return cors(e.status, &origin, Some(&e.message), false),
    };
    if raw.len() > MAX_BODY {
        return cors(
            413,
            &origin,
            Some(&format!("at most {} KB per request", MAX_BODY / 1024)),
            false,
        );
    }
    let parsed = if raw.is_empty() {
        json::parse(b"{}")
    } else {
        json::parse(&raw)
    };
    let Ok(body) = parsed else {
        return cors(400, &origin, Some("body: JSON"), false);
    };
    if !matches!(body, J::Obj(_)) {
        return cors(400, &origin, Some("body: a JSON object"), false);
    }
    let qs_k = event["queryStringParameters"]["k"]
        .as_str()
        .filter(|k| !k.is_empty());
    let key = match qs_k {
        Some(k) => k.to_owned(),
        None => body
            .get("k")
            .filter(|k| k.truthy())
            .map(J::py_str)
            .unwrap_or_default(),
    };
    let item = match key_item(&key, deps).await {
        Ok(i) => i,
        Err(e) => {
            return cors(
                500,
                &origin,
                Some(&format!("the browser key couldn't be checked: {e}")),
                false,
            );
        }
    };
    let Some(item) = item else {
        return cors(401, &origin, Some("unknown or revoked browser key"), false);
    };
    if origin.is_empty() || !item.origins.contains(&origin) {
        let o: String = origin.chars().take(100).collect();
        println!(
            "{}",
            json!({"rum_refused": "origin", "tenant": item.tenant, "origin": o})
        );
        return cors(
            403,
            &origin,
            Some("this page's origin isn't allowed for the browser key (Settings > Browser keys)"),
            false,
        );
    }
    let tenant = item.tenant.clone();
    let now = deps.now;
    if deps.meter.closed(&tenant, now).await.is_some() || deps.meter.over_cap(&tenant, now).await.is_some() {
        let n = i64::try_from(raw.len()).unwrap_or(i64::MAX);
        deps.meter.add(&tenant, 0, 0, n, None, 0, 0, now).await;
        return cors(
            429,
            &origin,
            Some("not accepting data for this account now"),
            false,
        );
    }
    let mut doc = to_otlp(&body, header(&hs, "user-agent").unwrap_or_default(), now);
    let empty = doc.list("resourceLogs").first().is_none_or(|r| {
        r.list("scopeLogs")
            .first()
            .is_none_or(|s| s.list("logRecords").is_empty())
    });
    if empty {
        return cors(200, &origin, None, false);
    }
    let (rejected, _) = otlp::reject_out_of_range(
        Signal::Logs,
        &mut doc,
        now,
        deps.config.retention_days,
        deps.config.max_future_s,
    );
    match crate::accept(&tenant, Signal::Logs, &mut doc, rejected, deps).await {
        Ok(a) => {
            println!(
                "{}",
                json!({"tenant": tenant, "signal": "rum", "records": a.records, "bytes": a.bytes,
                       "sent_bytes": a.sent_bytes, "items": a.items, "dropped": a.dropped})
            );
            cors(200, &origin, None, false)
        }
        Err(e) => cors(e.status, &origin, Some(&e.message), false),
    }
}

// ------------------------------------------------------------ events -> OTLP logs

fn app_clean(s: &str) -> String {
    static APP: LazyLock<Regex> = LazyLock::new(|| re(r"[^A-Za-z0-9._ -]+"));
    APP.replace_all(s, "").into_owned()
}

fn take(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

/// A RUM value as Python's `_attrs` writes it.
#[derive(Debug, Clone)]
enum A {
    Str(String),
    Bool(bool),
    Int(i128),
    Float(f64),
}

fn attrs(d: &[(String, A)]) -> J {
    J::Arr(
        d.iter()
            .map(|(k, v)| {
                let value = match v {
                    A::Bool(b) => ("boolValue", J::Bool(*b)),
                    A::Int(i) => ("intValue", J::Str(i.to_string())),
                    A::Float(f) => ("doubleValue", J::Float(*f)),
                    A::Str(s) => ("stringValue", J::Str(s.clone())),
                };
                J::Obj(Obj(vec![
                    ("key".into(), J::Str(k.clone())),
                    ("value".into(), J::Obj(Obj(vec![(value.0.into(), value.1)]))),
                ]))
            })
            .collect(),
    )
}

fn set(d: &mut Vec<(String, A)>, k: &str, v: A) {
    match d.iter_mut().find(|(key, _)| key == k) {
        Some(slot) => slot.1 = v,
        None => d.push((k.to_owned(), v)),
    }
}

/// Python's `_num`: a float, when finite and below 1e12.
fn num(v: Option<&J>) -> Option<f64> {
    let f = json::py_float(v?)?;
    (!f.is_nan() && f.abs() < 1e12).then_some(f)
}

fn text(v: Option<&J>, n: usize) -> String {
    let s = v.filter(|v| v.truthy()).map(J::py_str).unwrap_or_default();
    take(&s.replace('\0', ""), n)
}

fn id(v: Option<&J>) -> String {
    static ID: LazyLock<Regex> = LazyLock::new(|| full("[0-9a-f]{8,32}"));
    let s = v.filter(|v| v.truthy()).map(J::py_str).unwrap_or_default();
    if ID.is_match(&s) { s } else { String::new() }
}

/// Events -> one OTLP logs resource.
#[must_use]
pub fn to_otlp(body: &J, user_agent: &str, now: f64) -> J {
    let app_raw = body
        .get("app")
        .filter(|v| v.truthy())
        .map_or_else(|| "web".to_owned(), J::py_str);
    let app = take(&app_clean(&app_raw), 64).trim().to_owned();
    let app = if app.is_empty() { "web".to_owned() } else { app };
    let mut res: Vec<(String, A)> = vec![
        ("service.name".into(), A::Str(app)),
        ("telemetry.sdk.name".into(), A::Str("leasyd-rum".into())),
    ];
    for (k, v) in browser(user_agent) {
        set(&mut res, &k, A::Str(v));
    }
    let env_raw = body
        .get("env")
        .filter(|v| v.truthy())
        .map(J::py_str)
        .unwrap_or_default();
    let env = take(&app_clean(&env_raw), 32);
    if !env.is_empty() {
        set(&mut res, "deployment.environment", A::Str(env));
    }
    let session = id(body.get("sid"));
    let mut records = Vec::new();
    for e in body.list("events").iter().take(MAX_EVENTS) {
        if let Some(J::Str(t)) = e.get("type")
            && matches!(e, J::Obj(_))
            && TYPES.contains(&t.as_str())
            && let Some(r) = record(e, &session, now)
        {
            records.push(r);
        }
    }
    let o = |m: Vec<(&str, J)>| J::Obj(Obj(m.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()));
    o(vec![(
        "resourceLogs",
        J::Arr(vec![o(vec![
            ("resource", o(vec![("attributes", attrs(&res))])),
            (
                "scopeLogs",
                J::Arr(vec![o(vec![
                    ("scope", o(vec![("name", J::Str("leasyd-rum".into()))])),
                    ("logRecords", J::Arr(records)),
                ])]),
            ),
        ])]),
    )])
}

#[allow(
    clippy::too_many_lines,
    clippy::cast_possible_truncation,
    reason = "one event type after another"
)]
fn record(e: &J, session: &str, now: f64) -> Option<J> {
    static HEX32: LazyLock<Regex> = LazyLock::new(|| full("[0-9a-f]{32}"));
    let t = e.get("type").and_then(J::as_str).unwrap_or_default();
    let ts_ms = match e.get("t").filter(|v| v.truthy()) {
        Some(v) => json::py_float(v)?,
        None => now * 1000.0,
    };
    if !ts_ms.is_finite() {
        return None;
    }
    let page = route(&text(e.get("page"), 300));
    let mut a: Vec<(String, A)> = vec![
        ("rum.type".into(), A::Str(t.to_owned())),
        ("rum.session_id".into(), A::Str(session.to_owned())),
        ("rum.page_view_id".into(), A::Str(id(e.get("pv")))),
        ("url.path".into(), A::Str(page.clone())),
    ];
    let mut sev = 9;
    let mut trace = String::new();
    let body = match t {
        "page_view" => {
            set(&mut a, "rum.title", A::Str(text(e.get("title"), 200)));
            set(&mut a, "rum.spa", A::Bool(e.get("spa").is_some_and(J::truthy)));
            set(&mut a, "rum.referrer", A::Str(text(e.get("referrer"), 200)));
            set(&mut a, "rum.navigation", A::Str(text(e.get("nav"), 20)));
            for k in ["ttfb_ms", "dom_ms", "load_ms", "transfer_bytes"] {
                if let Some(n) = num(e.get(k)) {
                    set(&mut a, &format!("rum.{k}"), A::Float(n));
                }
            }
            format!("page_view {page}")
        }
        "web_vital" => {
            let name = e
                .get("name")
                .filter(|v| v.truthy())
                .map(J::py_str)
                .unwrap_or_default()
                .to_uppercase();
            let value = num(e.get("value"));
            let value = value.filter(|_| VITALS.contains(&name.as_str()))?;
            let rating = match e.get("rating") {
                Some(J::Str(r)) if ["good", "needs-improvement", "poor"].contains(&r.as_str()) => r.clone(),
                _ => String::new(),
            };
            set(&mut a, "rum.vital.name", A::Str(name.clone()));
            set(&mut a, "rum.vital.value", A::Float(value));
            set(&mut a, "rum.vital.rating", A::Str(rating.clone()));
            sev = if rating == "poor" { 13 } else { 9 };
            let unit = if name == "CLS" { "" } else { " ms" };
            format!("{name} {}{unit} {rating} {page}", crate::py_g(value))
        }
        "js_error" => {
            let msg = text(e.get("message"), 500);
            let msg = if msg.is_empty() {
                "Script error.".to_owned()
            } else {
                msg
            };
            set(&mut a, "error.message", A::Str(msg.clone()));
            set(&mut a, "error.kind", A::Str(text(e.get("kind"), 40)));
            set(&mut a, "error.source", A::Str(text(e.get("source"), 300)));
            set(
                &mut a,
                "error.line",
                A::Int(num(e.get("line")).map_or(0, |f| f.trunc() as i128)),
            );
            set(
                &mut a,
                "error.column",
                A::Int(num(e.get("column")).map_or(0, |f| f.trunc() as i128)),
            );
            set(&mut a, "error.stack", A::Str(text(e.get("stack"), 2000)));
            sev = 17;
            format!("js_error {msg}")
        }
        _ => {
            let status = num(e.get("status")).map_or(0, |f| f.trunc() as i128);
            let ms = num(e.get("duration_ms")).filter(|f| *f != 0.0);
            let method = text(e.get("method"), 10).to_uppercase();
            let method = if method.is_empty() {
                "GET".to_owned()
            } else {
                method
            };
            let url = route(&text(e.get("url"), 300));
            set(&mut a, "http.request.method", A::Str(method.clone()));
            set(&mut a, "url.full", A::Str(url.clone()));
            set(&mut a, "http.response.status_code", A::Int(status));
            set(&mut a, "rum.duration_ms", ms.map_or(A::Int(0), A::Float));
            sev = if status == 0 || status >= 500 {
                17
            } else if status >= 400 {
                13
            } else {
                9
            };
            trace = e
                .get("trace_id")
                .filter(|v| v.truthy())
                .map(J::py_str)
                .unwrap_or_default()
                .to_lowercase();
            let st = if status == 0 {
                "failed".to_owned()
            } else {
                status.to_string()
            };
            format!(
                "{method} {url} {st} {} ms",
                ms.map_or_else(|| "0".to_owned(), crate::py_g)
            )
        }
    };
    let kept: Vec<(String, A)> = a
        .into_iter()
        .filter(|(_, v)| !matches!(v, A::Str(s) if s.is_empty()))
        .collect();
    let sev_text = match sev {
        13 => "WARN",
        17 => "ERROR",
        _ => "INFO",
    };
    #[allow(clippy::cast_possible_truncation, reason = "nanoseconds")]
    let observed = (now * 1e9) as i128;
    let mut rec = Obj(vec![
        (
            "timeUnixNano".into(),
            J::Str(((ts_ms * 1_000_000.0) as i128).to_string()),
        ),
        ("observedTimeUnixNano".into(), J::Str(observed.to_string())),
        ("severityNumber".into(), J::Int(sev.to_string())),
        ("severityText".into(), J::Str(sev_text.into())),
        (
            "body".into(),
            J::Obj(Obj(vec![("stringValue".into(), J::Str(take(&body, 1000)))])),
        ),
        ("attributes".into(), attrs(&kept)),
    ]);
    if HEX32.is_match(&trace) {
        rec.set("traceId", J::Str(trace));
    }
    Some(J::Obj(rec))
}

/// `/product/1YMWWN1N4O` -> `/product/{id}`: pages group by route.
#[must_use]
pub fn route(path: &str) -> String {
    if let Some((head, rest)) = path.split_once("://") {
        let (host, p) = rest.split_once('/').unwrap_or((rest, ""));
        return format!("{head}://{host}{}", route(&format!("/{p}")));
    }
    path.split('/')
        .map(|seg| if id_segment(seg) { "{id}" } else { seg })
        .collect::<Vec<_>>()
        .join("/")
}

fn id_segment(seg: &str) -> bool {
    static SIMPLE: LazyLock<Regex> = LazyLock::new(|| {
        full(r"(?i)\d+|[0-9a-f]{8,}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
    });
    static WORD: LazyLock<Regex> = LazyLock::new(|| full(r"(?i)[A-Za-z0-9_-]{6,}"));
    // The last form is a word with a digit (Python's look-ahead `(?=[A-Za-z0-9_-]*\d)`).
    SIMPLE.is_match(seg) || (WORD.is_match(seg) && seg.bytes().any(|c| c.is_ascii_digit()))
}

/// Browser, version, OS and device type from the User-Agent.
#[must_use]
pub fn browser(ua: &str) -> Vec<(String, String)> {
    static BROWSERS: LazyLock<Vec<(&str, Regex)>> = LazyLock::new(|| {
        vec![
            ("Edge", re(r"Edg/(\d+)")),
            ("Opera", re(r"OPR/(\d+)")),
            ("Samsung Internet", re(r"SamsungBrowser/(\d+)")),
            ("Chrome", re(r"(?:Chrome|CriOS)/(\d+)")),
            ("Firefox", re(r"(?:Firefox|FxiOS)/(\d+)")),
            ("Safari", re(r"Version/(\d+)[\d.]* (?:Mobile/\S+ )?Safari")),
        ]
    });
    static OSES: LazyLock<Vec<(&str, Regex)>> = LazyLock::new(|| {
        vec![
            ("iOS", re("iPhone|iPad|iPod")),
            ("Android", re("Android")),
            ("Windows", re("Windows")),
            ("macOS", re("Mac OS X|Macintosh")),
            ("ChromeOS", re("CrOS")),
            ("Linux", re("Linux")),
        ]
    });
    static TABLET: LazyLock<Regex> = LazyLock::new(|| re("iPad|Tablet"));
    static MOBILE: LazyLock<Regex> = LazyLock::new(|| re("Mobi|iPhone|Android"));
    let mut out = Vec::new();
    for (name, rx) in BROWSERS.iter() {
        if let Some(m) = rx.captures(ua) {
            out.push(("browser.name".to_owned(), (*name).to_owned()));
            out.push(("browser.version".to_owned(), m[1].to_owned()));
            break;
        }
    }
    for (name, rx) in OSES.iter() {
        if rx.is_match(ua) {
            out.push(("os.name".to_owned(), (*name).to_owned()));
            break;
        }
    }
    let device = if TABLET.is_match(ua) {
        "tablet"
    } else if MOBILE.is_match(ua) {
        "mobile"
    } else if ua.is_empty() {
        "unknown"
    } else {
        "desktop"
    };
    out.push(("device.type".to_owned(), device.to_owned()));
    out
}
