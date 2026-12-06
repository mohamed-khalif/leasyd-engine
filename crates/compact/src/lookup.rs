//! The index lookup (`services/compaction/lookup.py`, Lambda `obs-index-lookup`): which files could
//! hold the rows a query asks for.
//!
//! ```json
//! {"tenant": "acme", "signal": "logs", "services": ["checkout"],
//!  "start": "2026-09-26T10:30:00Z", "end": "2026-09-26T11:15:00Z",
//!  "match": {"trace_id": "4bf9..."}}
//! ```
//!
//! -> the files (compacted Parquet, or the fast lane's copy of a raw file not yet compacted) with
//! their time range, rows and size, and how many candidates each stage kept.
//!
//! - Time range: each file spans at most an hour, so every file overlapping `[start, end]` has its
//!   `min_ts` (the sort key's start) in `[start - 1h, end]`; files ending before `start` are dropped.
//! - `match`: a sealed day (or hour) filter that rules the IDs out drops that day's Parquet files
//!   without reading their blooms; then each file's own bloom (in the item or in S3).
//! - Handover: a raw file's copy is visible until its plan commits; the plan's Parquet only after.
//!
//! The catalog and the bucket are read with credentials that only reach the tenant (the Lambda
//! assumes the tenant reader role), so a bug here can't return another tenant's files.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;

use chrono::{DateTime, Datelike as _, NaiveDate, NaiveTime, Utc};
use futures::{StreamExt as _, TryStreamExt as _};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};
use serde_json::{Map, Value, json};

use crate::bloom::{DAY_K, item_digest};
use crate::catalog::{Attr, Catalog, Item};
use crate::worker::{data_prefix, tenant_ok};

/// Index partitions (services) queried at once.
pub const QUERY_THREADS: usize = 16;
/// Filters fetched from S3 at once.
pub const BLOOM_THREADS: usize = 64;
const MAX_FILE_SPAN_US: i64 = 3_600_000_000;
/// Parquet entries older than this are from long-finished plans: their plan isn't checked.
const PLAN_CHECK_WINDOW_US: i64 = 6 * 3_600_000_000;

/// Why a lookup was refused, named as Python's exception (`ValueError`: a bad tenant or time,
/// `TypeError`: a malformed request) or `Error` (the catalog or the bucket failed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupError {
    /// `ValueError`, `TypeError` or `Error`.
    pub kind: &'static str,
    /// What was wrong.
    pub message: String,
}

impl std::fmt::Display for LookupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.kind, self.message)
    }
}

impl std::error::Error for LookupError {}

fn value_error(m: impl Into<String>) -> LookupError {
    LookupError {
        kind: "ValueError",
        message: m.into(),
    }
}

fn type_error(m: impl Into<String>) -> LookupError {
    LookupError {
        kind: "TypeError",
        message: m.into(),
    }
}

fn failed(m: impl std::fmt::Display) -> LookupError {
    LookupError {
        kind: "Error",
        message: m.to_string(),
    }
}

/// One lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// The tenant.
    pub tenant: String,
    /// `start` as given.
    pub start: String,
    /// `end` as given.
    pub end: String,
    /// `logs` unless given.
    pub signal: String,
    /// Empty: every service.
    pub services: Vec<String>,
    /// field -> value, as Python's `str(value)`.
    pub matches: BTreeMap<String, String>,
}

impl Request {
    /// From the Lambda event (`lookup(**event)`: unknown keys are refused).
    ///
    /// # Errors
    /// A missing or malformed key (`TypeError`).
    pub fn from_event(event: &Value) -> Result<Self, LookupError> {
        let o = event
            .as_object()
            .ok_or_else(|| type_error("the event is not an object"))?;
        for k in o.keys() {
            if !["tenant", "start", "end", "signal", "services", "match"].contains(&k.as_str()) {
                return Err(type_error(format!("unexpected keyword argument '{k}'")));
            }
        }
        let text = |k: &str| -> Result<String, LookupError> {
            match o.get(k) {
                Some(Value::String(s)) => Ok(s.clone()),
                Some(_) => Err(type_error(format!("{k} is not a string"))),
                None => Err(type_error(format!("missing required argument: '{k}'"))),
            }
        };
        let signal = match o.get("signal") {
            None => "logs".to_owned(),
            Some(Value::String(s)) => s.clone(),
            Some(_) => return Err(type_error("signal is not a string")),
        };
        let services = match o.get("services") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(a)) => a
                .iter()
                .map(|v| v.as_str().map(str::to_owned))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| type_error("services are not strings"))?,
            Some(_) => return Err(type_error("services is not a list")),
        };
        let matches = match o.get("match") {
            None | Some(Value::Null) => BTreeMap::new(),
            Some(Value::Object(m)) => m.iter().map(|(k, v)| (k.clone(), py_str(v))).collect(),
            Some(_) => return Err(type_error("match is not an object")),
        };
        Ok(Self {
            tenant: text("tenant")?,
            start: text("start")?,
            end: text("end")?,
            signal,
            services,
            matches,
        })
    }
}

/// Python's `str()` of a JSON value.
fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        _ => py_repr(v),
    }
}

fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True" } else { "False" }.into(),
        Value::Number(n) => match (n.as_i64(), n.as_u64(), n.as_f64()) {
            (Some(i), _, _) => i.to_string(),
            (_, Some(u), _) => u.to_string(),
            (_, _, Some(f)) => crate::duck::double_text(f).replace("Infinity", "inf"),
            _ => n.to_string(),
        },
        Value::String(s) => {
            let q = if s.contains('\'') && !s.contains('"') {
                '"'
            } else {
                '\''
            };
            let mut out = String::from(q);
            for c in s.chars() {
                match c {
                    '\\' => out.push_str("\\\\"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    c if c == q => {
                        out.push('\\');
                        out.push(c);
                    }
                    c if (c as u32) < 0x20 || c == '\x7f' => {
                        let _ = write!(out, "\\x{:02x}", u32::from(c));
                    }
                    c => out.push(c),
                }
            }
            out.push(q);
            out
        }
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter()
                .map(|(k, v)| format!("{}: {}", py_repr(&Value::String(k.clone())), py_repr(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// Python's `str.strip()` whitespace.
fn py_space(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

/// The term a lookup checks: `field=` + Python's `str(value).strip().lower()` (`bloom.term`).
#[must_use]
pub fn term(field: &str, value: &str) -> String {
    format!("{field}={}", value.trim_matches(py_space).to_lowercase())
}

/// Microseconds since the epoch, from Python's `datetime.fromisoformat(ts.replace("Z", "+00:00"))`
/// (no time zone: UTC). Ordinal and week dates are refused.
///
/// # Errors
/// Not such a time (`ValueError`).
pub fn parse_time(ts: &str) -> Result<i64, LookupError> {
    let bad = || value_error(format!("Invalid isoformat string: '{ts}'"));
    let chars: Vec<char> = ts.replace('Z', "+00:00").chars().collect();
    let digits = |cs: &[char]| -> Option<u32> {
        if cs.is_empty() || !cs.iter().all(char::is_ascii_digit) {
            return None;
        }
        cs.iter().collect::<String>().parse().ok()
    };
    // Date: YYYY-MM-DD or YYYYMMDD.
    let (date, rest) = if chars.len() >= 10 && chars[4] == '-' && chars[7] == '-' {
        ((&chars[0..4], &chars[5..7], &chars[8..10]), &chars[10..])
    } else if chars.len() >= 8 && chars[..8].iter().all(char::is_ascii_digit) {
        ((&chars[0..4], &chars[4..6], &chars[6..8]), &chars[8..])
    } else {
        return Err(bad());
    };
    let year = digits(date.0).ok_or_else(bad)?;
    let month = digits(date.1).ok_or_else(bad)?;
    let mday = digits(date.2).ok_or_else(bad)?;
    let day =
        NaiveDate::from_ymd_opt(i32::try_from(year).map_err(|_| bad())?, month, mday).ok_or_else(bad)?;
    if day.year() < 1 {
        return Err(bad());
    }
    let mut us = day.and_time(NaiveTime::MIN).and_utc().timestamp_micros();
    if rest.is_empty() {
        return Ok(us);
    }
    // Any one character separates the date from the time.
    let t = &rest[1..];
    let tz_at = t.iter().position(|c| *c == '+' || *c == '-').unwrap_or(t.len());
    let (time, tz) = (&t[..tz_at], &t[tz_at..]);
    us += clock_us(time).ok_or_else(bad)?;
    if !tz.is_empty() {
        let off = clock_us(&tz[1..]).ok_or_else(bad)?;
        if off >= 86_400_000_000 {
            return Err(bad());
        }
        us -= if tz[0] == '-' { -off } else { off };
    }
    Ok(us)
}

/// `HH[:MM[:SS[.f]]]` or `HH[MM[SS[.f]]]` -> microseconds (a fraction of any length; past six
/// digits cut off).
fn clock_us(cs: &[char]) -> Option<i64> {
    let (main, frac) = match cs.iter().position(|c| *c == '.' || *c == ',') {
        Some(i) => (&cs[..i], Some(&cs[i + 1..])),
        None => (cs, None),
    };
    let parts: Vec<String> = if main.contains(&':') {
        main.split(|c| *c == ':').map(|p| p.iter().collect()).collect()
    } else {
        main.chunks(2).map(|p| p.iter().collect()).collect()
    };
    if parts.is_empty()
        || parts.len() > 3
        || parts
            .iter()
            .any(|p| p.len() != 2 || !p.chars().all(|c| c.is_ascii_digit()))
    {
        return None;
    }
    let v: Vec<i64> = parts.iter().map(|p| p.parse().unwrap_or(99)).collect();
    let (h, m, s) = (v[0], *v.get(1).unwrap_or(&0), *v.get(2).unwrap_or(&0));
    if h > 23 || m > 59 || s > 59 {
        return None;
    }
    let mut us = ((h * 60 + m) * 60 + s) * 1_000_000;
    if let Some(f) = frac {
        if parts.len() != 3 || f.is_empty() || !f.iter().all(char::is_ascii_digit) {
            return None;
        }
        let six: String = f.iter().chain(std::iter::repeat(&'0')).take(6).collect();
        us += six.parse::<i64>().ok()?;
    }
    Some(us)
}

/// The format of `min_ts` / `max_ts` (`%Y-%m-%dT%H:%M:%S.%fZ`).
#[must_use]
pub fn iso_us(us: i64) -> String {
    DateTime::<Utc>::from_timestamp_micros(us)
        .map_or_else(String::new, |t| t.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string())
}

fn st<'a>(item: &'a Item, k: &str) -> Option<&'a str> {
    item.get(k).and_then(Attr::s)
}

fn kind(item: &Item) -> &str {
    st(item, "kind").unwrap_or("parquet")
}

fn need_s<'a>(item: &'a Item, k: &str) -> Result<&'a str, LookupError> {
    st(item, k).ok_or_else(|| failed(format!("an index item has no {k}")))
}

fn need_n(item: &Item, k: &str) -> Result<i128, LookupError> {
    item.get(k)
        .and_then(Attr::n)
        .ok_or_else(|| failed(format!("an index item has no {k}")))
}

fn field_of(t: &str) -> &str {
    t.split_once('=').map_or(t, |(f, _)| f)
}

/// The stage counts.
#[derive(Debug, Default)]
struct Stats {
    services: usize,
    in_time_range: usize,
    after_bloom: usize,
    read_units: f64,
    hidden_by_handover: usize,
    bloom_fetches: usize,
    days: Option<[usize; 4]>,
}

/// The tenant and the time range checked -> (start, end) in microseconds.
///
/// # Errors
/// A bad tenant or time, or `end` before `start` (`ValueError`).
pub fn check(req: &Request) -> Result<(i64, i64), LookupError> {
    // Python's `$` also matches before a final newline.
    if !tenant_ok(req.tenant.strip_suffix('\n').unwrap_or(&req.tenant)) {
        return Err(value_error(format!("invalid tenant id: {:?}", req.tenant)));
    }
    let (start, end) = (parse_time(&req.start)?, parse_time(&req.end)?);
    if end < start {
        return Err(value_error("end is before start"));
    }
    Ok((start, end))
}

/// Looks up the files for a request, as at `now` (epoch seconds).
///
/// # Errors
/// A bad request, or the catalog or bucket failing.
#[allow(clippy::too_many_lines, reason = "the stages in order, as lookup.py")]
pub async fn lookup(
    store: &dyn ObjectStore,
    cat: &dyn Catalog,
    req: &Request,
    now: f64,
) -> Result<Value, LookupError> {
    let t0 = std::time::Instant::now();
    let (start, end) = check(req)?;
    let terms: Vec<String> = req.matches.iter().map(|(f, v)| term(f, v)).collect();
    let services = if req.services.is_empty() {
        all_services(cat, &req.tenant, &req.signal).await?
    } else {
        req.services.clone()
    };
    let lo = iso_us(start - MAX_FILE_SPAN_US);
    let hi = format!("{}#\u{ffff}", iso_us(end));
    let start_iso = iso_us(start);
    let mut stats = Stats {
        services: services.len(),
        ..Stats::default()
    };

    let found: Vec<(Vec<Item>, f64)> = futures::stream::iter(services.iter().map(|svc| {
        let pk = format!("{}#{}#{svc}", req.tenant, req.signal);
        let (lo, hi, start_iso) = (&lo, &hi, &start_iso);
        async move {
            cat.query_range(&pk, Some((lo, hi)), Some(("max_ts", start_iso)), false)
                .await
                .map_err(failed)
        }
    }))
    .buffered(QUERY_THREADS)
    .try_collect()
    .await?;
    let mut candidates: Vec<(&str, Item)> = Vec::new();
    for (svc, (items, ru)) in services.iter().zip(found) {
        stats.read_units += ru;
        candidates.extend(items.into_iter().map(|it| (svc.as_str(), it)));
    }
    stats.in_time_range = candidates.len();

    if !terms.is_empty() {
        candidates = day_filter(store, cat, req, candidates, &terms, &mut stats).await?;
        // Blooms in S3: each fetched once (a fast-lane raw file's entries, one per service, share
        // one); the last entry naming it decides, as Python's dict.
        let mut shared: Vec<(&str, &Item)> = Vec::new();
        let mut at: HashMap<&str, usize> = HashMap::new();
        for (_, it) in &candidates {
            if let Some(k) = st(it, "bloom_s3_key") {
                if let Some(&i) = at.get(k) {
                    shared[i].1 = it;
                } else {
                    at.insert(k, shared.len());
                    shared.push((k, it));
                }
            }
        }
        let fetched: Vec<bool> =
            futures::stream::iter(shared.iter().map(|(_, it)| bloom_says_maybe(store, it, &terms)))
                .buffered(BLOOM_THREADS)
                .try_collect()
                .await?;
        stats.bloom_fetches = shared
            .iter()
            .filter(|(_, it)| !checkable(it, &terms).is_empty())
            .count();
        let mut keep = Vec::with_capacity(candidates.len());
        for (_, it) in &candidates {
            keep.push(match st(it, "bloom_s3_key") {
                Some(k) => fetched[at[k]],
                None => bloom_says_maybe(store, it, &terms).await?,
            });
        }
        candidates = candidates
            .into_iter()
            .zip(keep)
            .filter_map(|(c, k)| k.then_some(c))
            .collect();
    }
    stats.after_bloom = candidates.len();

    let visible = visible(cat, candidates, now, &mut stats).await?;
    let mut files = Vec::with_capacity(visible.len());
    for (svc, it) in visible {
        let mut f = Map::new();
        f.insert("service".into(), json!(svc));
        f.insert("kind".into(), json!(kind(&it)));
        f.insert("file_path".into(), json!(need_s(&it, "file_path")?));
        f.insert("min_ts".into(), json!(need_s(&it, "min_ts")?));
        f.insert("max_ts".into(), json!(need_s(&it, "max_ts")?));
        f.insert("row_count".into(), json!(need_n(&it, "row_count")?));
        f.insert("size_bytes".into(), json!(need_n(&it, "size_bytes")?));
        f.insert(
            "storage_class".into(),
            json!(st(&it, "storage_class").unwrap_or("STANDARD")),
        );
        for k in ["delivered_at", "received_at", "indexed_at"] {
            if let Some(v) = st(&it, k) {
                f.insert(k.into(), json!(v));
            }
        }
        files.push(Value::Object(f));
    }
    files.sort_by(|a, b| {
        (a["min_ts"].as_str(), a["file_path"].as_str()).cmp(&(b["min_ts"].as_str(), b["file_path"].as_str()))
    });

    let mut s = Map::new();
    s.insert("services".into(), json!(stats.services));
    s.insert("in_time_range".into(), json!(stats.in_time_range));
    s.insert("after_bloom".into(), json!(stats.after_bloom));
    s.insert("read_units".into(), json!(stats.read_units));
    s.insert("hidden_by_handover".into(), json!(stats.hidden_by_handover));
    s.insert("bloom_fetches".into(), json!(stats.bloom_fetches));
    if let Some([dc, dr, hc, hr]) = stats.days {
        s.insert("days_checked".into(), json!(dc));
        s.insert("days_ruled_out".into(), json!(dr));
        s.insert("hours_checked".into(), json!(hc));
        s.insert("hours_ruled_out".into(), json!(hr));
    }
    let ms = (t0.elapsed().as_secs_f64() * 10_000.0).round() / 10.0;
    s.insert("ms".into(), json!(ms));
    let stats = Value::Object(s);
    println!(
        "{}",
        json!({"lookup": {"tenant": req.tenant, "start": req.start, "end": req.end,
                          "services": services, "match": req.matches.keys().collect::<Vec<_>>()},
               "stats": stats})
    );
    Ok(json!({"files": files, "stats": stats}))
}

async fn all_services(cat: &dyn Catalog, tenant: &str, signal: &str) -> Result<Vec<String>, LookupError> {
    let (items, _) = cat
        .query_range(&format!("{tenant}#_services#{signal}"), None, None, false)
        .await
        .map_err(failed)?;
    let mut out: Vec<String> = items
        .iter()
        .filter_map(|it| match it.get("services") {
            Some(Attr::SS(s)) => Some(s.iter().cloned()),
            _ => None,
        })
        .flatten()
        .collect();
    out.sort();
    Ok(out)
}

fn checkable<'t>(item: &Item, terms: &'t [String]) -> Vec<&'t str> {
    let fields: BTreeSet<&str> = match item.get("bloom_fields") {
        Some(Attr::L(l)) => l.iter().filter_map(Attr::s).collect(),
        _ => BTreeSet::new(),
    };
    terms
        .iter()
        .filter(|t| fields.contains(field_of(t)))
        .map(String::as_str)
        .collect()
}

/// False only if the file certainly holds none of the terms; files without a bloom of these
/// fields always pass.
async fn bloom_says_maybe(
    store: &dyn ObjectStore,
    item: &Item,
    terms: &[String],
) -> Result<bool, LookupError> {
    let check = checkable(item, terms);
    if check.is_empty() {
        return Ok(true);
    }
    let bits = if let Some(Attr::B(b)) = item.get("bloom") {
        b.clone()
    } else if let Some(key) = st(item, "bloom_s3_key") {
        match store.get(&Path::from(key)).await {
            Ok(r) => r.bytes().await.map_err(failed)?.to_vec(),
            // A raw entry whose file was just compacted (its bloom goes after the plan commits):
            // kept; the handover hides it.
            Err(object_store::Error::NotFound { .. }) => return Ok(true),
            Err(e) => return Err(failed(e)),
        }
    } else {
        return Ok(true);
    };
    let m = need_n(item, "bloom_m")?;
    let k = need_n(item, "bloom_k")?;
    if (bits.len() as i128) * 8 < m || m <= 0 {
        return Ok(true);
    }
    let (m, k) = (
        u128::try_from(m).unwrap_or(1),
        u128::try_from(k.max(0)).unwrap_or(0),
    );
    Ok(check.iter().all(|t| {
        let d = item_digest(t);
        let h1 = u128::from(u64::from_le_bytes(d[..8].try_into().unwrap_or([0; 8])));
        let h2 = u128::from(u64::from_le_bytes(d[8..].try_into().unwrap_or([0; 8])) | 1);
        (0..k).all(|i| {
            let p = usize::try_from((h1 + i * h2) % m).unwrap_or(0);
            bits[p >> 3] & (1 << (p & 7)) != 0
        })
    }))
}

/// Drops Parquet candidates in days, then hours, whose sealed filter rules the terms out.
async fn day_filter<'s>(
    store: &dyn ObjectStore,
    cat: &dyn Catalog,
    req: &Request,
    candidates: Vec<(&'s str, Item)>,
    terms: &[String],
    stats: &mut Stats,
) -> Result<Vec<(&'s str, Item)>, LookupError> {
    stats.days = Some([0; 4]);
    let parquet: Vec<&Item> = candidates
        .iter()
        .map(|(_, it)| it)
        .filter(|it| kind(it) == "parquet")
        .collect();
    let min_ts = |it: &Item| -> Result<String, LookupError> { Ok(need_s(it, "min_ts")?.to_owned()) };
    let mut days = BTreeSet::new();
    for it in &parquet {
        days.insert(min_ts(it)?.chars().take(10).collect::<String>());
    }
    if days.is_empty() {
        return Ok(candidates);
    }
    let fields: BTreeSet<&str> = terms.iter().map(|t| field_of(t)).collect();
    let prefix = data_prefix(&req.tenant, &req.signal);
    let days: Vec<String> = days.into_iter().collect();
    let (checked, out_days) = check_periods(
        store,
        cat,
        &format!("{}#_day#{}", req.tenant, req.signal),
        &days,
        terms,
        &fields,
        stats,
        |day, v, g| format!("{prefix}_bloom/day/dt={day}/v={v}/g={g:02}.bloom"),
    )
    .await?;
    let mut hours = BTreeSet::new();
    for it in &parquet {
        let m = min_ts(it)?;
        if !checked.contains(&m.chars().take(10).collect::<String>()) {
            hours.insert(m.chars().take(13).collect::<String>());
        }
    }
    let hours: Vec<String> = hours.into_iter().collect();
    let (h_checked, out_hours) = check_periods(
        store,
        cat,
        &format!("{}#_hour#{}", req.tenant, req.signal),
        &hours,
        terms,
        &fields,
        stats,
        |dh, v, g| {
            let (dt, hour) = (dh.get(..10).unwrap_or(dh), dh.get(11..13).unwrap_or(""));
            format!("{prefix}_bloom/hour/dt={dt}/hour={hour}/v={v}/g={g:02}.bloom")
        },
    )
    .await?;
    stats.days = Some([checked.len(), out_days.len(), h_checked.len(), out_hours.len()]);
    let mut out = Vec::with_capacity(candidates.len());
    for (svc, it) in candidates {
        let ruled_out = kind(&it) == "parquet" && {
            let m = min_ts(&it)?;
            out_days.contains(&m.chars().take(10).collect::<String>())
                || out_hours.contains(&m.chars().take(13).collect::<String>())
        };
        if !ruled_out {
            out.push((svc, it));
        }
    }
    Ok(out)
}

/// (periods with a trusted filter, those whose filter rules the terms out).
#[allow(clippy::too_many_arguments, reason = "as lookup.py's _check_periods")]
async fn check_periods(
    store: &dyn ObjectStore,
    cat: &dyn Catalog,
    pk: &str,
    periods: &[String],
    terms: &[String],
    fields: &BTreeSet<&str>,
    stats: &mut Stats,
    filter_key: impl Fn(&str, &str, u8) -> String,
) -> Result<(BTreeSet<String>, BTreeSet<String>), LookupError> {
    let (Some(first), Some(last)) = (periods.first(), periods.last()) else {
        return Ok((BTreeSet::new(), BTreeSet::new()));
    };
    let (items, ru) = cat
        .query_range(pk, Some((first, last)), None, false)
        .await
        .map_err(failed)?;
    stats.read_units += ru;
    // Trusted only while nothing was added after sealing, and only if every chunk of the period
    // indexed the fields asked about.
    let usable = |it: &Item| {
        let fs: Vec<&String> = match it.get("fieldsets") {
            Some(Attr::SS(s)) => s.iter().collect(),
            _ => Vec::new(),
        };
        let num = |k: &str| match it.get(k) {
            Some(Attr::N(v)) => Some(v.as_str()),
            _ => None,
        };
        it.contains_key("groups")
            && num("sealed") == num("dirty")
            && fs.len() == 1
            && fields.iter().all(|f| fs[0].split(',').any(|x| x == *f))
    };
    let wanted: BTreeSet<&str> = periods.iter().map(String::as_str).collect();
    let sealed: BTreeMap<String, &Item> = items
        .iter()
        .filter(|it| st(it, "sk").is_some_and(|sk| wanted.contains(sk)) && usable(it))
        .map(|it| (st(it, "sk").unwrap_or_default().to_owned(), it))
        .collect();
    let filter_key = &filter_key;
    let maybe = |period: &String, item: &Item| {
        let period = period.clone();
        let item = item.clone();
        async move {
            let version = match item.get("sealed") {
                Some(Attr::N(v)) => v.clone(),
                _ => "None".to_owned(),
            };
            for t in terms {
                let d = crate::bloom::digest(t);
                let g = d[8] >> 4;
                let geo = match item.get("groups") {
                    Some(Attr::M(groups)) => match groups.get(&g.to_string()) {
                        Some(Attr::M(geo)) => geo.clone(),
                        _ => return Err(failed(format!("no group {g} in the filter of {period}"))),
                    },
                    _ => return Err(failed("groups is not a map")),
                };
                let subshards = u64::try_from(need_n(&geo, "s")?).map_err(failed)?;
                let m = u64::try_from(need_n(&geo, "m")?).map_err(failed)?;
                if subshards == 0 || m == 0 {
                    return Err(failed("an empty filter geometry"));
                }
                let h1 = u64::from(u32::from_le_bytes([d[0], d[1], d[2], d[3]]));
                let h2 = u64::from(u32::from_le_bytes([d[4], d[5], d[6], d[7]]) | 1);
                let sub = u64::from(u16::from_le_bytes([d[9], d[10]])) & (subshards - 1);
                let lo = sub * m / 8;
                let range = lo..lo + m / 8;
                let key = Path::from(filter_key(&period, &version, g));
                let bits = match store.get_range(&key, range).await {
                    Ok(b) => b,
                    // Re-sealed meanwhile and this version removed: can't rule out.
                    Err(object_store::Error::NotFound { .. }) => return Ok(true),
                    Err(e) => return Err(failed(e)),
                };
                for i in 0..DAY_K {
                    let p = usize::try_from((h1 + i * h2) % m).unwrap_or(0);
                    let byte = bits
                        .get(p >> 3)
                        .ok_or_else(|| failed("a filter shorter than its geometry"))?;
                    if byte >> (p & 7) & 1 == 0 {
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        }
    };
    let keeps: Vec<bool> = futures::stream::iter(sealed.iter().map(|(p, it)| maybe(p, it)))
        .buffered(BLOOM_THREADS)
        .try_collect()
        .await?;
    let out = sealed
        .keys()
        .zip(keeps)
        .filter(|(_, keep)| !keep)
        .map(|(p, _)| p.clone())
        .collect();
    Ok((sealed.into_keys().collect(), out))
}

/// The fast-lane handover: Parquet whose plan is still `planned` is hidden (its raw copies are
/// visible); a raw copy whose plan committed is hidden.
async fn visible<'s>(
    cat: &dyn Catalog,
    candidates: Vec<(&'s str, Item)>,
    now: f64,
    stats: &mut Stats,
) -> Result<Vec<(&'s str, Item)>, LookupError> {
    #[allow(clippy::cast_possible_truncation, reason = "epoch microseconds")]
    let recent = iso_us((now * 1e6) as i64 - PLAN_CHECK_WINDOW_US);
    let mut need = BTreeSet::new();
    for (_, it) in &candidates {
        if let Some(pk) = st(it, "plan_pk")
            && (kind(it) == "raw" || st(it, "compacted_at").unwrap_or("") >= recent.as_str())
        {
            need.insert(pk.to_owned());
        }
    }
    let mut plan_status: HashMap<(String, String), String> = HashMap::new();
    let mut committed: HashMap<String, BTreeSet<String>> = HashMap::new();
    for pk in need {
        let (plans, ru) = cat.query_range(&pk, None, None, true).await.map_err(failed)?;
        stats.read_units += ru;
        for plan in plans {
            let s = need_s(&plan, "status")?.to_owned();
            if s == "committed" {
                let inputs = match plan.get("inputs") {
                    Some(Attr::L(l)) => l.iter().filter_map(Attr::s).map(str::to_owned),
                    _ => return Err(failed("a committed plan has no inputs")),
                };
                committed.entry(pk.clone()).or_default().extend(inputs);
            }
            plan_status.insert((pk.clone(), need_s(&plan, "sk")?.to_owned()), s);
        }
    }
    let mut out = Vec::with_capacity(candidates.len());
    for (svc, it) in candidates {
        let pk = st(&it, "plan_pk").unwrap_or_default();
        let k = kind(&it);
        if k == "parquet"
            && st(&it, "plan_pk").is_some()
            && plan_status
                .get(&(pk.to_owned(), st(&it, "batch_id").unwrap_or_default().to_owned()))
                .is_some_and(|s| s == "planned")
        {
            stats.hidden_by_handover += 1;
            continue;
        }
        if k == "raw"
            && committed
                .get(pk)
                .is_some_and(|c| c.contains(need_s(&it, "raw_key").unwrap_or("")))
        {
            stats.hidden_by_handover += 1;
            continue;
        }
        out.push((svc, it));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_as_python() {
        let at = |s: &str| parse_time(s).map(iso_us);
        assert_eq!(at("2026-09-26T20:00:00Z").unwrap(), "2026-09-26T20:00:00.000000Z");
        assert_eq!(at("2026-09-26").unwrap(), "2026-09-26T00:00:00.000000Z");
        assert_eq!(
            at("2026-09-26T23:00:00+02:00").unwrap(),
            "2026-09-26T21:00:00.000000Z"
        );
        assert_eq!(
            at("2026-09-26 23:00:00.5-01:30").unwrap(),
            "2026-09-27T00:30:00.500000Z"
        );
        assert_eq!(
            at("2026-09-26T23:00:00.1234567").unwrap(),
            "2026-09-26T23:00:00.123456Z"
        );
        assert_eq!(at("20260926T2300").unwrap(), "2026-09-26T23:00:00.000000Z");
        assert_eq!(at("2026-09-26T23").unwrap(), "2026-09-26T23:00:00.000000Z");
        assert_eq!(
            at("2026-09-26T23:00:00,5").unwrap(),
            "2026-09-26T23:00:00.500000Z"
        );
        assert_eq!(
            at("2026-09-26T23:00:00+0200").unwrap(),
            "2026-09-26T21:00:00.000000Z"
        );
        assert_eq!(
            at("2026-09-26T23:00:00+02").unwrap(),
            "2026-09-26T21:00:00.000000Z"
        );
        assert_eq!(
            at("2026-09-26T23:00:00+02:00:30.5").unwrap(),
            "2026-09-26T20:59:29.500000Z"
        );
        assert_eq!(at("2026-09-26T2300").unwrap(), "2026-09-26T23:00:00.000000Z");
        assert_eq!(at("2026-09-26T23:00Z").unwrap(), "2026-09-26T23:00:00.000000Z");
        for bad in [
            "",
            "yesterday",
            "2026-02-30",
            "2026-09-26T24:00",
            "2026-09-26T",
            "2026-09-26T1:00",
            "2026-09-26T23:0",
            "2026-269",
            "2026-09-26T23:00:00.5+",
            "0000-01-01",
            "2026-09-26T23:00:60",
            "2026-09-26T23:00:00-24:00",
        ] {
            assert_eq!(parse_time(bad).unwrap_err().kind, "ValueError", "{bad}");
        }
    }

    #[test]
    fn terms_as_python() {
        assert_eq!(term("request.id", " R5\t\u{1f}"), "request.id=r5");
        assert_eq!(term("x", "\u{130}"), "x=i\u{307}");
        assert_eq!(py_str(&json!(5)), "5");
        assert_eq!(py_str(&json!(1.5)), "1.5");
        assert_eq!(py_str(&json!(true)), "True");
        assert_eq!(py_str(&json!(null)), "None");
        assert_eq!(py_str(&json!(["a", 1])), "['a', 1]");
        assert_eq!(py_str(&json!(["\u{1}'"])), "[\"\\x01'\"]");
    }
}
