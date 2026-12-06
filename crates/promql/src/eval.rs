//! Evaluation, as the current engine's `promql.py`: each selector is one engine query grouped by
//! time bucket (the largest bucket dividing the step, the range and the offset) and by series;
//! windows are then made from the buckets. `sum by (L) (rate(x[r]))` (and increase,
//! `count_over_time`, `sum_over_time`) is pushed down: the engine groups by `L` directly.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use futures::future::BoxFuture;
use indexmap::IndexMap;
use leasyd_query::compile::{BUCKET_SECONDS, MAX_IN_VALUES};
use leasyd_query::merge::percentile;
use serde_json::{Value, json};

use crate::parse::{COMPARISONS, Modifiers, Node, RANGE_FNS, Selector};
use crate::source::{self, How, Kind};
use crate::{Engine, PromQLError};

/// An instant selector sees the latest point within this many seconds.
pub const LOOKBACK_S: i64 = 300;
/// Most points per series.
pub const MAX_POINTS: i64 = 11_000;
/// Most series a selector may give.
pub const MAX_SERIES: usize = 10_000;
/// Most rows of one engine query.
pub const MAX_INTERNAL_ROWS: usize = 50_000;

/// Series labels.
pub type Labels = BTreeMap<String, String>;
/// A value per evaluation time (None: no value).
pub type Series = Vec<Option<f64>>;
/// Series by labels, in the order first made.
pub type Vector = IndexMap<Labels, Series>;

/// An expression's value.
#[derive(Debug, Clone)]
pub enum Val {
    /// A number per evaluation time.
    Scalar(Series),
    /// Series.
    Vector(Vector),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Counter,
    Avg,
    Min,
    Max,
    Sum,
    Count,
    Last,
    Instant,
    Hist,
    Buckets,
}

/// One window's value.
#[derive(Debug, Clone)]
enum Cell {
    Num(f64),
    Hist(BTreeMap<i64, i64>),
    Buckets(BTreeMap<String, f64>),
}

fn err(msg: impl Into<String>) -> PromQLError {
    PromQLError(msg.into())
}

/// Engine query statistics.
#[derive(Debug, Clone, Copy, Default)]
pub struct Stats {
    /// Engine queries run.
    pub engine_queries: usize,
    /// Bytes they read.
    pub bytes: u64,
}

/// Evaluates expressions over evaluation times.
pub struct Evaluator<'e, E: Engine> {
    engine: &'e E,
    tenant: String,
    step: i64,
    /// The evaluation times (epoch seconds).
    pub times: Vec<i64>,
    /// What the engine did.
    pub stats: Mutex<Stats>,
    exclusions: tokio::sync::OnceCell<Vec<String>>,
}

fn iso(epoch: i64) -> String {
    chrono::DateTime::from_timestamp(epoch, 0)
        .map_or_else(String::new, |t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

fn epoch(ts: &str) -> Option<i64> {
    chrono::NaiveDateTime::parse_from_str(ts.get(..19)?, "%Y-%m-%dT%H:%M:%S")
        .ok()
        .map(|t| t.and_utc().timestamp())
}

fn f(v: &Value) -> Option<f64> {
    v.as_f64()
}

fn drop_name(l: &Labels) -> Labels {
    l.iter()
        .filter(|(k, _)| *k != "__name__")
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// A label's value by the name used in the query: exact, else with underscores as dots.
fn get<'a>(l: &'a Labels, name: &str) -> Option<&'a String> {
    if let Some(v) = l.get(name) {
        return Some(v);
    }
    if name == "service.name" {
        return l.get("service_name");
    }
    let alt = name.replace('_', ".");
    if alt == name { None } else { l.get(&alt) }
}

fn pick(l: &Labels, names: &[String]) -> Labels {
    names
        .iter()
        .filter_map(|n| get(l, n).map(|v| (n.clone(), v.clone())))
        .collect()
}

fn without(l: &Labels, names: &[String]) -> Labels {
    let mut drop: Vec<String> = names
        .iter()
        .flat_map(|n| [n.clone(), n.replace('_', ".")])
        .collect();
    if names.iter().any(|n| n == "service.name") {
        drop.push("service_name".into());
    }
    l.iter()
        .filter(|(k, _)| !drop.contains(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn signature(l: &Labels, m: &Modifiers) -> Labels {
    let l = drop_name(l);
    match &m.matching {
        Some((how, labels)) if how == "on" => pick(&l, labels),
        Some((_, labels)) => without(&l, labels),
        None => l,
    }
}

fn combine(mode: Mode, ws: &[&Vec<Value>]) -> Option<Cell> {
    if ws.is_empty() {
        return None;
    }
    let firsts = || ws.iter().filter_map(|w| w.first().and_then(f));
    match mode {
        Mode::Counter | Mode::Count | Mode::Sum => {
            let xs: Vec<f64> = firsts().collect();
            (!xs.is_empty()).then(|| Cell::Num(xs.iter().sum()))
        }
        Mode::Avg => {
            let s: f64 = firsts().sum();
            let c: f64 = ws.iter().map(|w| w.get(1).and_then(f).unwrap_or(0.0)).sum();
            (c != 0.0).then(|| Cell::Num(s / c))
        }
        Mode::Min => firsts().reduce(f64::min).map(Cell::Num),
        Mode::Max => firsts().reduce(f64::max).map(Cell::Num),
        Mode::Instant | Mode::Last => firsts().next_back().map(Cell::Num),
        Mode::Hist => {
            let mut h: BTreeMap<i64, i64> = BTreeMap::new();
            for w in ws {
                if let Some(Value::Object(m)) = w.first() {
                    for (b, c) in m {
                        if let Ok(b) = b.parse::<i64>() {
                            *h.entry(b).or_insert(0) += c.as_i64().unwrap_or(0);
                        }
                    }
                }
            }
            (!h.is_empty()).then_some(Cell::Hist(h))
        }
        Mode::Buckets => {
            let mut h: BTreeMap<String, f64> = BTreeMap::new();
            for w in ws {
                if let Some(Value::Object(m)) = w.first() {
                    for (b, c) in m {
                        *h.entry(b.clone()).or_insert(0.0) += c.as_f64().unwrap_or(0.0);
                    }
                }
            }
            (!h.is_empty()).then_some(Cell::Buckets(h))
        }
    }
}

/// Prometheus' `histogram_quantile` over one histogram `{le: count}`: the bucket holding the q-th
/// measurement, interpolated linearly (the first bucket starts at 0; in +Inf, the highest finite bound).
fn bucket_quantile(q: f64, buckets: &BTreeMap<String, f64>) -> Option<f64> {
    let mut bs: Vec<(f64, f64)> = buckets
        .iter()
        .map(|(le, c)| {
            (
                if le == "+Inf" {
                    f64::INFINITY
                } else {
                    le.parse().unwrap_or(f64::NAN)
                },
                c.max(0.0),
            )
        })
        .collect();
    bs.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    let total: f64 = bs.iter().map(|b| b.1).sum();
    let highest_finite = || bs.iter().rev().find(|b| b.0.is_finite()).map(|b| b.0);
    if bs.is_empty() || total <= 0.0 {
        return None;
    }
    let (rank, mut seen) = (q * total, 0.0);
    for (i, &(hi, c)) in bs.iter().enumerate() {
        if seen + c >= rank && c > 0.0 {
            if hi.is_infinite() {
                return highest_finite();
            }
            let lo = if i > 0 {
                bs[i - 1].0
            } else if hi > 0.0 {
                0.0
            } else {
                hi
            };
            return Some(lo + (hi - lo) * (rank - seen) / c);
        }
        seen += c;
    }
    highest_finite()
}

#[allow(clippy::cast_precision_loss, reason = "counts of series")]
fn agg(op: &str, xs: &[f64], p: Option<f64>) -> Result<f64, PromQLError> {
    let n = xs.len() as f64;
    Ok(match op {
        "sum" => xs.iter().sum(),
        "avg" => xs.iter().sum::<f64>() / n,
        "min" => xs.iter().copied().reduce(f64::min).unwrap_or(f64::NAN),
        "max" => xs.iter().copied().reduce(f64::max).unwrap_or(f64::NAN),
        "count" => n,
        "group" => 1.0,
        "stddev" | "stdvar" => {
            let m = xs.iter().sum::<f64>() / n;
            let var = xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / n;
            if op == "stddev" { var.sqrt() } else { var }
        }
        "quantile" => match p {
            None => f64::NAN,
            Some(p) if p.is_nan() => f64::NAN,
            Some(p) if p < 0.0 => f64::NEG_INFINITY,
            Some(p) if p > 1.0 => f64::INFINITY,
            Some(p) => {
                let mut s = xs.to_vec();
                s.sort_by(f64::total_cmp);
                let rank = p * (n - 1.0);
                #[allow(
                    clippy::cast_possible_truncation,
                    clippy::cast_sign_loss,
                    reason = "0 <= rank < len"
                )]
                let lo = rank.floor() as usize;
                let hi = (lo + 1).min(s.len() - 1);
                #[allow(clippy::cast_precision_loss, reason = "an index")]
                let frac = rank - lo as f64;
                s[lo] + (s[hi] - s[lo]) * frac
            }
        },
        _ => return Err(err(format!("unknown aggregation {op}"))),
    })
}

fn arith(op: &str, a: Option<f64>, b: Option<f64>, scalar_bool: bool) -> Option<f64> {
    let (a, b) = (a?, b?);
    let finite_inputs = a.is_finite() && b.is_finite();
    Some(match op {
        "+" => a + b,
        "-" => a - b,
        "*" => a * b,
        "/" => {
            if b != 0.0 {
                a / b
            } else if a == 0.0 || a.is_nan() {
                f64::NAN
            } else {
                f64::INFINITY.copysign(a) * 1f64.copysign(b)
            }
        }
        "%" => {
            if b == 0.0 {
                f64::NAN
            } else {
                a % b
            }
        }
        "^" => {
            let r = a.powf(b);
            if r.is_infinite() && finite_inputs {
                f64::NAN
            } else {
                r
            } // Python: OverflowError -> NaN
        }
        _ => {
            let r = compare(op, a, b)?;
            if scalar_bool {
                f64::from(u8::from(r))
            } else if r {
                a
            } else {
                return None;
            }
        }
    })
}

fn compare(op: &str, a: f64, b: f64) -> Option<bool> {
    #[allow(clippy::float_cmp, reason = "PromQL compares exactly")]
    Some(match op {
        "==" => a == b,
        "!=" => a != b,
        "<" => a < b,
        ">" => a > b,
        "<=" => a <= b,
        ">=" => a >= b,
        _ => return None,
    })
}

/// Arithmetic, or a comparison: filter (keep the sample) or, with bool, 1/0.
fn cmp_keep(op: &str, a: Option<f64>, b: Option<f64>, as_bool: bool, keep: Option<f64>) -> Option<f64> {
    let (x, y) = (a?, b?);
    if COMPARISONS.contains(&op) {
        let r = compare(op, x, y)?;
        return if as_bool {
            Some(f64::from(u8::from(r)))
        } else if r {
            keep
        } else {
            None
        };
    }
    arith(op, a, b, false)
}

fn math_fn(name: &str, x: f64) -> f64 {
    match name {
        "abs" => x.abs(),
        "ceil" | "floor" if !x.is_finite() => f64::NAN, // Python raises, caught as NaN
        "ceil" => x.ceil(),
        "floor" => x.floor(),
        "sqrt" => x.sqrt(),
        "exp" => {
            let r = x.exp();
            if r.is_infinite() && x.is_finite() {
                f64::NAN
            } else {
                r
            }
        }
        "ln" | "log2" | "log10" if x == 0.0 => f64::NAN,
        "ln" => x.ln(),
        "log2" => x.log2(),
        "log10" => x.log10(),
        _ => {
            if x > 0.0 {
                1.0
            } else if x < 0.0 {
                -1.0
            } else {
                0.0
            }
        }
    }
}

/// Applies `g(x, i)` to every present value; drops the metric name if asked (two series then
/// sharing labels is an error).
fn map_i(v: Val, drop: bool, g: impl Fn(f64, usize) -> Option<f64>) -> Result<Val, PromQLError> {
    let apply = |s: &Series| -> Series {
        s.iter()
            .enumerate()
            .map(|(i, x)| x.and_then(|x| g(x, i)))
            .collect()
    };
    match v {
        Val::Scalar(s) => Ok(Val::Scalar(apply(&s))),
        Val::Vector(vec) => {
            let mut out = Vector::new();
            for (lab, vals) in &vec {
                let lab2 = if drop { drop_name(lab) } else { lab.clone() };
                let res = apply(vals);
                if res.iter().any(Option::is_some) {
                    if drop && out.contains_key(&lab2) {
                        return Err(err(
                            "the result has several series with the same labels once the metric name is dropped; \
                             aggregate first, e.g. sum by (...)",
                        ));
                    }
                    out.insert(lab2, res);
                }
            }
            Ok(Val::Vector(out))
        }
    }
}

fn set_op(op: &str, lhs: &Vector, rhs: &Vector, m: &Modifiers, n: usize) -> Vector {
    let mut present: HashMap<Labels, Vec<bool>> = HashMap::new();
    for (lab, vals) in rhs {
        let cur = present.entry(signature(lab, m)).or_insert_with(|| vec![false; n]);
        for (i, x) in vals.iter().enumerate() {
            cur[i] |= x.is_some();
        }
    }
    let mut out = Vector::new();
    if op == "and" || op == "unless" {
        for (lab, vals) in lhs {
            let p = present.get(&signature(lab, m));
            let res: Series = vals
                .iter()
                .enumerate()
                .map(|(i, x)| {
                    let here = p.is_some_and(|p| p[i]);
                    if (op == "and") == here { *x } else { None }
                })
                .collect();
            if res.iter().any(Option::is_some) {
                out.insert(lab.clone(), res);
            }
        }
        return out;
    }
    let mut left: HashMap<Labels, Vec<bool>> = HashMap::new();
    for (lab, vals) in lhs {
        out.insert(lab.clone(), vals.clone());
        let cur = left.entry(signature(lab, m)).or_insert_with(|| vec![false; n]);
        for (i, x) in vals.iter().enumerate() {
            cur[i] |= x.is_some();
        }
    }
    for (lab, vals) in rhs {
        let p = left.get(&signature(lab, m));
        let res: Series = vals
            .iter()
            .enumerate()
            .map(|(i, x)| if p.is_some_and(|p| p[i]) { None } else { *x })
            .collect();
        if res.iter().any(Option::is_some) {
            let merged = match out.get(lab) {
                Some(cur) => cur.iter().zip(&res).map(|(a, b)| a.or(*b)).collect(),
                None => res,
            };
            out.insert(lab.clone(), merged);
        }
    }
    out
}

impl<'e, E: Engine> Evaluator<'e, E> {
    /// An evaluator over `[start, end]` every `step` seconds.
    ///
    /// # Errors
    /// A step that isn't positive, or too many points.
    pub fn new(engine: &'e E, tenant: &str, start: i64, end: i64, step: i64) -> Result<Self, PromQLError> {
        if step <= 0 {
            return Err(err("step must be positive"));
        }
        if (end - start) / step + 1 > MAX_POINTS {
            return Err(err(format!(
                "too many points per series (at most {MAX_POINTS}); use a larger step"
            )));
        }
        Ok(Self {
            engine,
            tenant: tenant.to_owned(),
            step,
            times: (0..=(end - start) / step).map(|i| start + i * step).collect(),
            stats: Mutex::new(Stats::default()),
            exclusions: tokio::sync::OnceCell::new(),
        })
    }

    fn bucket(&self, window: f64, offset: f64) -> Result<i64, PromQLError> {
        for &b in BUCKET_SECONDS.iter().rev() {
            let b = i64::from(b);
            #[allow(clippy::cast_precision_loss, reason = "small numbers of seconds")]
            let bf = b as f64;
            if b <= self.step
                && self.step % b == 0
                && window % bf == 0.0
                && offset % bf == 0.0
                && self.times[0] % b == 0
            {
                return Ok(b);
            }
        }
        Err(err("the step and ranges must be multiples of 10 seconds"))
    }

    async fn query(&self, mut q: Value) -> Result<Value, PromQLError> {
        q["tenant"] = json!(self.tenant);
        q["limit"] = json!(MAX_INTERNAL_ROWS);
        q["max_rows"] = json!(MAX_INTERNAL_ROWS);
        let out = self.engine.run(q).await.map_err(|e| err(e.to_string()))?;
        if let Ok(mut s) = self.stats.lock() {
            s.engine_queries += 1;
            s.bytes += out["stats"]["bytes"].as_u64().unwrap_or(0);
        }
        let rows = out["rows"].as_array().map_or(0, Vec::len);
        if out["truncated"].as_bool().unwrap_or(false) || rows >= MAX_INTERNAL_ROWS {
            return Err(err(
                "too many series or points for this query; aggregate it (e.g. sum by (service_name) (...)), \
                 narrow the selector, or use a larger step",
            ));
        }
        Ok(out)
    }

    #[allow(
        clippy::too_many_lines,
        reason = "one selector's whole query, as the current engine's fetch"
    )]
    async fn fetch(
        &self,
        sel: &Selector,
        mode: Mode,
        window: f64,
        grouping: Option<&[String]>,
    ) -> Result<IndexMap<Labels, Vec<Option<Cell>>>, PromQLError> {
        let (signal, kind, mut wh) = source::source(&sel.matchers)?;
        let (more, services) = source::conditions(signal, &sel.matchers)?;
        wh.extend(more);
        if source::wants_not_excluded(&sel.matchers) {
            let ids = self
                .exclusions
                .get_or_try_init(|| async { self.engine.excluded_runs().await })
                .await
                .map_err(|e| err(e.to_string()))?;
            for chunk in ids.chunks(MAX_IN_VALUES) {
                wh.push(json!({"field": "attributes.check.run_id", "op": "not_in", "value": chunk}));
            }
        }
        #[allow(clippy::cast_precision_loss, reason = "seconds")]
        let window = if mode == Mode::Instant {
            LOOKBACK_S as f64
        } else {
            window
        };
        let b = self.bucket(window, sel.offset)?;
        let field = kind.field();
        if kind == Kind::Duration && mode != Mode::Hist {
            return Err(err(
                "leasyd.span.duration is for histogram_quantile(φ, rate(leasyd.span.duration[5m]))",
            ));
        }
        if mode == Mode::Hist && kind != Kind::Duration {
            return Err(err(
                "histogram_quantile works on leasyd.span.duration and metric histograms",
            ));
        }
        if kind == Kind::Bucket && mode != Mode::Buckets {
            return Err(err(
                "histogram buckets are for histogram_quantile(φ, sum by (le) (rate(<name>_bucket[5m])))",
            ));
        }
        if signal != "metrics" && !matches!(mode, Mode::Counter | Mode::Count | Mode::Hist) {
            return Err(err(format!(
                "{} counts records: use rate(), increase() or count_over_time() with a range, e.g. rate(leasyd.spans[5m])",
                if signal == "logs" {
                    "leasyd.logs"
                } else {
                    "leasyd.spans"
                }
            )));
        }
        let aggs = match mode {
            Mode::Counter if signal != "metrics" => json!([{"fn": "count"}]),
            Mode::Counter => json!([{"fn": "increase", "field": field}]),
            Mode::Hist => json!([{"fn": "hist", "field": "duration_ns"}]),
            Mode::Buckets => {
                if signal != "metrics" {
                    return Err(err(
                        "histogram_quantile works on leasyd.span.duration and metric histograms",
                    ));
                }
                json!([{"fn": "buckets"}])
            }
            Mode::Avg => json!([{"fn": "sum", "field": field}, {"fn": "count"}]),
            Mode::Count => json!([{"fn": "count"}]),
            Mode::Instant | Mode::Last => json!([{"fn": "last", "field": field}]),
            Mode::Min => json!([{"fn": "min", "field": field}]),
            Mode::Max => json!([{"fn": "max", "field": field}]),
            Mode::Sum => json!([{"fn": "sum", "field": field}]),
        };
        // Series: pushed-down labels, else each metric series (hash), else service for logs/spans.
        let (labels, fields): (Option<Vec<String>>, Vec<(String, How)>) = match grouping {
            Some(g) => {
                let mut ls: Vec<String> = Vec::new();
                for l in g {
                    if !ls.contains(l) {
                        ls.push(l.clone());
                    }
                }
                let fs = ls
                    .iter()
                    .map(|l| source::label_field(signal, l))
                    .collect::<Result<_, _>>()?;
                (Some(ls), fs)
            }
            None if signal == "metrics" => (None, vec![("hash:series".into(), How::Plain)]),
            None => (
                Some(vec!["service_name".into()]),
                vec![("service".into(), How::Plain)],
            ),
        };
        #[allow(
            clippy::cast_possible_truncation,
            reason = "whole seconds (checked by bucket)"
        )]
        let (window_s, offset_s) = (window as i64, sel.offset as i64);
        let t0 = self.times[0] - offset_s - window_s;
        let t1 = self.times[self.times.len() - 1] - offset_s + b;
        let mut base = json!({"signal": signal, "where": wh, "start": iso(t0), "end": iso(t1)});
        if let Some(s) = services.filter(|s| !s.is_empty()) {
            base["services"] = json!(s);
        }
        let mut main = base.clone();
        let mut group_by = vec![format!("ts:{b}")];
        group_by.extend(fields.iter().map(|(fld, _)| fld.clone()));
        main["group_by"] = json!(group_by);
        main["aggs"] = aggs;
        let names_job = labels.is_none().then(|| {
            let mut q = base.clone();
            q["group_by"] = json!([
                "hash:series",
                "metric_name",
                "service",
                "json:resource_attributes",
                "json:attributes"
            ]);
            q["aggs"] = json!([{"fn": "count"}]);
            q
        });
        let (main_out, names_out) = futures::join!(self.query(main), async {
            match names_job {
                Some(q) => self.query(q).await.map(Some),
                None => Ok(None),
            }
        });
        let (main_out, names_out) = (main_out?, names_out?);
        let mut names: HashMap<String, Labels> = HashMap::new();
        if let Some(out) = names_out {
            for r in out["rows"].as_array().into_iter().flatten() {
                let r = r.as_array().cloned().unwrap_or_default();
                let text = |i: usize| r.get(i).and_then(Value::as_str).unwrap_or("{}").to_owned();
                let parse = |s: String| {
                    serde_json::from_str::<BTreeMap<String, Option<String>>>(&s).unwrap_or_default()
                };
                let mut lab: BTreeMap<String, Option<String>> = parse(text(3));
                lab.extend(parse(text(4)));
                lab.remove("service.name");
                lab.insert(
                    "service_name".into(),
                    r.get(2).and_then(Value::as_str).map(str::to_owned),
                );
                if mode == Mode::Instant {
                    lab.insert(
                        "__name__".into(),
                        r.get(1).and_then(Value::as_str).map(str::to_owned),
                    );
                }
                let h = r
                    .first()
                    .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
                    .unwrap_or_default();
                names.insert(
                    h,
                    lab.into_iter()
                        .filter_map(|(k, v)| v.filter(|v| !v.is_empty()).map(|v| (k, v)))
                        .collect(),
                );
            }
            if names.len() > MAX_SERIES {
                return Err(err(format!(
                    "more than {MAX_SERIES} series; aggregate with sum by (...)"
                )));
            }
        }
        // Buckets per series.
        let ng = fields.len();
        let mut per: IndexMap<Labels, HashMap<i64, Vec<Value>>> = IndexMap::new();
        for r in main_out["rows"].as_array().into_iter().flatten() {
            let r = r.as_array().cloned().unwrap_or_default();
            let Some(t) = r.first().and_then(Value::as_str).and_then(epoch) else {
                continue;
            };
            let gvals = &r[1..=ng.min(r.len() - 1)];
            let vals = r[(1 + ng).min(r.len())..].to_vec();
            let lab = match &labels {
                None => {
                    let h = gvals
                        .first()
                        .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
                        .unwrap_or_default();
                    match names.get(&h) {
                        Some(l) => l.clone(),
                        None => continue,
                    }
                }
                Some(ls) => ls
                    .iter()
                    .zip(&fields)
                    .zip(gvals)
                    .filter_map(|((l, (_, how)), v)| {
                        source::decode(*how, v)
                            .filter(|v| !v.is_empty())
                            .map(|v| (l.clone(), v))
                    })
                    .collect(),
            };
            per.entry(lab).or_default().insert(t, vals);
        }
        // Windows: buckets starting in [t - offset - window, t - offset - b].
        let mut out = IndexMap::new();
        for (lab, buckets) in per {
            let series: Vec<Option<Cell>> = self
                .times
                .iter()
                .map(|t| {
                    let end = t - offset_s;
                    let ws: Vec<&Vec<Value>> = (end - window_s..end)
                        .step_by(usize::try_from(b).unwrap_or(1))
                        .filter_map(|s| buckets.get(&s))
                        .collect();
                    combine(mode, &ws)
                })
                .collect();
            if series.iter().any(Option::is_some) {
                out.insert(lab, series);
            }
        }
        Ok(out)
    }

    async fn fetch_num(
        &self,
        sel: &Selector,
        mode: Mode,
        window: f64,
        grouping: Option<&[String]>,
    ) -> Result<Vector, PromQLError> {
        let cells = self.fetch(sel, mode, window, grouping).await?;
        Ok(cells
            .into_iter()
            .map(|(lab, s)| {
                (
                    lab,
                    s.into_iter()
                        .map(|c| match c {
                            Some(Cell::Num(x)) => Some(x),
                            _ => None,
                        })
                        .collect(),
                )
            })
            .collect())
    }

    /// Evaluates an expression; `grouping`: labels an enclosing `sum by` pushes down.
    pub fn eval<'a>(
        &'a self,
        node: &'a Node,
        grouping: Option<&'a [String]>,
    ) -> BoxFuture<'a, Result<Val, PromQLError>> {
        Box::pin(async move {
            let n = self.times.len();
            match node {
                Node::Num(x) => Ok(Val::Scalar(vec![Some(*x); n])),
                Node::Str(_) => Err(err("a string can't be a query result")),
                Node::Neg(e) => map_i(self.eval(e, None).await?, true, |x, _| Some(-x)),
                Node::Selector(s) => {
                    if s.range.is_some() {
                        return Err(err(
                            "a range vector (x[5m]) needs a function around it, e.g. rate(x[5m])",
                        ));
                    }
                    let g = grouping.filter(|g| !g.is_empty());
                    Ok(Val::Vector(self.fetch_num(s, Mode::Instant, 0.0, g).await?))
                }
                Node::Call(name, args) => self.call(name, args, grouping).await,
                Node::Agg {
                    op,
                    expr,
                    param,
                    grouping,
                } => {
                    self.aggregate(op, expr, param.as_deref(), grouping.as_ref())
                        .await
                }
                Node::Binary {
                    op,
                    lhs,
                    rhs,
                    modifiers,
                } => self.binary(op, lhs, rhs, modifiers).await,
            }
        })
    }

    async fn scalar_arg(&self, args: &[Node], i: usize, name: &str) -> Result<Series, PromQLError> {
        let Some(a) = args.get(i) else {
            return Err(err(format!("{name}() needs more arguments")));
        };
        match self.eval(a, None).await? {
            Val::Scalar(s) => Ok(s),
            Val::Vector(_) => Err(err(format!("argument {} of {name}() must be a number", i + 1))),
        }
    }

    #[allow(
        clippy::too_many_lines,
        reason = "every function, as the current engine's call"
    )]
    async fn call(&self, name: &str, args: &[Node], grouping: Option<&[String]>) -> Result<Val, PromQLError> {
        let n = self.times.len();
        if RANGE_FNS.contains(&name) {
            let sel = match args {
                [Node::Selector(s)] if s.range.is_some() => s,
                _ => {
                    return Err(err(format!(
                        "{name}() takes a range vector, e.g. {name}(leasyd.spans[5m])"
                    )));
                }
            };
            let window = sel.range.unwrap_or_default();
            let mode = match name {
                "rate" | "irate" | "increase" => Mode::Counter,
                "avg_over_time" => Mode::Avg,
                "min_over_time" => Mode::Min,
                "max_over_time" => Mode::Max,
                "sum_over_time" => Mode::Sum,
                "count_over_time" => Mode::Count,
                _ => Mode::Last,
            };
            let mut v = Val::Vector(self.fetch_num(sel, mode, window, grouping).await?);
            if name == "rate" || name == "irate" {
                v = map_i(v, true, |x, _| Some(x / window))?;
            }
            return map_i(v, true, |x, _| Some(x));
        }
        if crate::parse::MATH_FNS.contains(&name) {
            if args.len() != 1 {
                return Err(err(format!("{name}() takes one argument")));
            }
            return map_i(self.eval(&args[0], None).await?, true, |x, _| {
                Some(math_fn(name, x))
            });
        }
        match name {
            #[allow(clippy::cast_precision_loss, reason = "epoch seconds")]
            "time" => Ok(Val::Scalar(self.times.iter().map(|t| Some(*t as f64)).collect())),
            "vector" => {
                let s = self.scalar_arg(args, 0, name).await?;
                Ok(Val::Vector(IndexMap::from([(Labels::new(), s)])))
            }
            "scalar" => {
                let Some(a) = args.first() else {
                    return Err(err("scalar() needs more arguments"));
                };
                match self.eval(a, None).await? {
                    s @ Val::Scalar(_) => Ok(s),
                    Val::Vector(v) if v.len() == 1 => Ok(Val::Scalar(
                        v.into_values()
                            .next()
                            .unwrap_or_default()
                            .into_iter()
                            .map(|x| Some(x.unwrap_or(f64::NAN)))
                            .collect(),
                    )),
                    Val::Vector(_) => Ok(Val::Scalar(vec![Some(f64::NAN); n])),
                }
            }
            "clamp_min" | "clamp_max" | "clamp" | "round" => {
                let Some(a) = args.first() else {
                    return Err(err(format!("{name}() needs more arguments")));
                };
                let v = self.eval(a, None).await?;
                let mut ps = Vec::new();
                for i in 1..args.len() {
                    ps.push(self.scalar_arg(args, i, name).await?);
                }
                let p = |k: usize, i: usize| ps.get(k).and_then(|s| s[i]);
                map_i(v, true, |x, i| match name {
                    "clamp_min" => p(0, i).map(|m| x.max(m)),
                    "clamp_max" => p(0, i).map(|m| x.min(m)),
                    "clamp" => match (p(0, i), p(1, i)) {
                        (Some(lo), Some(hi)) if lo > hi => None,
                        (Some(lo), Some(hi)) => Some(x.max(lo).min(hi)),
                        _ => None,
                    },
                    _ => {
                        let to = if ps.is_empty() { Some(1.0) } else { p(0, i) };
                        to.map(|to| (x / to + 0.5).floor() * to)
                    }
                })
            }
            "histogram_quantile" => self.histogram_quantile(args).await,
            _ => Err(err(format!("unknown function {name}()"))),
        }
    }

    async fn histogram_quantile(&self, args: &[Node]) -> Result<Val, PromQLError> {
        let usage = || err("histogram_quantile(φ, rate(leasyd.span.duration[5m]))");
        if args.len() != 2 {
            return Err(usage());
        }
        let phi = self.scalar_arg(args, 0, "histogram_quantile").await?;
        let (mut inner, mut grouping) = (&args[1], None);
        if let Node::Agg {
            op,
            expr,
            param,
            grouping: g,
        } = inner
        {
            if op != "sum" || param.is_some() || g.as_ref().is_some_and(|g| g.0 != "by") {
                return Err(err(
                    "inside histogram_quantile use sum by (...) (rate(leasyd.span.duration[5m]))",
                ));
            }
            grouping = Some(
                g.as_ref()
                    .map(|g| g.1.iter().filter(|l| *l != "le").cloned().collect::<Vec<_>>())
                    .unwrap_or_default(),
            );
            inner = expr;
        }
        let sel = match inner {
            Node::Call(f, a) if (f == "rate" || f == "increase") => match a.first() {
                Some(Node::Selector(s)) if s.range.is_some() => s,
                _ => return Err(usage()),
            },
            _ => return Err(usage()),
        };
        let spans = source::source(&sel.matchers)?.1 == Kind::Duration;
        let mode = if spans { Mode::Hist } else { Mode::Buckets };
        let cells = self
            .fetch(sel, mode, sel.range.unwrap_or_default(), grouping.as_deref())
            .await?;
        let mut out = Vector::new();
        for (lab, hists) in cells {
            let vals = hists
                .iter()
                .zip(&phi)
                .map(|(h, p)| {
                    let (h, p) = (h.as_ref()?, (*p)?);
                    if !(0.0..=1.0).contains(&p) {
                        return Some(if p > 1.0 { f64::INFINITY } else { f64::NEG_INFINITY });
                    }
                    match h {
                        Cell::Hist(h) => percentile(h, p).map(|q| q / 1e9), // ns -> seconds
                        Cell::Buckets(b) => bucket_quantile(p, b),
                        Cell::Num(_) => None,
                    }
                })
                .collect();
            out.insert(lab, vals);
        }
        Ok(Val::Vector(out))
    }

    async fn aggregate(
        &self,
        op: &str,
        expr: &Node,
        param: Option<&Node>,
        grouping: Option<&(String, Vec<String>)>,
    ) -> Result<Val, PromQLError> {
        let (by, labels) = grouping.map_or((true, Vec::new()), |(how, ls)| (how == "by", ls.clone()));
        // Pushdown: sum by (L) over rate/increase/count_over_time/sum_over_time of a selector (and any
        // aggregation by (L) over logs or spans, whose only series are the labels asked for).
        let mut push = None;
        if by
            && let Node::Call(f, a) = expr
            && matches!(
                f.as_str(),
                "rate" | "irate" | "increase" | "count_over_time" | "sum_over_time"
            )
            && let Some(Node::Selector(s)) = a.first()
        {
            let signal = source::source(&s.matchers)?.0;
            if op == "sum" || signal != "metrics" {
                push = Some(labels.clone());
            }
        }
        let Val::Vector(v) = self.eval(expr, push.as_deref()).await? else {
            return Err(err(format!("{op}() needs a vector, not a number")));
        };
        let p = match param {
            Some(node) => Some(self.scalar_arg(std::slice::from_ref(node), 0, op).await?),
            None => None,
        };
        let n = self.times.len();
        let mut groups: IndexMap<Labels, Vec<(Labels, Series)>> = IndexMap::new();
        for (lab, vals) in v {
            let lab = drop_name(&lab);
            let g = if by {
                pick(&lab, &labels)
            } else {
                without(&lab, &labels)
            };
            groups.entry(g).or_default().push((lab, vals));
        }
        let mut out = Vector::new();
        for (g, members) in groups {
            if op == "topk" || op == "bottomk" {
                for i in 0..n {
                    let mut present: Vec<(f64, usize)> = members
                        .iter()
                        .enumerate()
                        .filter_map(|(j, m)| m.1[i].filter(|x| !x.is_nan()).map(|x| (x, j)))
                        .collect();
                    present.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
                    if op == "topk" {
                        present.reverse();
                    }
                    #[allow(
                        clippy::cast_possible_truncation,
                        clippy::cast_sign_loss,
                        reason = "as int(k)"
                    )]
                    let k = p
                        .as_ref()
                        .and_then(|p| p[i])
                        .map_or(0, |k| k.trunc().max(0.0) as usize);
                    let chosen: Vec<usize> = present.iter().take(k).map(|x| x.1).collect();
                    for (j, (lab, vals)) in members.iter().enumerate() {
                        let slot = out.entry(lab.clone()).or_insert_with(|| vec![None; n]);
                        if chosen.contains(&j) {
                            slot[i] = vals[i];
                        }
                    }
                }
                continue;
            }
            let mut series = Vec::with_capacity(n);
            for i in 0..n {
                let xs: Vec<f64> = members.iter().filter_map(|m| m.1[i]).collect();
                series.push(if xs.is_empty() {
                    None
                } else {
                    Some(agg(op, &xs, p.as_ref().and_then(|p| p[i]))?)
                });
            }
            if series.iter().any(Option::is_some) {
                out.insert(g, series);
            }
        }
        if op == "topk" || op == "bottomk" {
            out.retain(|_, s| s.iter().any(Option::is_some));
        }
        Ok(Val::Vector(out))
    }

    async fn binary(&self, op: &str, lhs: &Node, rhs: &Node, m: &Modifiers) -> Result<Val, PromQLError> {
        let (l, r) = futures::join!(self.eval(lhs, None), self.eval(rhs, None));
        let (l, r) = (l?, r?);
        let n = self.times.len();
        let is_cmp = COMPARISONS.contains(&op);
        if matches!(op, "and" | "or" | "unless") {
            let (Val::Vector(l), Val::Vector(r)) = (&l, &r) else {
                return Err(err(format!("{op} works on two vectors")));
            };
            return Ok(Val::Vector(set_op(op, l, r, m, n)));
        }
        match (l, r) {
            (Val::Scalar(a), Val::Scalar(b)) => Ok(Val::Scalar(
                a.iter().zip(&b).map(|(x, y)| arith(op, *x, *y, true)).collect(),
            )),
            (Val::Vector(v), Val::Scalar(s)) => map_i(Val::Vector(v), !is_cmp || m.bool_, |x, i| {
                cmp_keep(op, Some(x), s[i], m.bool_, Some(x))
            }),
            (Val::Scalar(s), Val::Vector(v)) => map_i(Val::Vector(v), !is_cmp || m.bool_, |x, i| {
                cmp_keep(op, s[i], Some(x), m.bool_, Some(x))
            }),
            (Val::Vector(lv), Val::Vector(rv)) => {
                let mut right: HashMap<Labels, &Series> = HashMap::new();
                for (lab, vals) in &rv {
                    if right.insert(signature(lab, m), vals).is_some() {
                        return Err(err(
                            "many-to-one matching: several series on the right have the same labels; \
                             use on(...) or ignoring(...) to pick labels that match one to one",
                        ));
                    }
                }
                let mut out = Vector::new();
                let mut seen: Vec<Labels> = Vec::new();
                let keep_name = is_cmp && !m.bool_;
                for (lab, vals) in &lv {
                    let s = signature(lab, m);
                    let Some(other) = right.get(&s) else { continue };
                    if seen.contains(&s) {
                        return Err(err(
                            "many-to-one matching on the left side; use on(...) or ignoring(...)",
                        ));
                    }
                    seen.push(s);
                    let res: Series = vals
                        .iter()
                        .zip(other.iter())
                        .map(|(a, b)| cmp_keep(op, *a, *b, m.bool_, *a))
                        .collect();
                    let mut out_lab = if keep_name { lab.clone() } else { drop_name(lab) };
                    if let Some((how, ls)) = &m.matching
                        && how == "on"
                        && !keep_name
                    {
                        out_lab = pick(&out_lab, ls);
                    }
                    if res.iter().any(Option::is_some) {
                        out.insert(out_lab, res);
                    }
                }
                Ok(Val::Vector(out))
            }
        }
    }
}
