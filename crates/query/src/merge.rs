//! Combining the workers' partial answers into the query's answer, with the current engine's rules
//! (its `merge`): searches newest first; groups added up across workers; avg from sums and counts;
//! percentiles from merged log-bucket histograms; ordered by the first aggregate, then cut to `limit`.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::QueryError;
use crate::compile::{Compiled, HIST_BASE, HIST_NONPOSITIVE, Kind, row_cap};
use crate::counters::{EdgeRows, HistPoint, Seen, bucket_rise, le_key, rise};
use crate::model::{Agg, Query};

/// One worker's answer to its share of the files (what a worker Lambda returns, as JSON).
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct Partial {
    /// Column names of `rows`.
    pub columns: Vec<String>,
    /// Rows (JSON values, already in the answer's form: times as text, maps as objects).
    pub rows: Vec<Vec<Value>>,
    /// Per percentile aggregate (by index): rows of `g0.., b, n`.
    pub histograms: Vec<(usize, Vec<Vec<Value>>)>,
    /// The worker had more rows than it may return.
    pub truncated: bool,
    /// Counters: each cumulative series' first and last point in the worker's files (columns,
    /// rows), to add the rises between workers (see `counters`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edges: Option<(Vec<String>, Vec<Vec<Value>>)>,
    /// Files answered from the result cache.
    #[serde(default)]
    pub cache_hits: usize,
    /// Files worked out (then kept in the cache).
    #[serde(default)]
    pub cache_misses: usize,
}

/// The query's answer, as the API returns it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Answer {
    /// Column names.
    pub columns: Vec<String>,
    /// Rows.
    pub rows: Vec<Vec<Value>>,
    /// A worker had more groups than it may return, so counts may be partial.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
    /// Files answered from the result cache (all workers).
    #[serde(skip)]
    pub cache_hits: usize,
    /// Files worked out by the workers (all workers).
    #[serde(skip)]
    pub cache_misses: usize,
}

#[derive(Debug, Clone)]
enum Acc {
    Count(i64),
    Sum(Option<f64>),
    Min(Option<f64>),
    Max(Option<f64>),
    Avg(f64, i64),
    Hist(BTreeMap<i64, i64>),
    /// The latest value and its time (text that sorts in time order).
    Last(Option<(Value, String)>),
}

fn f(v: &Value) -> Option<f64> {
    v.as_f64()
}

/// A whole number from JSON (counts, bucket numbers). Fractional input is cut toward zero.
#[allow(
    clippy::cast_possible_truncation,
    reason = "counts and bucket numbers are whole numbers"
)]
fn i(v: &Value) -> i64 {
    v.as_i64().or_else(|| v.as_f64().map(|x| x as i64)).unwrap_or(0)
}

/// A count as a float. Exact below 2^53 rows, far more than a query reads.
#[allow(clippy::cast_precision_loss, reason = "exact below 2^53")]
fn as_float(n: i64) -> f64 {
    n as f64
}

/// The percentile `p` (0..1) of a log-bucket histogram: the geometric middle of the bucket it falls in.
#[must_use]
pub fn percentile(hist: &BTreeMap<i64, i64>, p: f64) -> Option<f64> {
    let total: i64 = hist.values().sum();
    if total == 0 {
        return None;
    }
    let target = p * as_float(total);
    let mut seen = 0i64;
    for (&b, &n) in hist {
        seen += n;
        if as_float(seen) >= target {
            return Some(if b == HIST_NONPOSITIVE {
                0.0
            } else {
                HIST_BASE.powf(as_float(b) + 0.5)
            });
        }
    }
    None
}

/// Merges partial answers (in the order of the workers' files).
///
/// # Errors
/// A `collapse` the query can't have (checked when compiling, so not expected here).
pub fn merge(q: &Query, c: &Compiled, partials: &[Partial]) -> Result<Answer, QueryError> {
    let mut answer = merge_rows(q, c, partials)?;
    answer.cache_hits = partials.iter().map(|p| p.cache_hits).sum();
    answer.cache_misses = partials.iter().map(|p| p.cache_misses).sum();
    Ok(answer)
}

/// `collapse`: rows folded to their first `n` group columns, with the number of groups folded into
/// each (`groups`) and their counts and sums added up, in the order first seen.
fn collapse(rows: Vec<Vec<Value>>, n: usize, ng: usize, naggs: usize) -> Vec<Vec<Value>> {
    let mut order: Vec<(Vec<Value>, Vec<f64>, i64)> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for r in rows {
        let key = r[..n].to_vec();
        let text = serde_json::to_string(&key).unwrap_or_default();
        let at = *index.entry(text).or_insert_with(|| {
            order.push((key, vec![0.0; naggs], 0));
            order.len() - 1
        });
        let slot = &mut order[at];
        slot.2 += 1;
        for j in 0..naggs {
            slot.1[j] += f(&r[ng + j]).unwrap_or(0.0);
        }
    }
    order
        .into_iter()
        .map(|(mut key, sums, groups)| {
            key.push(Value::from(groups));
            key.extend(sums.into_iter().map(number));
            key
        })
        .collect()
}

/// A whole number as an integer (as counts are), else a float.
fn number(x: f64) -> Value {
    if x.fract() == 0.0 && x.abs() < 9.0e15 {
        #[allow(clippy::cast_possible_truncation, reason = "whole and in range")]
        return Value::from(x as i64);
    }
    Value::from(x)
}

fn text(v: &Value) -> String {
    v.as_str().map_or_else(|| v.to_string(), str::to_owned)
}

/// Metric histograms: per group, `{le: count}` added up across workers, plus each cumulative
/// series' rise between consecutive workers; groups in the order first seen.
fn merge_buckets(c: &Compiled, partials: &[Partial]) -> Vec<Vec<Value>> {
    let ng = c.groups.len();
    let mut groups: Groups<BTreeMap<String, f64>> = Groups::new();
    for p in partials {
        let idx = column_index(p);
        for r in &p.rows {
            let col = |name: &str| idx.get(name).map_or(Value::Null, |&j| r[j].clone());
            let h = groups.slot((0..ng).map(|g| col(&format!("g{g}"))).collect(), BTreeMap::new);
            *h.entry(le_key(&col("le"))).or_insert(0.0) += f(&col("c")).unwrap_or(0.0);
        }
    }
    let mut seen: Seen<HistPoint> = Seen::default();
    for (columns, rows) in partials.iter().filter_map(|p| p.edges.as_ref()) {
        for e in EdgeRows::new(columns, rows).each() {
            let (s, first_ts, last_ts) = (text(&e("s")), text(&e("first_ts")), text(&e("last_ts")));
            if let Some(prev) = seen.before(&s, &first_ts) {
                let h = groups.slot((0..ng).map(|g| e(&format!("g{g}"))).collect(), BTreeMap::new);
                for (le, c) in bucket_rise(&(e("f0"), e("fb0"), e("fn0")), prev) {
                    *h.entry(le).or_insert(0.0) += c;
                }
            }
            seen.update(s, last_ts, (e("l0"), e("lb0"), e("ln0")));
        }
    }
    groups
        .order
        .into_iter()
        .map(|(mut key, buckets)| {
            let mut sorted: Vec<(String, f64)> = buckets.into_iter().collect();
            let bound = |le: &str| le.parse::<f64>().unwrap_or(f64::INFINITY);
            sorted.sort_by(|a, b| bound(&a.0).total_cmp(&bound(&b.0)));
            key.push(Value::Object(
                sorted.into_iter().map(|(le, c)| (le, number(c))).collect(),
            ));
            key
        })
        .collect()
}

fn merge_rows(q: &Query, c: &Compiled, partials: &[Partial]) -> Result<Answer, QueryError> {
    if let Kind::Search { limit } = c.kind {
        return Ok(merge_search(partials, limit));
    }
    let mut rows = if c.kind == Kind::Buckets {
        merge_buckets(c, partials)
    } else {
        merge_groups(c, partials)
    };
    let mut groups = c.groups.clone();
    if let Some(n) = q.collapse {
        let n = usize::try_from(n).ok().filter(|&n| n < groups.len());
        let (Some(n), true) = (
            n,
            c.aggs.iter().all(|a| matches!(a.func.as_str(), "count" | "sum")),
        ) else {
            return Err(QueryError::Bad(
                "collapse: fewer columns than group_by, with count or sum aggregates only".into(),
            ));
        };
        rows = collapse(rows, n, groups.len(), c.aggs.len());
        groups.truncate(n);
        groups.push("groups".into());
    }
    order_and_cut(q, groups.len(), &mut rows);
    let mut columns = groups;
    columns.extend(c.aggs.iter().map(|a| {
        if a.func == "count" {
            "count".to_owned()
        } else {
            format!("{}({})", a.func, a.field.as_deref().unwrap_or("None"))
        }
    }));
    Ok(Answer {
        columns,
        rows,
        truncated: partials.iter().any(|p| p.truncated),
        cache_hits: 0,
        cache_misses: 0,
    })
}

fn column_index(p: &Partial) -> HashMap<&str, usize> {
    p.columns
        .iter()
        .enumerate()
        .map(|(i, c)| (c.as_str(), i))
        .collect()
}

/// Searches: every worker's rows, newest first, cut to the limit.
fn merge_search(partials: &[Partial], limit: usize) -> Answer {
    let columns = partials
        .iter()
        .find(|p| !p.columns.is_empty())
        .map(|p| p.columns.clone())
        .unwrap_or_default();
    let mut rows = Vec::new();
    for p in partials {
        let idx = column_index(p);
        for r in &p.rows {
            rows.push(
                columns
                    .iter()
                    .map(|c| idx.get(c.as_str()).map_or(Value::Null, |&j| r[j].clone()))
                    .collect(),
            );
        }
    }
    if let Some(ts) = columns.iter().position(|c| c == "ts") {
        rows.sort_by_key(|r: &Vec<Value>| std::cmp::Reverse(r[ts].as_str().unwrap_or("").to_owned()));
    }
    rows.truncate(limit);
    Answer {
        columns,
        rows,
        truncated: false,
        cache_hits: 0,
        cache_misses: 0,
    }
}

/// Groups by key, in the order first seen (as the current engine's dict).
struct Groups<T> {
    order: Vec<(Vec<Value>, T)>,
    index: HashMap<String, usize>,
}

impl<T> Groups<T> {
    fn new() -> Self {
        Self {
            order: Vec::new(),
            index: HashMap::new(),
        }
    }

    /// The group's accumulator, made with `fresh` the first time the key is seen.
    fn slot(&mut self, key: Vec<Value>, fresh: impl FnOnce() -> T) -> &mut T {
        let text = serde_json::to_string(&key).unwrap_or_default();
        let at = *self.index.entry(text).or_insert_with(|| {
            self.order.push((key, fresh()));
            self.order.len() - 1
        });
        &mut self.order[at].1
    }
}

fn fresh_accs(c: &Compiled) -> Vec<Acc> {
    c.aggs
        .iter()
        .map(|a| match a.func.as_str() {
            "count" => Acc::Count(0),
            "sum" | "increase" => Acc::Sum(None),
            "min" => Acc::Min(None),
            "max" => Acc::Max(None),
            "avg" => Acc::Avg(0.0, 0),
            "last" => Acc::Last(None),
            _ => Acc::Hist(BTreeMap::new()),
        })
        .collect()
}

/// Adds one worker row's aggregates (`a<k>`, `a<k>_sum` ...) into a group's accumulators.
fn add_row(accs: &mut [Acc], col: &dyn Fn(&str) -> Value) {
    for (k, acc) in accs.iter_mut().enumerate() {
        let a = || col(&format!("a{k}"));
        match acc {
            Acc::Count(n) => *n += i(&a()),
            Acc::Sum(v) => *v = f(&a()).map(|x| v.unwrap_or(0.0) + x).or(*v),
            Acc::Min(v) => *v = f(&a()).map(|x| v.map_or(x, |m| m.min(x))).or(*v),
            Acc::Max(v) => *v = f(&a()).map(|x| v.map_or(x, |m| m.max(x))).or(*v),
            Acc::Avg(s, n) => {
                *s += f(&col(&format!("a{k}_sum"))).unwrap_or(0.0);
                *n += i(&col(&format!("a{k}_n")));
            }
            Acc::Last(v) => {
                if let Some(t) = col(&format!("a{k}_ts")).as_str()
                    && v.as_ref().is_none_or(|(_, seen)| t > seen.as_str())
                {
                    *v = Some((a(), t.to_owned()));
                }
            }
            Acc::Hist(_) => {}
        }
    }
}

/// Counters: each series' rise between consecutive workers, added to the group of the later
/// worker's first point.
fn stitch_increases(c: &Compiled, partials: &[Partial], groups: &mut Groups<Vec<Acc>>) {
    let ng = c.groups.len();
    let inc: Vec<usize> = (0..c.aggs.len())
        .filter(|&k| c.aggs[k].func == "increase")
        .collect();
    if inc.is_empty() {
        return;
    }
    let mut seen: Seen<Vec<Option<f64>>> = Seen::default();
    for (columns, rows) in partials.iter().filter_map(|p| p.edges.as_ref()) {
        for e in EdgeRows::new(columns, rows).each() {
            let (s, first_ts, last_ts) = (text(&e("s")), text(&e("first_ts")), text(&e("last_ts")));
            if let Some(prev) = seen.before(&s, &first_ts) {
                let accs = groups.slot((0..ng).map(|g| e(&format!("g{g}"))).collect(), || fresh_accs(c));
                for (j, &k) in inc.iter().enumerate() {
                    if let (Some(x), Some(p)) = (f(&e(&format!("f{k}"))), prev[j])
                        && let Acc::Sum(v) = &mut accs[k]
                    {
                        *v = Some(v.unwrap_or(0.0) + rise(x, p));
                    }
                }
            }
            let lasts = inc.iter().map(|k| f(&e(&format!("l{k}")))).collect();
            seen.update(s, last_ts, lasts);
        }
    }
}

fn finish(a: &Agg, acc: Acc) -> Value {
    match acc {
        Acc::Count(n) => Value::from(n),
        Acc::Sum(v) | Acc::Min(v) | Acc::Max(v) => v.map_or(Value::Null, Value::from),
        Acc::Avg(s, n) => {
            if n > 0 {
                Value::from(s / as_float(n))
            } else {
                Value::Null
            }
        }
        Acc::Last(v) => v.map_or(Value::Null, |(x, _)| x),
        Acc::Hist(h) if a.func == "hist" => Value::Object(
            h.into_iter()
                .map(|(b, n)| (b.to_string(), Value::from(n)))
                .collect(),
        ),
        Acc::Hist(h) => {
            let p = a.func[1..].parse::<f64>().unwrap_or(50.0) / 100.0;
            percentile(&h, p).map_or(Value::Null, Value::from)
        }
    }
}

/// Aggregates: groups added up across workers, in the order first seen (as the current engine's dict).
fn merge_groups(c: &Compiled, partials: &[Partial]) -> Vec<Vec<Value>> {
    let ng = c.groups.len();
    let mut groups: Groups<Vec<Acc>> = Groups::new();
    for p in partials {
        let idx = column_index(p);
        for r in &p.rows {
            let col = |name: &str| idx.get(name).map_or(Value::Null, |&j| r[j].clone());
            let accs = groups.slot((0..ng).map(|g| col(&format!("g{g}"))).collect(), || fresh_accs(c));
            add_row(accs, &col);
        }
        for (k, rows) in &p.histograms {
            for r in rows {
                if let Acc::Hist(h) = &mut groups.slot(r[..ng].to_vec(), || fresh_accs(c))[*k] {
                    *h.entry(i(&r[ng])).or_insert(0) += i(&r[ng + 1]);
                }
            }
        }
    }
    stitch_increases(c, partials, &mut groups);
    groups
        .order
        .into_iter()
        .map(|(mut out, accs)| {
            out.extend(c.aggs.iter().zip(accs).map(|(a, acc)| finish(a, acc)));
            out
        })
        .collect()
}

/// Orders by the first aggregate (stable: ties keep the order groups were first seen), empty values
/// last either way, then cuts to the query's limit (default 100).
fn order_and_cut(q: &Query, first: usize, rows: &mut Vec<Vec<Value>>) {
    let sortable = |v: &Value| v.as_f64().unwrap_or(0.0);
    let desc = q.order.as_deref().unwrap_or("desc") == "desc";
    rows.sort_by(|a, b| {
        let (x, y) = (&a[first], &b[first]);
        let (kx, ky) = ((x.is_null(), sortable(x)), (y.is_null(), sortable(y)));
        let ord = if desc {
            (!ky.0, ky.1).partial_cmp(&(!kx.0, kx.1))
        } else {
            kx.partial_cmp(&ky)
        };
        ord.unwrap_or(std::cmp::Ordering::Equal)
    });
    rows.truncate(
        usize::try_from(q.limit.unwrap_or(100))
            .unwrap_or(0)
            .min(row_cap(q)),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_uses_bucket_middles() {
        let h: BTreeMap<i64, i64> = [(HIST_NONPOSITIVE, 1), (10, 1), (20, 2)].into_iter().collect();
        assert_eq!(percentile(&h, 0.25), Some(0.0));
        assert!((percentile(&h, 0.5).unwrap() - HIST_BASE.powf(10.5)).abs() < 1e-9);
        assert!((percentile(&h, 1.0).unwrap() - HIST_BASE.powf(20.5)).abs() < 1e-9);
        assert_eq!(percentile(&BTreeMap::new(), 0.5), None);
    }
}
