//! Counters and histograms over time, as the current engine computes them:
//!
//! - `increase` of a metric column (`value`, `count` or `sum`): how much a counter rose. A delta point
//!   counts as it is; a cumulative point counts its rise since the series' previous point (a drop
//!   means the counter restarted from zero, so the whole value counts). A series' first point has
//!   no previous point and counts nothing.
//! - `buckets` (metric histograms): per group, `{le: count}` of measurements per bucket, with the
//!   same rules per bucket (fewer measurements in total, or other bounds, means a restart).
//!
//! A series' points can be split between workers (and files). Each worker therefore also returns
//! its **edges**, every cumulative series' first and last point; merging adds the rise between one
//! worker's last point and the next worker's first, which neither worker sees. For this, workers
//! hold runs of time (`plan::plan_chunks_contiguous`) and their answers are merged in time order.

use std::collections::{BTreeMap, HashMap};

use serde_json::Value;

use crate::compile::SERIES_KEY;

/// Metric `temporality`: a delta point (OTLP `AggregationTemporality`).
pub const DELTA: i32 = 1;
/// Metric `temporality`: a cumulative point.
pub const CUMULATIVE: i32 = 2;
/// The metric columns whose rise `increase` can take.
pub const INCREASE_FIELDS: [&str; 3] = ["value", "count", "sum"];

/// SQL: how much the counter `x` rose at each point (NULL for gauges and a series' first point).
/// Needs the series key as `_s`.
#[must_use]
pub fn increase_expr(x: &str) -> String {
    let prev = format!("lag({x}) OVER (PARTITION BY _s ORDER BY \"ts\")");
    format!(
        "CASE WHEN \"temporality\" = {DELTA} THEN {x} \
         WHEN \"temporality\" = {CUMULATIVE} THEN CASE WHEN {prev} IS NULL THEN NULL \
         WHEN {x} >= {prev} THEN {x} - {prev} ELSE {x} END END"
    )
}

/// The earliest non-empty value of `expr` (by time).
fn first(expr: &str, name: &str) -> String {
    format!("first_value({expr} ORDER BY \"ts\") FILTER (WHERE {expr} IS NOT NULL) AS {name}")
}

/// The latest non-empty value of `expr` (by time).
fn last(expr: &str, name: &str) -> String {
    format!("last_value({expr} ORDER BY \"ts\") FILTER (WHERE {expr} IS NOT NULL) AS {name}")
}

fn edges_over(groups: &[String], values: Vec<String>, filter: &str) -> String {
    let mut cols = vec![
        "_s AS s".to_owned(),
        "min(\"ts\") AS first_ts".to_owned(),
        "max(\"ts\") AS last_ts".to_owned(),
    ];
    cols.extend(groups.iter().enumerate().map(|(j, g)| first(g, &format!("g{j}"))));
    cols.extend(values);
    format!(
        "SELECT {} FROM (SELECT *, {SERIES_KEY} AS _s FROM t WHERE {filter} AND \"temporality\" = {CUMULATIVE}) GROUP BY _s",
        cols.join(", ")
    )
}

/// SQL: each cumulative series' first and last point in a worker's files (`s`, `first_ts`,
/// `last_ts`, its groups `g<j>` at its first point, and per increase aggregate `f<i>` / `l<i>`).
#[must_use]
pub fn edges_sql(groups: &[String], increases: &[(usize, String)], filter: &str) -> String {
    let values = increases
        .iter()
        .flat_map(|(i, x)| [first(x, &format!("f{i}")), last(x, &format!("l{i}"))])
        .collect();
    edges_over(groups, values, filter)
}

/// SQL for a `buckets` query: rows of `g<j>.., le, c` (`le` a bucket's upper bound, NULL for the
/// last bucket, `+Inf`; `c` the measurements in it).
#[must_use]
pub fn buckets_sql(groups: &[String], filter: &str) -> String {
    let g: Vec<String> = (0..groups.len()).map(|j| format!("g{j}")).collect();
    let gsel = groups.iter().enumerate().fold(String::new(), |mut out, (j, x)| {
        use std::fmt::Write;
        let _ = write!(out, "{x} AS g{j}, ");
        out
    });
    let gl = |tail: &str| {
        if g.is_empty() {
            tail.to_owned()
        } else {
            format!("{}, {tail}", g.join(", "))
        }
    };
    let w = "OVER (PARTITION BY _s ORDER BY \"ts\")";
    format!(
        "WITH p AS (SELECT {gsel}\"temporality\" AS tmp, \"bucket_counts\" AS bc, \"explicit_bounds\" AS eb, \
                \"count\" AS n, lag(\"bucket_counts\") {w} AS pbc, lag(\"explicit_bounds\") {w} AS peb, \
                lag(\"count\") {w} AS pn \
             FROM (SELECT *, {SERIES_KEY} AS _s FROM t WHERE {filter} AND \"bucket_counts\" IS NOT NULL)), \
         e AS (SELECT *, unnest(range(1, CAST(array_length(bc) AS BIGINT) + 1)) AS i FROM p), \
         r AS (SELECT {rsel}, \
                CASE WHEN i <= coalesce(CAST(array_length(eb) AS BIGINT), 0) THEN eb[i] END AS le, \
                CASE WHEN tmp = {DELTA} THEN CAST(bc[i] AS BIGINT) \
                     WHEN tmp = {CUMULATIVE} THEN CASE WHEN pbc IS NULL THEN NULL \
                          WHEN n >= pn AND eb IS NOT DISTINCT FROM peb AND array_length(pbc) = array_length(bc) \
                          THEN CAST(bc[i] AS BIGINT) - CAST(pbc[i] AS BIGINT) \
                          ELSE CAST(bc[i] AS BIGINT) END END AS c \
             FROM e) \
         SELECT {sel}, sum(c) AS c FROM r WHERE c IS NOT NULL GROUP BY {sel}",
        rsel = gl("1 AS one"),
        sel = gl("le"),
    )
}

/// SQL: a `buckets` query's edges (`f0`/`l0` bucket counts, `fb0`/`lb0` bounds, `fn0`/`ln0` totals).
#[must_use]
pub fn buckets_edges_sql(groups: &[String], filter: &str) -> String {
    let values = [
        ("\"bucket_counts\"", "f0", "l0"),
        ("\"explicit_bounds\"", "fb0", "lb0"),
        ("\"count\"", "fn0", "ln0"),
    ]
    .iter()
    .flat_map(|(x, f, l)| [first(x, f), last(x, l)])
    .collect();
    edges_over(
        groups,
        values,
        &format!("{filter} AND \"bucket_counts\" IS NOT NULL"),
    )
}

/// A float as Python writes it (`str(float)`): the shortest digits that read back the same, in
/// plain notation from 1e-4 up to 1e16 (`100.0`, `0.005`), else as `1e-05` / `1.5e+16`.
#[must_use]
pub fn py_float(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf" } else { "-inf" }.into();
    }
    let sci = format!("{x:e}"); // shortest round-trip digits, e.g. "1.5e-3"
    let (mantissa, exp) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let (sign, mantissa) = mantissa.strip_prefix('-').map_or(("", mantissa), |m| ("-", m));
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    if (-4..16).contains(&exp) {
        let n = i32::try_from(digits.len()).unwrap_or(0);
        let point = exp + 1; // digits before the decimal point
        if point <= 0 {
            let zeros = "0".repeat(usize::try_from(-point).unwrap_or(0));
            format!("{sign}0.{zeros}{digits}")
        } else if point >= n {
            let zeros = "0".repeat(usize::try_from(point - n).unwrap_or(0));
            format!("{sign}{digits}{zeros}.0")
        } else {
            let (a, b) = digits.split_at(usize::try_from(point).unwrap_or(0));
            format!("{sign}{a}.{b}")
        }
    } else {
        let (a, b) = digits.split_at(1);
        let frac = if b.is_empty() {
            String::new()
        } else {
            format!(".{b}")
        };
        let esign = if exp < 0 { '-' } else { '+' };
        format!("{sign}{a}{frac}e{esign}{:02}", exp.abs())
    }
}

/// A bucket's upper bound as one spelling (`5.0`, `+Inf`), from a bound or NULL (the last bucket).
#[must_use]
pub fn le_key(bound: &Value) -> String {
    match bound.as_f64() {
        Some(b) if b.is_finite() => py_float(b),
        _ => "+Inf".into(),
    }
}

/// A cumulative counter's rise from `prev` to `x` (a drop means it restarted from zero).
#[must_use]
pub fn rise(x: f64, prev: f64) -> f64 {
    if x >= prev { x - prev } else { x }
}

/// A histogram point: bucket counts, bounds and total count.
pub type HistPoint = (Value, Value, Value);

/// `{le: rise}` between a cumulative histogram's point `last` and the next point `first`.
#[must_use]
pub fn bucket_rise(first: &HistPoint, last: &HistPoint) -> Vec<(String, f64)> {
    let (fb, fe, fnn) = first;
    let (lb, le, ln) = last;
    let Some(fb) = fb.as_array() else {
        return Vec::new();
    };
    let (fnn, ln) = (fnn.as_f64(), ln.as_f64());
    let lb = lb.as_array();
    let restarted = lb.is_none()
        || fnn.is_none()
        || ln.is_none()
        || fnn < ln
        || fe != le
        || lb.is_some_and(|l| l.len() != fb.len());
    let bounds = fe.as_array();
    fb.iter()
        .enumerate()
        .map(|(i, c)| {
            let key = bounds
                .and_then(|b| b.get(i))
                .map_or_else(|| "+Inf".to_owned(), le_key);
            let c = c.as_f64().unwrap_or(0.0);
            let prev = lb.and_then(|l| l.get(i)).and_then(Value::as_f64).unwrap_or(0.0);
            (key, if restarted { c } else { c - prev })
        })
        .collect()
}

/// A worker's edges, as rows by column name.
pub struct EdgeRows<'a> {
    idx: HashMap<&'a str, usize>,
    rows: &'a [Vec<Value>],
}

impl<'a> EdgeRows<'a> {
    /// Over a partial answer's edges.
    #[must_use]
    pub fn new(columns: &'a [String], rows: &'a [Vec<Value>]) -> Self {
        Self {
            idx: columns.iter().enumerate().map(|(i, c)| (c.as_str(), i)).collect(),
            rows,
        }
    }

    /// Each row, with a getter by column name.
    pub fn each(&self) -> impl Iterator<Item = impl Fn(&str) -> Value + '_> + '_ {
        self.rows
            .iter()
            .map(move |r| move |name: &str| self.idx.get(name).map_or(Value::Null, |&j| r[j].clone()))
    }
}

/// The latest point seen so far per series, while stitching workers in time order.
pub struct Seen<T> {
    last: BTreeMap<String, (String, T)>,
}

impl<T> Default for Seen<T> {
    fn default() -> Self {
        Self {
            last: BTreeMap::new(),
        }
    }
}

impl<T> Seen<T> {
    /// The series' latest point before `first_ts`, if one was seen.
    #[must_use]
    pub fn before(&self, series: &str, first_ts: &str) -> Option<&T> {
        self.last
            .get(series)
            .filter(|(ts, _)| first_ts > ts.as_str())
            .map(|(_, v)| v)
    }

    /// Records the series' latest point in this worker, if later than what was seen.
    pub fn update(&mut self, series: String, last_ts: String, value: T) {
        if self.last.get(&series).is_none_or(|(ts, _)| last_ts > *ts) {
            self.last.insert(series, (last_ts, value));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_are_written_as_python_does() {
        for (x, want) in [
            (100.0, "100.0"),
            (0.005, "0.005"),
            (2.5, "2.5"),
            (0.0, "0.0"),
            (1e-5, "1e-05"),
            (0.0001, "0.0001"),
            (1e16, "1e+16"),
            (1.5e20, "1.5e+20"),
            (123_456_789.0, "123456789.0"),
            (-7.25, "-7.25"),
            (9_999_999_999_999_998.0, "9999999999999998.0"),
        ] {
            assert_eq!(py_float(x), want, "{x}");
        }
    }

    #[test]
    fn a_drop_is_a_restart() {
        assert!((rise(10.0, 4.0) - 6.0).abs() < 1e-12);
        assert!((rise(3.0, 4.0) - 3.0).abs() < 1e-12);
    }
}
