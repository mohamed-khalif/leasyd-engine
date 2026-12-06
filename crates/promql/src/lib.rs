//! `PromQL` over all signals, evaluated on the engine's JSON queries, as the current engine's
//! `promql.py` (its docstring lists what is supported):
//!
//! - metrics by name (`http_server_requests_total`, `{"http.server.requests"}`; `_total` optional;
//!   `<histogram>_count` / `_sum` / `_bucket`);
//! - `leasyd.logs` and `leasyd.spans` (one per record: `rate()` is records per second) and
//!   `leasyd.span.duration` (for `histogram_quantile`);
//! - labels are attributes and resource attributes by name, plus `service_name`, and for spans
//!   `span_name`, `span_kind`, `status_code`, for logs `severity_text`, `severity_number`,
//!   `severity_range`.
//!
//! `parse` reads a query, `source` maps selectors and labels to engine queries, `eval` evaluates.

#![allow(
    clippy::many_single_char_names,
    clippy::similar_names,
    reason = "arithmetic ported line for line from the current engine reads best with its short names"
)]

pub mod eval;
pub mod parse;
pub mod source;

use std::future::Future;

use leasyd_query::QueryError;
use leasyd_query::counters::py_float;
use serde_json::{Value, json};

/// A query `PromQL` can't answer (bad syntax, unsupported, too big): a bad query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromQLError(pub String);

impl std::fmt::Display for PromQLError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PromQLError {}

impl From<PromQLError> for QueryError {
    fn from(e: PromQLError) -> Self {
        QueryError::Bad(e.0)
    }
}

/// Where `PromQL`'s engine queries run.
pub trait Engine: Sync {
    /// Answers one JSON query (as `{columns, rows, truncated, stats}`).
    fn run(&self, q: Value) -> impl Future<Output = Result<Value, QueryError>> + Send;

    /// The tenant's synthetic runs excluded by hand (for `check_excluded=""`).
    fn excluded_runs(&self) -> impl Future<Output = Result<Vec<String>, QueryError>> + Send {
        async { Ok(Vec::new()) }
    }
}

/// A number as Prometheus' API writes it (as the current engine: `NaN`, `+Inf`, whole numbers
/// without a decimal point below 1e15, else Python's shortest form).
#[must_use]
pub fn fmt_number(x: f64) -> String {
    if x.is_nan() {
        return "NaN".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "+Inf" } else { "-Inf" }.into();
    }
    if x.fract() == 0.0 && x.abs() < 1e15 {
        #[allow(clippy::cast_possible_truncation, reason = "whole and below 1e15")]
        return (x as i64).to_string();
    }
    py_float(x)
}

fn stats_json(s: eval::Stats) -> Value {
    json!({"engine_queries": s.engine_queries, "bytes": s.bytes})
}

/// A range query -> the Prometheus API's matrix (a scalar as a matrix of one series).
///
/// # Errors
/// A bad query, or the engine failing.
pub async fn query_range<E: Engine>(
    engine: &E,
    tenant: &str,
    text: &str,
    start: i64,
    end: i64,
    step: i64,
) -> Result<Value, QueryError> {
    if step < 10 || step % 10 != 0 {
        return Err(PromQLError("step must be a multiple of 10 seconds".into()).into());
    }
    let (start, end) = (start.div_euclid(step) * step, end.div_euclid(step) * step);
    if end < start {
        return Err(PromQLError("end is before start".into()).into());
    }
    let ast = parse::parse(text)?;
    let ev = eval::Evaluator::new(engine, tenant, start, end, step)?;
    let v = match ev.eval(&ast, None).await? {
        eval::Val::Vector(v) => v,
        eval::Val::Scalar(s) => [(eval::Labels::new(), s)].into_iter().collect(),
    };
    let mut series: Vec<(&eval::Labels, &eval::Series)> = v.iter().collect();
    series.sort_by(|a, b| a.0.cmp(b.0));
    let result: Vec<Value> = series
        .into_iter()
        .map(|(lab, vals)| {
            let values: Vec<Value> = ev
                .times
                .iter()
                .zip(vals)
                .filter_map(|(t, x)| x.map(|x| json!([t, fmt_number(x)])))
                .collect();
            json!({"metric": lab, "values": values})
        })
        .collect();
    let stats = ev.stats.lock().map(|s| *s).unwrap_or_default();
    Ok(
        json!({"status": "success", "data": {"resultType": "matrix", "result": result}, "stats": stats_json(stats)}),
    )
}

/// An instant query -> the Prometheus API's vector (or scalar).
///
/// # Errors
/// A bad query, or the engine failing.
pub async fn query_instant<E: Engine>(
    engine: &E,
    tenant: &str,
    text: &str,
    at: i64,
) -> Result<Value, QueryError> {
    let at = at.div_euclid(10) * 10;
    let ast = parse::parse(text)?;
    let ev = eval::Evaluator::new(engine, tenant, at, at, 60)?;
    let value = ev.eval(&ast, None).await?;
    let stats = stats_json(ev.stats.lock().map(|s| *s).unwrap_or_default());
    match value {
        eval::Val::Scalar(s) => Ok(json!({"status": "success", "data": {"resultType": "scalar",
            "result": [at, s.first().copied().flatten().map(fmt_number)]}, "stats": stats})),
        eval::Val::Vector(v) => {
            let mut series: Vec<(&eval::Labels, &eval::Series)> = v.iter().collect();
            series.sort_by(|a, b| a.0.cmp(b.0));
            let result: Vec<Value> = series
                .into_iter()
                .filter_map(|(lab, vals)| {
                    vals.first()
                        .copied()
                        .flatten()
                        .map(|x| json!({"metric": lab, "value": [at, fmt_number(x)]}))
                })
                .collect();
            Ok(
                json!({"status": "success", "data": {"resultType": "vector", "result": result}, "stats": stats}),
            )
        }
    }
}
