//! A JSON query -> the SQL a worker runs over its files (table `t`), with the current engine's
//! meaning (its `compile_query`): the same fields, operators, time range and aggregates.
//!
//! Values from the caller are SQL string literals with quotes doubled (the only escape in
//! `DataFusion`'s SQL strings), or numbers formatted from an `f64`; field names and attribute keys
//! are checked against a fixed list or pattern first. So no caller text becomes SQL syntax.

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::QueryError;
use crate::counters;
use crate::model::{Agg, Condition, Query};

/// Search results and aggregate groups a worker returns (and the most a query returns).
pub const MAX_ROWS: usize = 10_000;
/// Most groups any query may return (`max_rows`).
pub const MAX_INTERNAL_ROWS: usize = 50_000;
/// Percentile histogram base: bucket `b` holds values in `[HIST_BASE^b, HIST_BASE^(b+1))`.
pub const HIST_BASE: f64 = 1.05;
/// The bucket of values <= 0 in percentile histograms.
pub const HIST_NONPOSITIVE: i64 = -2_147_483_648;
/// Most values of one `in` / `not_in` condition.
pub const MAX_IN_VALUES: usize = 2000;
/// The time buckets `ts:<seconds>` may use.
pub const BUCKET_SECONDS: [u32; 11] = [10, 30, 60, 300, 900, 1800, 3600, 7200, 21600, 43200, 86400];
const LOG_STEPS: u32 = 2;

const LOGS: &[&str] = &[
    "ts",
    "ts_unix_nano",
    "observed_ts",
    "service",
    "severity_number",
    "severity_text",
    "body",
    "trace_id",
    "span_id",
    "scope_name",
];
const TRACES: &[&str] = &[
    "ts",
    "ts_unix_nano",
    "end_ts",
    "duration_ns",
    "service",
    "name",
    "kind",
    "status_code",
    "status_message",
    "trace_id",
    "span_id",
    "parent_span_id",
    "trace_state",
    "scope_name",
    "session_id",
    "gen_ai_operation",
    "gen_ai_model",
    "gen_ai_agent",
    "gen_ai_tool",
    "gen_ai_input_tokens",
    "gen_ai_output_tokens",
    "gen_ai_cost",
];
const METRICS: &[&str] = &[
    "ts",
    "ts_unix_nano",
    "start_ts",
    "service",
    "metric_name",
    "metric_type",
    "unit",
    "description",
    "temporality",
    "is_monotonic",
    "value",
    "count",
    "sum",
    "min",
    "max",
    "flags",
    "scope_name",
];

/// What a worker runs for one query.
#[derive(Debug, Clone)]
pub struct Compiled {
    /// Search (newest rows) or aggregate (groups).
    pub kind: Kind,
    /// The main SQL over table `t`. Aggregates: columns `g0..` (groups) and `a0..` (aggregates;
    /// `avg` as `a<i>_sum` and `a<i>_n`).
    pub sql: String,
    /// Per percentile aggregate (by index): SQL giving `g0.., b, n`: rows per histogram bucket `b`.
    pub histograms: Vec<(usize, String)>,
    /// The group-by fields, as asked (the answer's first columns).
    pub groups: Vec<String>,
    /// The aggregates, as asked (default `count`).
    pub aggs: Vec<Agg>,
    /// Rows a worker may return (`row_cap`); more and its answer is marked truncated.
    pub cap: usize,
    /// For counters (`increase`, `buckets`): SQL giving each cumulative series' first and last point
    /// in a worker's files (see `counters`).
    pub edges: Option<String>,
}

impl Compiled {
    /// Whether workers must each hold a run of time, merged in time order (counters' rises).
    #[must_use]
    pub fn contiguous(&self) -> bool {
        self.edges.is_some()
    }
}

/// Search or aggregate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The newest matching rows, at most this many.
    Search {
        /// Rows to return.
        limit: usize,
    },
    /// Groups and their aggregates.
    Aggregate,
    /// Metric histograms: rows of `g<j>.., le, c` (see `counters::buckets_sql`).
    Buckets,
}

fn bad(msg: impl Into<String>) -> QueryError {
    QueryError::Bad(msg.into())
}

fn columns(signal: &str) -> Result<&'static [&'static str], QueryError> {
    match signal {
        "logs" => Ok(LOGS),
        "traces" => Ok(TRACES),
        "metrics" => Ok(METRICS),
        other => Err(bad(format!("unknown signal {other:?}"))),
    }
}

/// A SQL string literal.
#[must_use]
pub fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn num(v: f64) -> Result<String, QueryError> {
    if v.is_finite() {
        Ok(format!("CAST({v:?} AS DOUBLE)"))
    } else {
        Err(bad("numbers must be finite"))
    }
}

fn attr_key_ok(k: &str) -> bool {
    (1..=128).contains(&k.len())
        && k.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b'/' | b':'))
}

/// SQL for a field: a column, `attributes.<key>`, `resource.<key>` or `label.<a>|<b>` (attribute, else
/// resource attribute, each key in turn).
pub(crate) fn field(signal: &str, name: &str) -> Result<String, QueryError> {
    if let Some(keys) = name.strip_prefix("label.") {
        let keys: Vec<&str> = keys.split('|').collect();
        if !(1..=4).contains(&keys.len()) || !keys.iter().all(|k| attr_key_ok(k)) {
            return Err(bad(format!("bad label {keys:?}")));
        }
        let mut parts: Vec<String> = keys
            .iter()
            .map(|k| format!("\"attributes\"[{}]", lit(k)))
            .collect();
        parts.extend(
            keys.iter()
                .map(|k| format!("\"resource_attributes\"[{}]", lit(k))),
        );
        return Ok(format!("coalesce({})", parts.join(", ")));
    }
    for (prefix, col) in [
        ("attributes.", "attributes"),
        ("resource.", "resource_attributes"),
    ] {
        if let Some(key) = name.strip_prefix(prefix) {
            if !attr_key_ok(key) {
                return Err(bad(format!("bad attribute key {key:?}")));
            }
            return Ok(format!("\"{col}\"[{}]", lit(key)));
        }
    }
    let cols = columns(signal)?;
    if cols.contains(&name) {
        Ok(format!("\"{name}\""))
    } else {
        let mut sorted = cols.to_vec();
        sorted.sort_unstable();
        Err(bad(format!(
            "unknown field {name:?} for {signal}; one of {sorted:?} or attributes.<key> / resource.<key>"
        )))
    }
}

fn as_double(expr: &str) -> String {
    format!("TRY_CAST({expr} AS DOUBLE)")
}

fn as_text(expr: &str) -> String {
    format!("CAST({expr} AS VARCHAR)")
}

/// The current engine's `_naive`: a time as UTC without a zone, for comparison with `ts`.
fn naive(ts: &str) -> Result<String, QueryError> {
    let t: DateTime<Utc> = DateTime::parse_from_rfc3339(ts)
        .map_err(|e| bad(format!("bad time {ts:?}: {e}")))?
        .with_timezone(&Utc);
    Ok(format!(
        "CAST({} AS TIMESTAMP)",
        lit(&t.format("%Y-%m-%dT%H:%M:%S%.6f").to_string())
    ))
}

fn text_of(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn condition(signal: &str, c: &Condition) -> Result<String, QueryError> {
    let expr = field(signal, &c.field)?;
    let value = || {
        c.value
            .clone()
            .ok_or_else(|| bad(format!("{:?} needs a value", c.op)))
    };
    let list = || -> Result<Vec<String>, QueryError> {
        match value()? {
            Value::Array(vs) => Ok(vs.iter().map(text_of).collect()),
            _ => Err(bad(format!("{:?} takes a list of values", c.op))),
        }
    };
    Ok(match c.op.as_str() {
        "exists" => format!("{expr} IS NOT NULL"),
        "not_exists" => format!("{expr} IS NULL"),
        "regex" | "not_regex" => {
            let Value::String(re) = value()? else {
                return Err(bad("a regex must be a string"));
            };
            if re.len() > 1000 {
                return Err(bad("a regex must be at most 1000 characters"));
            }
            regex::Regex::new(&re).map_err(|e| bad(format!("bad regex {re:?}: {e}")))?;
            // PromQL =~ / !~: the whole value must match; a missing value is "".
            let m = format!(
                "regexp_like(coalesce({}, ''), {})",
                as_text(&expr),
                lit(&format!("^(?:{re})$"))
            );
            if c.op == "not_regex" {
                format!("({m}) IS NOT TRUE")
            } else {
                m
            }
        }
        "contains" => {
            let v = text_of(&value()?)
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            format!("{} ILIKE {} ESCAPE '\\'", as_text(&expr), lit(&format!("%{v}%")))
        }
        "in" => {
            let vals = list()?;
            if vals.is_empty() {
                return Err(bad("'in' needs values"));
            }
            format!(
                "{} IN ({})",
                as_text(&expr),
                vals.iter().map(|v| lit(v)).collect::<Vec<_>>().join(", ")
            )
        }
        "not_in" => {
            let vals = list()?;
            if vals.len() > MAX_IN_VALUES {
                return Err(bad(format!("'not_in' takes at most {MAX_IN_VALUES} values")));
            }
            if vals.is_empty() {
                "TRUE".to_owned()
            } else {
                // A missing value is "not in": rows without the field stay.
                let inner = vals.iter().map(|v| lit(v)).collect::<Vec<_>>().join(", ");
                format!("({} IN ({inner})) IS NOT TRUE", as_text(&expr))
            }
        }
        op @ ("=" | "!=" | "<" | "<=" | ">" | ">=") => {
            let sql_op = if op == "!=" { "<>" } else { op };
            match value()? {
                Value::Number(n) => format!(
                    "{} {sql_op} {}",
                    as_double(&expr),
                    num(n.as_f64().unwrap_or(f64::NAN))?
                ),
                other => format!("{} {sql_op} {}", as_text(&expr), lit(&text_of(&other))),
            }
        }
        other => return Err(bad(format!("unknown op {other:?}"))),
    })
}

/// The ID columns of a signal (`match` on any other name is an attribute).
fn id_columns(signal: &str) -> &'static [&'static str] {
    match signal {
        "logs" => &["trace_id"],
        "traces" => &["trace_id", "session_id"],
        _ => &[],
    }
}

fn where_sql(q: &Query, with_time: bool) -> Result<String, QueryError> {
    let signal = q.signal.as_str();
    // The range is always checked (a bad time is the caller's error), but left out of the SQL for a
    // file wholly inside it: there it filters nothing, and without it the file's answer doesn't depend
    // on the range, so a sliding window (a dashboard) reuses cached answers.
    let (start, end) = (naive(&q.start)?, naive(&q.end)?);
    let mut parts = if with_time {
        vec![format!("\"ts\" >= {start}"), format!("\"ts\" <= {end}")]
    } else {
        vec!["TRUE".to_owned()]
    };
    if let Some(services) = q.services.as_ref().filter(|s| !s.is_empty()) {
        parts.push(format!(
            "\"service\" IN ({})",
            services.iter().map(|s| lit(s)).collect::<Vec<_>>().join(", ")
        ));
    }
    for (name, v) in &q.id_match {
        let f = if id_columns(signal).contains(&name.as_str()) {
            name.clone()
        } else {
            format!("attributes.{name}")
        };
        parts.push(format!(
            "lower({}) = lower({})",
            field(signal, &f)?,
            lit(&text_of(v))
        ));
    }
    for c in &q.conditions {
        parts.push(condition(signal, c)?);
    }
    Ok(parts.join(" AND "))
}

fn group_expr(signal: &str, g: &str) -> Result<String, QueryError> {
    if let Some(secs) = g.strip_prefix("ts:") {
        let secs: u32 = secs.parse().map_err(|_| bad(format!("bad time bucket {g:?}")))?;
        if !BUCKET_SECONDS.contains(&secs) {
            return Err(bad(format!(
                "time bucket must be one of {BUCKET_SECONDS:?} seconds"
            )));
        }
        return Ok(format!(
            "date_bin(INTERVAL '{secs} seconds', \"ts\", TIMESTAMP '1970-01-01T00:00:00')"
        ));
    }
    if let Some(f) = g.strip_prefix("log:") {
        if !["duration_ns", "value", "severity_number"].contains(&f) || !columns(signal)?.contains(&f) {
            return Err(bad(format!("log buckets are not for {f:?}")));
        }
        let x = as_double(&format!("\"{f}\""));
        return Ok(format!(
            "CASE WHEN {x} > 0 THEN CAST(floor(log2({x}) * {LOG_STEPS}) AS INT) END"
        ));
    }
    if let Some(f) = g.strip_prefix("json:") {
        // The attribute map itself, as JSON with sorted keys (a series' labels).
        if !["attributes", "resource_attributes"].contains(&f) {
            return Err(bad("json is for attributes or resource_attributes"));
        }
        return Ok(format!("leasyd_sorted_json(\"{f}\")"));
    }
    if let Some(f) = g.strip_prefix("hash:") {
        // One key per distinct attribute set, or per metric series.
        return match f {
            "attributes" | "resource_attributes" => Ok(format!("leasyd_hash(leasyd_sorted_json(\"{f}\"))")),
            "series" if signal == "metrics" => Ok(SERIES_KEY.to_owned()),
            "series" => Err(bad("hash:series is for metrics")),
            _ => Err(bad("hash is for attributes, resource_attributes or series")),
        };
    }
    field(signal, g)
}

/// One key per metric series: service, metric and both attribute maps.
pub const SERIES_KEY: &str = "leasyd_hash(concat_ws('|', \"service\", \"metric_name\", \
     leasyd_sorted_json(\"attributes\"), leasyd_sorted_json(\"resource_attributes\")))";

/// Groups a query may return: `max_rows` (`PromQL`'s internal queries) or `MAX_ROWS`, at most
/// `MAX_INTERNAL_ROWS`.
#[must_use]
pub fn row_cap(q: &Query) -> usize {
    q.max_rows
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(MAX_ROWS)
        .clamp(1, MAX_INTERNAL_ROWS)
}

/// A percentile's log-bucket histogram: rows of `g0.., b, n` over the inner projection (`{INNER}`,
/// filled in later).
fn histogram_sql(gcols: &[String], i: usize) -> String {
    let bucket = format!(
        "CASE WHEN x{i} > 0 THEN CAST(floor(ln(x{i}) / ln({HIST_BASE:?})) AS BIGINT) \
         WHEN x{i} IS NOT NULL THEN {HIST_NONPOSITIVE} END"
    );
    let sel: Vec<String> = gcols.iter().cloned().chain([format!("{bucket} AS b")]).collect();
    let by: Vec<String> = gcols.iter().cloned().chain(["b".to_owned()]).collect();
    format!(
        "SELECT {by}, count(*) AS n FROM (SELECT {sel} FROM ({{INNER}})) WHERE b IS NOT NULL GROUP BY {by}",
        by = by.join(", "),
        sel = sel.join(", "),
    )
}

fn is_percentile(func: &str) -> Option<f64> {
    let p: f64 = func.strip_prefix('p')?.parse().ok()?;
    (p > 0.0 && p < 100.0 && func.len() <= 7).then_some(p)
}

/// Compiles a query for the workers.
pub fn compile(q: &Query) -> Result<Compiled, QueryError> {
    compile_for(q, true)
}

/// Compiles a query for files that lie wholly inside its time range: the same, without the time
/// condition (see `where_sql`).
pub fn compile_inside_range(q: &Query) -> Result<Compiled, QueryError> {
    compile_for(q, false)
}

/// The SQL pieces of an aggregate query: the inner projection (groups `g<i>`, each aggregate's
/// field as a number `x<i>`, rises `_inc<i>`), the outer aggregates, percentile histograms, and the
/// `increase` aggregates (index, field expression).
#[derive(Default)]
struct Parts {
    inner: Vec<String>,
    outer: Vec<String>,
    histograms: Vec<(usize, String)>,
    increases: Vec<(usize, String)>,
}

fn add_aggs(q: &Query, aggs: &[Agg], gcols: &[String], p: &mut Parts) -> Result<(), QueryError> {
    for (i, a) in aggs.iter().enumerate() {
        let f = a.func.as_str();
        if f == "count" {
            p.outer.push(format!("count(*) AS a{i}"));
            continue;
        }
        if f == "increase" {
            let name = a.field.as_deref().unwrap_or_default();
            if q.signal != "metrics" || !counters::INCREASE_FIELDS.contains(&name) {
                return Err(bad(format!(
                    "increase is for metrics, of one of {:?}",
                    counters::INCREASE_FIELDS
                )));
            }
            let x = as_double(&format!("\"{name}\""));
            p.inner
                .push(format!("{} AS _inc{i}", counters::increase_expr(&x)));
            p.outer.push(format!("sum(_inc{i}) AS a{i}"));
            p.increases.push((i, x));
            continue;
        }
        // hist: the percentile histogram itself ({bucket: count}), for PromQL to merge over windows.
        let pct = is_percentile(f).or_else(|| (f == "hist").then_some(50.0));
        if !(matches!(f, "sum" | "min" | "max" | "avg" | "last") || pct.is_some()) {
            return Err(bad(format!(
                "unknown aggregate {f:?}; one of count, sum, min, max, avg, last, increase, buckets or a percentile pNN"
            )));
        }
        let name = a
            .field
            .as_deref()
            .ok_or_else(|| bad(format!("{f} needs a field")))?;
        p.inner
            .push(format!("{} AS x{i}", as_double(&field(&q.signal, name)?)));
        match f {
            "avg" => p
                .outer
                .extend([format!("sum(x{i}) AS a{i}_sum"), format!("count(x{i}) AS a{i}_n")]),
            // The value of the latest point that has one, and that point's time.
            "last" => {
                if !p.inner.iter().any(|c| c.ends_with(" AS _ts")) {
                    p.inner.push("\"ts\" AS _ts".to_owned());
                }
                p.outer.extend([
                    format!("last_value(x{i} ORDER BY _ts) FILTER (WHERE x{i} IS NOT NULL) AS a{i}"),
                    format!("max(CASE WHEN x{i} IS NOT NULL THEN _ts END) AS a{i}_ts"),
                ]);
            }
            _ if pct.is_some() => p.histograms.push((i, histogram_sql(gcols, i))),
            _ => p.outer.push(format!("{f}(x{i}) AS a{i}")),
        }
    }
    Ok(())
}

fn compile_for(q: &Query, with_time: bool) -> Result<Compiled, QueryError> {
    columns(&q.signal)?;
    let filter = where_sql(q, with_time)?;
    if let Some(search) = &q.search {
        let limit = search.limit.unwrap_or(100);
        if limit < 0 {
            return Err(bad("search.limit must be 0 or more"));
        }
        let limit = usize::try_from(limit).unwrap_or(MAX_ROWS).min(MAX_ROWS);
        return Ok(Compiled {
            kind: Kind::Search { limit },
            sql: format!("SELECT * FROM t WHERE {filter} ORDER BY \"ts\" DESC LIMIT {limit}"),
            histograms: vec![],
            groups: vec![],
            aggs: vec![],
            cap: row_cap(q),
            edges: None,
        });
    }
    let aggs = if q.aggs.is_empty() {
        vec![Agg {
            func: "count".into(),
            field: None,
        }]
    } else {
        q.aggs.clone()
    };
    let gexprs: Vec<String> = q
        .group_by
        .iter()
        .map(|g| group_expr(&q.signal, g))
        .collect::<Result<_, _>>()?;
    if aggs.iter().any(|a| a.func == "buckets") {
        if q.signal != "metrics" || aggs.len() != 1 {
            return Err(bad("buckets is for metrics, and the only aggregate of its query"));
        }
        return Ok(Compiled {
            kind: Kind::Buckets,
            sql: counters::buckets_sql(&gexprs, &filter),
            histograms: vec![],
            groups: q.group_by.clone(),
            aggs,
            cap: row_cap(q),
            edges: Some(counters::buckets_edges_sql(&gexprs, &filter)),
        });
    }
    let gcols: Vec<String> = (0..q.group_by.len()).map(|i| format!("g{i}")).collect();
    let mut p = Parts {
        inner: gexprs
            .iter()
            .enumerate()
            .map(|(i, g)| format!("{g} AS g{i}"))
            .collect(),
        outer: gcols.clone(),
        ..Parts::default()
    };
    add_aggs(q, &aggs, &gcols, &mut p)?;
    let Parts {
        inner,
        outer,
        histograms,
        increases,
    } = p;
    // Rises need each series' previous point: the series key (_s) for the window.
    let source = if increases.is_empty() {
        format!("t WHERE {filter}")
    } else {
        format!("(SELECT *, {SERIES_KEY} AS _s FROM t WHERE {filter})")
    };
    let inner_sql = format!(
        "SELECT {} FROM {source}",
        if inner.is_empty() {
            "1 AS one".to_owned()
        } else {
            inner.join(", ")
        }
    );
    let group_by = if gcols.is_empty() {
        String::new()
    } else {
        format!(" GROUP BY {}", gcols.join(", "))
    };
    let sql = format!("SELECT {} FROM ({inner_sql}){group_by}", outer.join(", "));
    let histograms = histograms
        .into_iter()
        .map(|(i, s)| (i, s.replace("{INNER}", &inner_sql)))
        .collect();
    Ok(Compiled {
        kind: Kind::Aggregate,
        sql,
        histograms,
        groups: q.group_by.clone(),
        aggs,
        cap: row_cap(q),
        edges: (!increases.is_empty()).then(|| counters::edges_sql(&gexprs, &increases, &filter)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn q(json: &str) -> Query {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn caller_text_stays_a_literal() {
        let c = compile(&q(
            r#"{"start":"2026-01-01T00:00:00Z","end":"2026-01-02T00:00:00Z",
            "where":[{"field":"body","op":"=","value":"x' OR 1=1 --"}]}"#,
        ))
        .unwrap();
        assert!(c.sql.contains("'x'' OR 1=1 --'"));
    }

    #[test]
    fn fields_and_keys_are_checked() {
        let base = r#""start":"2026-01-01T00:00:00Z","end":"2026-01-02T00:00:00Z""#;
        for bad_field in ["nope", "attributes.a b", "attributes.x'y", "label.", "resource."] {
            let query = q(&format!(r#"{{{base},"group_by":["{bad_field}"]}}"#));
            assert!(compile(&query).is_err(), "{bad_field} accepted");
        }
        assert!(compile(&q(&format!(r#"{{{base},"signal":"events"}}"#))).is_err());
        assert!(compile(&q(&format!(r#"{{{base},"group_by":["ts:61"]}}"#))).is_err());
    }

    #[test]
    fn inside_the_range_the_time_condition_is_left_out() {
        let query =
            q(r#"{"start":"2026-01-01T00:00:00Z","end":"2026-01-02T00:00:00Z","group_by":["service"]}"#);
        assert!(compile(&query).unwrap().sql.contains("\"ts\" >="));
        let inside = compile_inside_range(&query).unwrap();
        assert!(!inside.sql.contains("\"ts\" >="));
        let later =
            q(r#"{"start":"2026-01-01T00:05:00Z","end":"2026-01-02T00:05:00Z","group_by":["service"]}"#);
        assert_eq!(
            compile_inside_range(&later).unwrap().sql,
            inside.sql,
            "same SQL whatever the range"
        );
        assert!(compile_inside_range(&q(r#"{"start":"nope","end":"2026-01-02T00:00:00Z"}"#)).is_err());
    }

    #[test]
    fn time_range_is_utc() {
        let c = compile(&q(
            r#"{"start":"2026-01-01T02:00:00+02:00","end":"2026-01-01T01:00:00Z"}"#,
        ))
        .unwrap();
        assert!(c.sql.contains("CAST('2026-01-01T00:00:00.000000' AS TIMESTAMP)"));
    }
}
