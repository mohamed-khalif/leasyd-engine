//! Summaries (`compact.SUMMARIES`, `compact.summarize()`): small tables made from a compaction's rows,
//! which pages read instead of every record. One file per summary and event hour,
//! `dt=<day>/hour=<HH>/service=all/part-<batch>-000.parquet`, rows in time order.
//!
//! - `svc_1m`: per minute, service and `cloud.platform`: requests (server or consumer spans, or spans
//!   without a parent), their errors and total duration, and the service's details (the first value
//!   seen of each);
//! - `edge_1m`: per minute, calls from one service to another (a span whose parent span, in the same
//!   trace, is another service's), and their errors;
//! - `rum`: the browser script's log records (`telemetry.sdk.name` = `leasyd-rum`).
//!
//! As today, a summary's service names are the files' folder names (`safe_service`: `Shop Web` is
//! `Shop_Web`): the current compaction reads its own files back and `DuckDB` takes `service` from the
//! `service=` folder.

use std::collections::{BTreeMap, HashMap};

use arrow::array::{ArrayRef, RecordBatch};
use leasyd_schema::{Signal, SqlTable};

use crate::bloom::{Bloom, DEFAULT_FPP};
use crate::rows::{Cols, Map, Row};
use crate::write::{
    Written, field_of, i32s, i64s, iso_us, maps, parquet_bytes, safe_service, strings, ts_us,
};

const MINUTE_US: i64 = 60_000_000;

/// A summary row: its time and its single-value columns.
type SumRow = (i64, Vec<ArrayRef>);

/// `cloud.platform` etc. -> the `svc_1m` columns, in order.
const DETAILS: [(&str, &str); 13] = [
    ("namespace", "service.namespace"),
    ("version", "service.version"),
    ("language", "telemetry.sdk.language"),
    ("runtime", "process.runtime.name"),
    ("runtime_version", "process.runtime.version"),
    ("k8s_namespace", "k8s.namespace.name"),
    ("k8s_deployment", "k8s.deployment.name"),
    ("k8s_pod", "k8s.pod.name"),
    ("cloud", "cloud.provider"),
    ("account", "cloud.account.id"),
    ("region", "cloud.region"),
    ("zone", "cloud.availability_zone"),
    ("host", "host.name"),
];

/// One summary file.
#[derive(Debug, Clone)]
pub struct Summary {
    /// `svc_1m`, `edge_1m` or `rum`.
    pub table: &'static str,
    /// The file (service `all`, part 0, an empty filter).
    pub written: Written,
}

fn attr<'a>(m: &'a Map, k: &str) -> Option<&'a str> {
    m.iter().find(|(key, _)| key == k).and_then(|(_, v)| v.as_deref())
}

fn minute(ts_us: i64) -> i64 {
    ts_us.div_euclid(MINUTE_US) * MINUTE_US
}

fn day_hour(ts_us: i64) -> (String, String) {
    let t = chrono::DateTime::from_timestamp_micros(ts_us).unwrap_or_default();
    (t.format("%Y-%m-%d").to_string(), t.format("%H").to_string())
}

/// The summaries of one signal's rows (spans: `svc_1m`, `edge_1m`; logs: `rum`).
pub fn summarize(signal: Signal, rows: &[Row], batch_id: &str) -> Result<Vec<Summary>, String> {
    let tables: Vec<(&'static str, Vec<SumRow>)> = match signal {
        Signal::Spans => vec![("svc_1m", svc_1m(rows)), ("edge_1m", edge_1m(rows))],
        Signal::Logs => vec![("rum", rum(rows))],
        _ => vec![],
    };
    let mut out = Vec::new();
    for (table, table_rows) in tables {
        let schema = SqlTable::named(table).ok_or("no such summary")?.schema();
        // Each row is a row of single-value columns: group them by event hour, in time order.
        let mut by_hour: BTreeMap<(String, String), Vec<SumRow>> = BTreeMap::new();
        for r in table_rows {
            by_hour.entry(day_hour(r.0)).or_default().push(r);
        }
        for ((dt, hour), mut hr) in by_hour {
            hr.sort_by_key(|r| r.0);
            let columns: Vec<ArrayRef> = (0..schema.fields().len())
                .map(|c| {
                    let parts: Vec<&dyn arrow::array::Array> = hr.iter().map(|r| r.1[c].as_ref()).collect();
                    arrow::compute::concat(&parts).map_err(|e| e.to_string())
                })
                .collect::<Result<_, _>>()?;
            let batch = RecordBatch::try_new(schema.clone(), columns).map_err(|e| e.to_string())?;
            let bytes = parquet_bytes(&batch)?;
            let relpath = format!("dt={dt}/hour={hour}/service=all/part-{batch_id}-000.parquet");
            out.push(Summary {
                table,
                written: Written {
                    service: "all".into(),
                    dt,
                    hour,
                    part: 0,
                    relpath,
                    rows: batch.num_rows(),
                    min_ts: iso_us(hr.first().map_or(0, |r| r.0)),
                    max_ts: iso_us(hr.last().map_or(0, |r| r.0)),
                    bytes,
                    batch,
                    bloom: Bloom::for_capacity(0, DEFAULT_FPP),
                },
            });
        }
    }
    Ok(out)
}

struct Span<'a> {
    row: &'a Row,
    kind: Option<i32>,
    status: i32,
    trace_id: Option<&'a str>,
    id: Option<&'a str>,
    parent: Option<&'a str>,
    duration: Option<i64>,
}

fn spans(rows: &[Row]) -> Vec<Span<'_>> {
    rows.iter()
        .filter_map(|r| match &r.cols {
            Cols::Span {
                kind,
                status_code,
                trace_id,
                span_id,
                parent_span_id,
                end_ns,
                ..
            } => Some(Span {
                row: r,
                kind: *kind,
                status: *status_code,
                trace_id: trace_id.as_deref(),
                id: span_id.as_deref(),
                parent: parent_span_id.as_deref(),
                duration: end_ns.map(|e| e - r.ts_ns),
            }),
            _ => None,
        })
        .collect()
}

fn one_str(v: Option<&str>) -> ArrayRef {
    strings(std::iter::once(v))
}

fn one_i64(v: Option<i64>) -> ArrayRef {
    i64s(std::iter::once(v))
}

fn one_ts(v: i64) -> ArrayRef {
    ts_us(std::iter::once(Some(v)))
}

fn svc_1m(rows: &[Row]) -> Vec<SumRow> {
    struct Acc<'a> {
        requests: i64,
        errors: i64,
        duration: Option<i128>,
        details: [Option<&'a str>; 13],
    }
    let mut groups: BTreeMap<(i64, String, Option<&str>), Acc> = BTreeMap::new();
    for s in spans(rows) {
        let res = &s.row.resource_attributes;
        let key = (
            minute(s.row.ts_us()),
            safe_service(&s.row.service),
            attr(res, "cloud.platform"),
        );
        let acc = groups.entry(key).or_insert(Acc {
            requests: 0,
            errors: 0,
            duration: None,
            details: [None; 13],
        });
        let request = matches!(s.kind, Some(2 | 5)) || s.parent.is_none();
        if request {
            acc.requests += 1;
            if s.status == 2 {
                acc.errors += 1;
            }
            if let Some(d) = s.duration {
                acc.duration = Some(acc.duration.unwrap_or(0) + i128::from(d));
            }
        }
        for (i, (_, key)) in DETAILS.iter().enumerate() {
            if acc.details[i].is_none() {
                acc.details[i] = attr(res, key);
            }
        }
    }
    groups
        .into_iter()
        .map(|((ts, service, platform), acc)| {
            let mut cols = vec![
                one_ts(ts),
                one_str(Some(&service)),
                one_str(platform),
                one_i64(Some(acc.requests)),
                one_i64(Some(acc.errors)),
                one_i64(acc.duration.map(|d| d as i64)),
            ];
            cols.extend(acc.details.iter().map(|d| one_str(*d)));
            (ts, cols)
        })
        .collect()
}

fn edge_1m(rows: &[Row]) -> Vec<SumRow> {
    let all = spans(rows);
    let mut parents: HashMap<(&str, &str), Vec<String>> = HashMap::new();
    for p in &all {
        if let (Some(t), Some(id)) = (p.trace_id, p.id) {
            parents
                .entry((t, id))
                .or_default()
                .push(safe_service(&p.row.service));
        }
    }
    let mut groups: BTreeMap<(i64, String, String), (i64, i64)> = BTreeMap::new();
    for c in &all {
        let (Some(t), Some(parent)) = (c.trace_id, c.parent) else {
            continue;
        };
        let target = safe_service(&c.row.service);
        for source in parents.get(&(t, parent)).into_iter().flatten() {
            if *source == target {
                continue;
            }
            let g = groups
                .entry((minute(c.row.ts_us()), source.clone(), target.clone()))
                .or_default();
            g.0 += 1;
            if c.status == 2 {
                g.1 += 1;
            }
        }
    }
    groups
        .into_iter()
        .map(|((ts, source, target), (calls, errors))| {
            (
                ts,
                vec![
                    one_ts(ts),
                    one_str(Some(&source)),
                    one_str(Some(&target)),
                    one_i64(Some(calls)),
                    one_i64(Some(errors)),
                ],
            )
        })
        .collect()
}

fn rum(rows: &[Row]) -> Vec<SumRow> {
    let schema = SqlTable::named("rum").map(SqlTable::schema);
    let Some(schema) = schema else { return vec![] };
    let map_dt = field_of(schema.fields(), "attributes").data_type().clone();
    rows.iter()
        .filter(|r| attr(&r.resource_attributes, "telemetry.sdk.name") == Some("leasyd-rum"))
        .filter_map(|r| match &r.cols {
            Cols::Log {
                trace_id,
                body,
                severity_number,
                attributes,
                ..
            } => Some((
                r.ts_us(),
                vec![
                    one_ts(r.ts_us()),
                    one_str(Some(&safe_service(&r.service))),
                    one_str(trace_id.as_deref()),
                    one_str(body.as_deref()),
                    i32s(std::iter::once(*severity_number)),
                    maps(&map_dt, std::iter::once(attributes)),
                    maps(&map_dt, std::iter::once(&r.resource_attributes)),
                ],
            )),
            _ => None,
        })
        .collect()
}
