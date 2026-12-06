//! Every `PromQL` case (`tests/golden/promql_queries.json`: the built-in dashboards, the alert
//! templates, hand-written cases) gives the current engine's answer (`promql_expected.json`) over the
//! same fixture files, range and instant; the ones it refuses are refused. Numbers compare to about
//! 6 significant digits.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

use leasyd_coordinator::{LocalWorkers, answer};
use leasyd_promql::{Engine, query_instant, query_range};
use leasyd_query::plan::TARGET_BYTES_PER_WORKER;
use leasyd_query::{FileRef, Query, QueryError};
use serde_json::{Value, json};

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests")
}

fn load(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(root().join("golden").join(name)).unwrap()).unwrap()
}

/// The fixtures, by signal, as the index lookup would describe them.
struct Fixtures {
    files: HashMap<String, Vec<FileRef>>,
    workers: LocalWorkers,
}

impl Fixtures {
    fn new() -> Self {
        let manifest: BTreeMap<String, Vec<Value>> = serde_json::from_str(
            &std::fs::read_to_string(root().join("fixtures/sql/manifest.json")).unwrap(),
        )
        .unwrap();
        let mut files = HashMap::new();
        for (table, entries) in manifest {
            let signal = if table == "spans" {
                "traces".to_owned()
            } else {
                table.clone()
            };
            let refs = entries
                .iter()
                .map(|e| {
                    let path = root()
                        .join("fixtures/sql")
                        .join(&table)
                        .join(e["file"].as_str().unwrap())
                        .canonicalize()
                        .unwrap();
                    FileRef {
                        size_bytes: std::fs::metadata(&path).unwrap().len(),
                        file_path: path.display().to_string(),
                        kind: "parquet".into(),
                        min_ts: e["min_ts"].as_str().unwrap().into(),
                        max_ts: e["max_ts"].as_str().unwrap().into(),
                        range: None,
                        row_groups: None,
                        row_group_count: None,
                    }
                })
                .collect();
            files.insert(signal, refs);
        }
        Self {
            files,
            workers: LocalWorkers::default(),
        }
    }
}

impl Engine for Fixtures {
    async fn run(&self, q: Value) -> Result<Value, QueryError> {
        let q: Query = serde_json::from_value(q).map_err(|e| QueryError::Bad(e.to_string()))?;
        let files = self.files.get(&q.signal).cloned().unwrap_or_default();
        let a = answer("acme", &q, &files, 64, TARGET_BYTES_PER_WORKER, &self.workers).await?;
        Ok(json!({"columns": a.columns, "rows": a.rows, "truncated": a.truncated}))
    }
}

fn close(a: &Value, b: &Value) -> bool {
    match (a.as_str(), b.as_str()) {
        (Some(x), Some(y)) => match (x.parse::<f64>(), y.parse::<f64>()) {
            (Ok(x), Ok(y)) if x.is_finite() && y.is_finite() => {
                (x - y).abs() <= 1e-6 * x.abs().max(y.abs()).max(1e-9)
            }
            _ => x == y,
        },
        _ => a == b,
    }
}

/// Two API results the same: series (labels, times) exactly, values to ~6 digits.
fn same(got: &Value, want: &Value) -> Result<(), String> {
    if got["resultType"] != want["resultType"] {
        return Err(format!("type {} vs {}", got["resultType"], want["resultType"]));
    }
    let (g, w) = (&got["result"], &want["result"]);
    if got["resultType"] == "scalar" {
        return if close(&g[1], &w[1]) && g[0] == w[0] {
            Ok(())
        } else {
            Err(format!("{g} vs {w}"))
        };
    }
    let (g, w) = (g.as_array().unwrap(), w.as_array().unwrap());
    if g.len() != w.len() {
        let gl: Vec<&Value> = g.iter().map(|s| &s["metric"]).collect();
        let wl: Vec<&Value> = w.iter().map(|s| &s["metric"]).collect();
        return Err(format!("{} vs {} series: {gl:?} vs {wl:?}", g.len(), w.len()));
    }
    for (a, b) in g.iter().zip(w) {
        if a["metric"] != b["metric"] {
            return Err(format!("labels {} vs {}", a["metric"], b["metric"]));
        }
        let points = |s: &Value| -> Vec<Value> {
            s.get("values")
                .map_or_else(|| vec![s["value"].clone()], |v| v.as_array().unwrap().clone())
        };
        let (pa, pb) = (points(a), points(b));
        if pa.len() != pb.len() {
            return Err(format!("{}: {} vs {} points", a["metric"], pa.len(), pb.len()));
        }
        for (x, y) in pa.iter().zip(&pb) {
            if x[0] != y[0] || !close(&x[1], &y[1]) {
                return Err(format!("{}: {x} vs {y}", a["metric"]));
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn every_promql_case_gives_the_current_engines_answer() {
    let engine = Fixtures::new();
    let expected: BTreeMap<String, Value> = load("promql_expected.json")
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["name"].as_str().unwrap().to_owned(), e["expected"].clone()))
        .collect();
    let cases = load("promql_queries.json");
    let cases = cases.as_array().unwrap();
    let mut failures = Vec::new();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let text = case["promql"].as_str().unwrap();
        let (start, end, step) = (
            case["start"].as_i64().unwrap(),
            case["end"].as_i64().unwrap(),
            case["step"].as_i64().unwrap(),
        );
        let got = if case["kind"] == "range" {
            query_range(&engine, "acme", text, start, end, step).await
        } else {
            query_instant(&engine, "acme", text, end).await
        };
        let want = &expected[name];
        match (got, want.get("error")) {
            (Err(_), Some(_)) => {}
            (Err(e), None) => failures.push(format!("{name}: error {e}")),
            (Ok(_), Some(_)) => failures.push(format!("{name}: answered but the current engine refuses")),
            (Ok(v), None) => {
                if let Err(why) = same(&v["data"], &want["data"]) {
                    failures.push(format!("{name}: {}", why.chars().take(400).collect::<String>()));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} PromQL cases differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}
