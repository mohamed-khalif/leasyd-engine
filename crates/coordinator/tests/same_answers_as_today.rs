//! The new engine must give the current engine's answers. `tests/golden/expected.json` holds that
//! engine's answers to `tests/golden/queries.json` over the fixture files (`make_golden.py` records
//! them by running its own code). Each query reads its files with one worker per file, so merging
//! partial answers is tested too.
//!
//! Compared: the columns exactly; the rows as a set (rows with equal sort keys may come in either
//! order in both engines); numbers to 9 significant digits (sums of floats depend on the order they
//! are added in). Search answers must also be newest first.
//!
//! Run three times: without the result cache, with it while empty (every file worked out and kept),
//! and with it full (every file's answer read back), which must all give the same answers.

use std::path::PathBuf;

use std::sync::Arc;

use leasyd_coordinator::{LocalWorkers, Workers, answer_chunks};
use leasyd_query::{FileRef, Partial, Query, QueryError};
use leasyd_worker::Request;
use leasyd_worker::cache::{StoreCache, handle_cached};
use serde_json::Value;

/// Workers in this process using a result cache.
struct Cached(StoreCache);

impl Workers for Cached {
    async fn run(&self, req: Request) -> Result<Partial, QueryError> {
        handle_cached(&req, &Vec::new(), &self.0)
            .await
            .map(|(o, _)| o.to_partial())
    }

    async fn run_sql(
        &self,
        req: leasyd_worker::sql::SqlRequest,
    ) -> Result<leasyd_worker::sql::SqlAnswer, QueryError> {
        leasyd_worker::sql::run(&req, &Vec::new()).await
    }
}

/// The fixtures' time spans, as the index lookup would give them.
fn span(file: &str) -> (&'static str, &'static str) {
    match file {
        "logs.parquet" => ("2026-01-17T20:00:03.175602Z", "2026-01-17T20:02:11.970725Z"),
        "spans.parquet" => ("2026-01-17T20:00:00.085790Z", "2026-01-17T20:00:55.776419Z"),
        "counters_a.parquet" => ("2026-11-19T10:00:59.000000Z", "2026-11-19T10:59:59.000000Z"),
        "counters_b.parquet" => ("2026-11-19T11:00:59.000000Z", "2026-11-19T11:59:59.000000Z"),
        _ => ("", ""),
    }
}

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests")
}

fn load(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(root().join("golden").join(name)).unwrap()).unwrap()
}

/// A value with floats rounded to 9 significant digits, as text (for set comparison).
fn canon(v: &Value) -> Value {
    match v {
        Value::Number(n) if n.is_f64() => {
            let x = n.as_f64().unwrap();
            if x == 0.0 {
                return Value::from(0);
            }
            Value::String(format!("{x:.8e}"))
        }
        Value::Number(n) => Value::String(format!("{:.8e}", n.as_f64().unwrap())),
        Value::Array(a) => Value::Array(a.iter().map(canon).collect()),
        Value::Object(o) => Value::Object(o.iter().map(|(k, v)| (k.clone(), canon(v))).collect()),
        other => other.clone(),
    }
}

fn sorted_rows(rows: &Value) -> Vec<String> {
    let mut out: Vec<String> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|r| canon(r).to_string())
        .collect();
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_query_gives_the_current_engines_answer() {
    check_all(&LocalWorkers::default()).await;
    let cache = Cached(StoreCache {
        store: Arc::new(object_store::memory::InMemory::new()),
        prefix: "c".into(),
    });
    check_all(&cache).await; // empty: every file worked out and kept
    check_all(&cache).await; // full: every file's answer read back
}

async fn check_all<W: Workers>(workers: &W) {
    let queries = load("queries.json");
    let expected = load("expected.json");
    let mut failures = Vec::new();
    for case in queries.as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let want = &expected
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["name"] == name)
            .unwrap()["expected"];
        let q: Query = serde_json::from_value(case["query"].clone()).unwrap();
        // One worker per listed file (the same file twice, so merging is tested too).
        let chunks: Vec<Vec<FileRef>> = case["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                let path = root()
                    .join("fixtures")
                    .join(f.as_str().unwrap())
                    .canonicalize()
                    .unwrap();
                vec![FileRef {
                    size_bytes: std::fs::metadata(&path).unwrap().len(),
                    file_path: path.display().to_string(),
                    kind: "parquet".into(),
                    min_ts: span(f.as_str().unwrap()).0.into(),
                    max_ts: span(f.as_str().unwrap()).1.into(),
                    range: None,
                    row_groups: None,
                    row_group_count: None,
                }]
            })
            .collect();
        let got = match answer_chunks("acme", &q, chunks, workers).await {
            Ok(a) => serde_json::to_value(a).unwrap(),
            Err(e) => {
                failures.push(format!("{name}: error {e}"));
                continue;
            }
        };
        if got["columns"] != want["columns"] {
            failures.push(format!(
                "{name}: columns {} vs {}",
                got["columns"], want["columns"]
            ));
            continue;
        }
        if sorted_rows(&got["rows"]) != sorted_rows(&want["rows"]) {
            failures.push(format!(
                "{name}:\n  got  {}\n  want {}",
                canon(&got["rows"]),
                canon(&want["rows"])
            ));
            continue;
        }
        if q.search.is_some() {
            let ts: Vec<&str> = got["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r[0].as_str().unwrap_or(""))
                .collect();
            assert!(ts.windows(2).all(|w| w[0] >= w[1]), "{name}: not newest first");
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} queries differ:\n{}",
        failures.len(),
        queries.as_array().unwrap().len(),
        failures.join("\n")
    );
}
