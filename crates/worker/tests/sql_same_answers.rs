//! Every SQL query Leasyd sends (`tests/golden/sql_queries.json`) gives the current engine's answer
//! (`sql_expected.json`, recorded by `make_sql_golden.py`) over the same fixture files, and the queries
//! it refuses are refused. Rows compare in any order (ties may fall either way), numbers to 6
//! significant digits.

use std::collections::BTreeMap;
use std::path::PathBuf;

use leasyd_query::FileRef;
use leasyd_schema::SqlTable;
use leasyd_worker::sql::{SqlRequest, check, run};
use serde_json::Value;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests")
}

fn load(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(root().join("golden").join(name)).unwrap()).unwrap()
}

fn files(table: &str) -> Vec<FileRef> {
    let dir = root().join("fixtures/sql").join(table);
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return vec![];
    };
    let mut out: Vec<FileRef> = entries
        .map(|e| {
            let path = e.unwrap().path().canonicalize().unwrap();
            FileRef {
                size_bytes: std::fs::metadata(&path).unwrap().len(),
                file_path: path.display().to_string(),
                kind: "parquet".into(),
                min_ts: String::new(),
                max_ts: String::new(),
                range: None,
                row_groups: None,
                row_group_count: None,
            }
        })
        .collect();
    out.sort_by(|a, b| a.file_path.cmp(&b.file_path));
    out
}

fn norm(v: &Value) -> Value {
    match v {
        Value::Number(n) => n.as_f64().map_or(v.clone(), |x| {
            if x == 0.0 {
                return Value::from(0.0);
            }
            #[allow(clippy::cast_possible_truncation, reason = "a small exponent")]
            let digits = 5 - x.abs().log10().floor() as i32;
            let scale = 10f64.powi(digits);
            Value::from((x * scale).round() / scale)
        }),
        Value::Array(xs) => Value::Array(xs.iter().map(norm).collect()),
        Value::Object(m) => Value::Object(m.iter().map(|(k, x)| (k.clone(), norm(x))).collect()),
        other => other.clone(),
    }
}

fn rows(v: &Value) -> Vec<String> {
    let mut out: Vec<String> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| norm(r).to_string())
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn every_sql_query_gives_the_current_engines_answer() {
    let queries = load("sql_queries.json");
    let expected: BTreeMap<String, Value> = load("sql_expected.json")
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["name"].as_str().unwrap().to_owned(), e["expected"].clone()))
        .collect();
    let mut failures = Vec::new();
    let cases = queries.as_array().unwrap();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        // A query Leasyd sends in a form DataFusion can't plan has its portable form as rust_sql
        // (the same answer in both engines); Leasyd's query changes to that form.
        let sql = case
            .get("rust_sql")
            .and_then(Value::as_str)
            .unwrap_or_else(|| case["sql"].as_str().unwrap());
        let want = &expected[name];
        let tables: BTreeMap<String, Vec<FileRef>> = match check(sql) {
            Ok(ts) => ts
                .iter()
                .map(|t: &SqlTable| (t.name.to_owned(), files(t.name)))
                .collect(),
            Err(e) => {
                if want.get("error").is_none() {
                    failures.push(format!("{name}: refused ({e}) but the current engine answers"));
                }
                continue;
            }
        };
        let req = SqlRequest {
            tenant: "acme".into(),
            sql: sql.into(),
            start: case["start"].as_str().unwrap().into(),
            end: case["end"].as_str().unwrap().into(),
            tables,
        };
        match run(&req, &Vec::new()).await {
            Err(e) => {
                if want.get("error").is_none() {
                    failures.push(format!("{name}: error {e}"));
                }
            }
            Ok(got) => {
                if want.get("error").is_some() {
                    failures.push(format!("{name}: answered but the current engine refuses"));
                } else if got.columns
                    != serde_json::from_value::<Vec<String>>(want["columns"].clone()).unwrap()
                {
                    failures.push(format!(
                        "{name}: columns {:?} vs {}",
                        got.columns, want["columns"]
                    ));
                } else if rows(&Value::from(got.rows.clone())) != rows(&want["rows"]) {
                    let (g, w) = (rows(&Value::from(got.rows.clone())), rows(&want["rows"]));
                    let first = g.iter().zip(&w).find(|(a, b)| a != b);
                    failures.push(format!(
                        "{name}: rows differ ({} vs {}); first: {first:?}",
                        g.len(),
                        w.len()
                    ));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} SQL queries differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}
