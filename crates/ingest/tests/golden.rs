//! The Rust ingest against the current (Python) one: the same requests
//! (`tests/golden/ingest/cases.json.gz`, made by `make_ingest_golden.py`) must give the same
//! answers, the same records byte for byte and the same meter updates.

use std::io::Read as _;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use leasyd_ingest::meter::{BrowserKey, Meter, TenantLimits, Tenants};
use leasyd_ingest::{Config, Deps, Wal};
use serde_json::{Value, json};

struct Table {
    items: Value,
    updates: Arc<Mutex<Vec<Value>>>,
}

impl Table {
    fn item(&self, pk: &str) -> Option<&Value> {
        self.items.get(pk)
    }
}

#[async_trait]
impl Tenants for Table {
    async fn limits(&self, tenant: &str) -> Result<TenantLimits, String> {
        let Some(i) = self.item(&format!("tenant#{tenant}")) else {
            return Ok(TenantLimits::default());
        };
        Ok(TenantLimits {
            cap: i["daily_cap_bytes"].as_i64(),
            trial_end: i["trial_ends_at"].as_str().map(str::to_owned),
            billing: i["billing_status"].as_str().map(str::to_owned),
        })
    }

    async fn meter_bytes(&self, tenant: &str, day: &str) -> Result<i64, String> {
        Ok(self
            .item(&format!("meter#{tenant}#{day}"))
            .and_then(|i| i["bytes"].as_i64())
            .unwrap_or(0))
    }

    async fn drop_rules(&self, tenant: &str) -> Result<Option<String>, String> {
        Ok(self
            .item(&format!("drop#{tenant}"))
            .and_then(|i| i["rules_json"].as_str())
            .map(str::to_owned))
    }

    async fn add_meter(&self, tenant: &str, day: &str, counts: &[(String, i64)]) -> Result<(), String> {
        let counts: serde_json::Map<String, Value> =
            counts.iter().map(|(k, v)| (k.clone(), json!(v))).collect();
        self.updates
            .lock()
            .unwrap()
            .push(json!({"pk": format!("meter#{tenant}#{day}"), "day": day,
                                                 "tenant": tenant, "counts": counts}));
        Ok(())
    }

    async fn browser_key(&self, sha256: &str) -> Result<Option<BrowserKey>, String> {
        Ok(self.item(&format!("key#{sha256}")).map(|i| BrowserKey {
            tenant: i["tenant"].as_str().unwrap_or_default().to_owned(),
            scope: i["scope"].as_str().unwrap_or_default().to_owned(),
            status: i["status"].as_str().unwrap_or_default().to_owned(),
            origins: i["origins"]
                .as_array()
                .map(|a| a.iter().filter_map(|o| o.as_str().map(str::to_owned)).collect())
                .unwrap_or_default(),
        }))
    }
}

#[derive(Default)]
struct MemWal(Mutex<Vec<(String, String, Vec<u8>)>>);

#[async_trait]
impl Wal for MemWal {
    async fn put(&self, tenant: &str, signal: &str, body: Vec<u8>, _now: f64) -> Result<(), String> {
        self.0
            .lock()
            .unwrap()
            .push((tenant.to_owned(), signal.to_owned(), body));
        Ok(())
    }
}

/// Error messages that quote a parser's own words (Python's and Rust's differ): only the start is
/// compared.
const LOOSE: [&str; 6] = [
    "bad_json",
    "bad_protobuf",
    "bad_gzip",
    "cw_metrics_bad",
    "cw_logs_bad",
    "profiles_bad",
];

fn cases() -> Vec<Value> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/golden/ingest/cases.json.gz"
    );
    let mut text = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(path).unwrap())
        .read_to_string(&mut text)
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

fn message_head(body: &Value) -> String {
    let b: Value = serde_json::from_str(body.as_str().unwrap_or("{}")).unwrap_or(Value::Null);
    let m = b["message"]
        .as_str()
        .or_else(|| b["errorMessage"].as_str())
        .unwrap_or_default();
    m.split(':').next().unwrap_or_default().to_owned()
}

#[tokio::test]
async fn same_as_the_python_ingest() {
    let mut failures = Vec::new();
    let all = cases();
    for case in &all {
        let name = case["name"].as_str().unwrap();
        let now = case["now"].as_f64().unwrap();
        let updates = Arc::new(Mutex::new(Vec::new()));
        let table = Table {
            items: case["table"].clone(),
            updates: Arc::clone(&updates),
        };
        let meter = Meter::new(Some(Box::new(table)), 0.0, "support@leasyd.com", now);
        let wal = MemWal::default();
        let config = Config {
            gzip_records: false,
            ..Config::default()
        };
        let mut rng = || 0.5;
        let mut deps = Deps {
            config: &config,
            meter: &meter,
            wal: &wal,
            rng: &mut rng,
            now,
        };
        let got = leasyd_ingest::handle(&case["event"], &mut deps).await;
        let expected = &case["expected"];
        if let Some(e) = expected.get("error") {
            failures.push(format!(
                "{name}: Python failed ({e}); Rust answered {}",
                got["statusCode"]
            ));
            continue;
        }
        let want = &expected["response"];
        let mut problems = Vec::new();
        if LOOSE.contains(&name) {
            if got["statusCode"] != want["statusCode"]
                || message_head(&got["body"]) != message_head(&want["body"])
            {
                problems.push(format!("response {got} != {want}"));
            }
        } else {
            for k in ["statusCode", "headers", "body", "isBase64Encoded"] {
                if got.get(k) != want.get(k) {
                    problems.push(format!("{k}: {:?} != {:?}", got.get(k), want.get(k)));
                }
            }
        }
        // Records: Python puts them on the tenant's stream; Rust writes them as one WAL object.
        let mut want_streams: Vec<(String, String)> = want_records(&expected["records"]);
        want_streams.sort();
        let mut got_streams: Vec<(String, String)> = wal
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|(t, s, b)| (format!("obs-t-{t}-{s}"), String::from_utf8_lossy(b).into_owned()))
            .collect();
        got_streams.sort();
        if got_streams != want_streams {
            let show = |v: &[(String, String)]| {
                v.iter()
                    .map(|(s, b)| format!("{s}: {} bytes {}", b.len(), &b[..b.len().min(600)]))
                    .collect::<Vec<_>>()
            };
            problems.push(format!(
                "records:\n  rust   {:?}\n  python {:?}",
                show(&got_streams),
                show(&want_streams)
            ));
            if let (Some(g), Some(w)) = (got_streams.first(), want_streams.first()) {
                let at =
                    g.1.bytes()
                        .zip(w.1.bytes())
                        .position(|(a, b)| a != b)
                        .unwrap_or(g.1.len().min(w.1.len()));
                let lo = at.saturating_sub(150);
                problems.push(format!(
                    "first difference at byte {at}:\n  rust   {}\n  python {}",
                    &g.1[lo..(at + 150).min(g.1.len())],
                    &w.1[lo..(at + 150).min(w.1.len())]
                ));
            }
        }
        let table_updates = Value::Array(updates.lock().unwrap().clone());
        if table_updates != expected["meter"] {
            problems.push(format!("meter: {table_updates} != {}", expected["meter"]));
        }
        if !problems.is_empty() {
            failures.push(format!("{name}:\n  {}", problems.join("\n  ")));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} cases differ:\n{}",
        failures.len(),
        all.len(),
        failures.join("\n\n")
    );
}

fn want_records(v: &Value) -> Vec<(String, String)> {
    v.as_object()
        .map(|o| {
            o.iter()
                .map(|(stream, recs)| {
                    let body: String = recs
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|r| r.as_str().unwrap())
                        .collect();
                    (stream.clone(), body)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// With `RECORD_COMPRESSION=gzip` (production), the WAL object is each record gzipped, back to back:
/// read as one gzip stream it is the same bytes.
#[tokio::test]
async fn gzipped_records_read_back_the_same() {
    let all = cases();
    for name in ["logs_pb", "split_by_items", "profiles_pb", "cw_logs"] {
        let case = all.iter().find(|c| c["name"] == name).unwrap();
        let now = case["now"].as_f64().unwrap();
        let table = Table {
            items: case["table"].clone(),
            updates: Arc::new(Mutex::new(Vec::new())),
        };
        let meter = Meter::new(Some(Box::new(table)), 0.0, "support@leasyd.com", now);
        let wal = MemWal::default();
        let config = Config::default();
        assert!(config.gzip_records);
        let mut rng = || 0.5;
        let mut deps = Deps {
            config: &config,
            meter: &meter,
            wal: &wal,
            rng: &mut rng,
            now,
        };
        leasyd_ingest::handle(&case["event"], &mut deps).await;
        let stored = wal.0.lock().unwrap();
        let mut text = String::new();
        flate2::read::MultiGzDecoder::new(&stored[0].2[..])
            .read_to_string(&mut text)
            .unwrap();
        let want: String = want_records(&case["expected"]["records"])
            .into_iter()
            .map(|(_, b)| b)
            .collect();
        assert_eq!(text, want, "{name}");
    }
}
