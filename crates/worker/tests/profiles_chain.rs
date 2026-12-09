//! CPU profiles, the whole way through the Rust engine in one run: the OpenTelemetry eBPF profiler's
//! request (`profiles_pb` in `tests/golden/ingest/cases.json.gz`: OTLP profiles v1.11, protobuf, as
//! the profiler 0.166 sends it) -> ingest -> the write-ahead log -> the merger -> compaction ->
//! Parquet -> the two SQL queries the Profiling page sends (`services/web/src/lib/flame.ts`).
//! Each stage has its own golden test; this one checks that they fit together.
#![allow(clippy::too_many_lines, reason = "a test, stage by stage")]

use std::collections::BTreeMap;
use std::io::Read as _;
use std::sync::{Arc, Mutex};

use futures::StreamExt as _;
use leasyd_compact::catalog::MemCatalog;
use leasyd_compact::worker::{Settings, dispatch, work};
use leasyd_ingest::meter::Meter;
use leasyd_ingest::wal::{StoreWal, merge_pass};
use leasyd_ingest::{Config, Deps};
use leasyd_query::FileRef;
use leasyd_worker::sql::{SqlRequest, check, run};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt as _};
use serde_json::Value;

fn profiles_case() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/golden/ingest/cases.json.gz"
    );
    let mut text = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(path).unwrap())
        .read_to_string(&mut text)
        .unwrap();
    let cases: Value = serde_json::from_str(&text).unwrap();
    cases
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "profiles_pb")
        .unwrap()
        .clone()
}

/// The Profiling page's queries (`SERVICES_SQL`, `stacksSql(service)` in `lib/flame.ts`).
const SERVICES_SQL: &str = "SELECT service, sum(value) AS samples FROM profiles WHERE profile_type = 'cpu'
GROUP BY service ORDER BY samples DESC LIMIT 500";
fn stacks_sql(service: &str) -> String {
    format!(
        "SELECT frames, sum(value) AS samples, sum(weight_ns) AS cpu_ns FROM profiles
WHERE service = '{service}' AND profile_type = 'cpu'
GROUP BY frames ORDER BY samples DESC LIMIT 5000"
    )
}

#[tokio::test]
async fn a_profilers_request_reaches_the_profiling_pages_queries() {
    let case = profiles_case();
    let tenant = case["event"]["requestContext"]["authorizer"]["tenant"]
        .as_str()
        .unwrap()
        .to_owned();
    let now = case["now"].as_f64().unwrap();
    assert_eq!(case["event"]["path"], "/v1/profiles");

    // 1. Ingest: the request -> one object on the tenant's profiles stream in the write-ahead log.
    let wal_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let wal = StoreWal {
        store: Arc::clone(&wal_store),
    };
    let config = Config::default();
    let meter = Meter::new(None, 0.0, "support@leasyd.com", now);
    let mut rng = || 0.5;
    let mut deps = Deps {
        config: &config,
        meter: &meter,
        wal: &wal,
        rng: &mut rng,
        now,
    };
    let answer = leasyd_ingest::handle(&case["event"], &mut deps).await;
    assert_eq!(answer["statusCode"], 200, "ingest answered {answer}");

    // 2. The merger: the write-ahead log -> `_incoming/tenant=T/profiles/...` in the data bucket.
    let data = InMemory::new();
    let merged = merge_pass(&*wal_store, &data, now + 120.0, &|_| 0.0, 64 << 20, true)
        .await
        .unwrap();
    assert!(
        merged.files >= 1,
        "the merger wrote no _incoming/ file: {merged:?}"
    );

    // 3. Compaction: the dispatcher plans the hour once it has ended, a worker writes Parquet.
    let cat = MemCatalog::default();
    let cfg = Settings {
        bucket: "obs-data".into(),
        signals: vec!["profiles".into()],
        ..Settings::default()
    };
    let later = now + 2.0 * 3600.0;
    let invoked: Arc<Mutex<Vec<Value>>> = Arc::default();
    let sink = Arc::clone(&invoked);
    let invoke = move |p: Value| -> futures::future::BoxFuture<'static, Result<(), String>> {
        sink.lock().unwrap().push(p);
        Box::pin(async { Ok(()) })
    };
    dispatch(&data, &cat, &cfg, "req-1", later, &invoke)
        .await
        .unwrap();
    let payloads = invoked.lock().unwrap().clone();
    assert!(!payloads.is_empty(), "the dispatcher planned no profiles chunk");
    for p in &payloads {
        work(&data, &cat, &cfg, p, "req-1", later).await.unwrap();
    }

    // The Parquet files compaction left for the tenant's profiles, copied out for the SQL engine.
    let dir = std::env::temp_dir().join(format!("leasyd-profiles-chain-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut files = Vec::new();
    let mut listing = data.list(None);
    while let Some(meta) = listing.next().await {
        let meta = meta.unwrap();
        let key = meta.location.to_string();
        if !(key.ends_with(".parquet")
            && key.contains(&format!("tenant={tenant}"))
            && key.contains("profiles"))
        {
            continue;
        }
        let bytes = data.get(&meta.location).await.unwrap().bytes().await.unwrap();
        let path = dir.join(format!("{}.parquet", files.len()));
        std::fs::write(&path, &bytes).unwrap();
        files.push(FileRef {
            size_bytes: bytes.len() as u64,
            file_path: path.display().to_string(),
            kind: "parquet".into(),
            min_ts: String::new(),
            max_ts: String::new(),
            range: None,
            row_groups: None,
            row_group_count: None,
        });
    }
    assert!(!files.is_empty(), "compaction wrote no profiles Parquet");

    // 4. The Profiling page's queries over those files, for the hour around the request.
    #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
    let t = chrono::DateTime::from_timestamp(now as i64, 0).unwrap();
    let (start, end) = (
        (t - chrono::Duration::hours(2)).to_rfc3339(),
        (t + chrono::Duration::hours(2)).to_rfc3339(),
    );
    let ask = |sql: String| {
        let tables: BTreeMap<String, Vec<FileRef>> = check(&sql)
            .unwrap()
            .iter()
            .map(|t| (t.name.to_owned(), files.clone()))
            .collect();
        SqlRequest {
            tenant: tenant.clone(),
            sql,
            start: start.clone(),
            end: end.clone(),
            tables,
        }
    };
    let services = run(&ask(SERVICES_SQL.into()), &Vec::new()).await.unwrap();
    let services = serde_json::to_value(&services).unwrap();
    let names: Vec<String> = services["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r[0].as_str().unwrap_or_default().to_owned())
        .collect();
    // The Python service is named by its OTEL_SERVICE_NAME, the JVM by its Kubernetes deployment.
    for want in ["checkout", "payments"] {
        assert!(
            names.contains(&want.to_owned()),
            "{want} missing from the services: {names:?}"
        );
    }

    let stacks = run(&ask(stacks_sql("checkout")), &Vec::new()).await.unwrap();
    let stacks = serde_json::to_value(&stacks).unwrap();
    let rows = stacks["rows"].as_array().unwrap();
    // checkout's three stacks: 30 + 10 + 5 samples at 50 ms each.
    let total: f64 = rows.iter().map(|r| r[1].as_f64().unwrap()).sum();
    let cpu_ns: f64 = rows.iter().map(|r| r[2].as_f64().unwrap()).sum();
    assert!(
        (total - 45.0).abs() < 1e-9,
        "checkout samples: {total} ({rows:?})"
    );
    assert!(
        (cpu_ns - 45.0 * 50_000_000.0).abs() < 1.0,
        "checkout cpu time: {cpu_ns}"
    );
    let top = &rows[0];
    assert!(
        (top[1].as_f64().unwrap() - 30.0).abs() < 1e-9,
        "the hottest stack: {top}"
    );
    let frames: Vec<&str> = top[0]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f.as_str().unwrap())
        .collect();
    assert_eq!(
        frames.first().copied(),
        Some("main"),
        "frames run root -> leaf: {frames:?}"
    );
    assert_eq!(
        frames.last().copied(),
        Some("pricing.compute"),
        "frames run root -> leaf: {frames:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
