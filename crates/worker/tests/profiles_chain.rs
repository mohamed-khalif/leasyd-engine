//! Profiles, the whole way through the Rust engine in one run: a profiler's OTLP request -> ingest ->
//! the write-ahead log -> the merger -> compaction -> Parquet -> the SQL the Profiling page sends
//! (`services/web/src/lib/flame.ts`). Each stage has its own golden test; these check that they fit.
//!
//! - CPU: `profiles_pb` in `tests/golden/ingest/cases.json.gz` (OTLP profiles v1.11, protobuf, shaped
//!   like OpenTelemetry's eBPF profiler 0.166).
//! - GPU: `tests/fixtures/profiles/gpu_agent.pb`, exported by Leasyd's GPU profiler agent's own OTLP
//!   reporter (`leasyd-profiler`, `agent/reporter/leasyd_fixture_test.go`): a training process's CPU
//!   samples and GPU kernel time on devices 0 and 1, each kernel under the CPU stack that launched it.
#![allow(clippy::too_many_lines, reason = "a test, stage by stage")]

use std::collections::BTreeMap;
use std::io::Read as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use base64::Engine as _;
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
use serde_json::{Value, json};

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

/// Profiles stored for one tenant, as Parquet files the SQL engine can read.
struct Stored {
    tenant: String,
    now: f64,
    files: Vec<FileRef>,
    dir: PathBuf,
}

impl Drop for Stored {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// One API Gateway request through ingest, the merger and compaction.
async fn through_the_engine(event: &Value, now: f64, name: &str) -> Stored {
    let tenant = event["requestContext"]["authorizer"]["tenant"]
        .as_str()
        .unwrap()
        .to_owned();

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
    let answer = leasyd_ingest::handle(event, &mut deps).await;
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
    let dir = std::env::temp_dir().join(format!("leasyd-profiles-chain-{name}-{}", std::process::id()));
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
    Stored {
        tenant,
        now,
        files,
        dir,
    }
}

impl Stored {
    /// A query's rows over the stored files, for the hours around the request.
    async fn rows(&self, sql: &str) -> Vec<Value> {
        #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
        let t = chrono::DateTime::from_timestamp(self.now as i64, 0).unwrap();
        let tables: BTreeMap<String, Vec<FileRef>> = check(sql)
            .unwrap()
            .iter()
            .map(|t| (t.name.to_owned(), self.files.clone()))
            .collect();
        let req = SqlRequest {
            tenant: self.tenant.clone(),
            sql: sql.into(),
            start: (t - chrono::Duration::hours(2)).to_rfc3339(),
            end: (t + chrono::Duration::hours(2)).to_rfc3339(),
            tables,
        };
        let answer = run(&req, &Vec::new()).await.unwrap();
        serde_json::to_value(&answer).unwrap()["rows"]
            .as_array()
            .unwrap()
            .clone()
    }
}

fn frames(row: &Value) -> Vec<&str> {
    row[0]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f.as_str().unwrap())
        .collect()
}

fn num(v: &Value) -> f64 {
    v.as_f64().unwrap()
}

/// The Profiling page's queries, word for word (`SERVICES_SQL`, `stacksSql`, `deviceStacksSql` in the
/// web app's `lib/flame.ts`).
const SERVICES_SQL: &str = "SELECT service, sum(value) FILTER (WHERE profile_type = 'cpu') AS samples,
  sum(weight_ns) FILTER (WHERE profile_type = 'gpu_kernel_time') AS gpu_ns
FROM profiles WHERE profile_type IN ('cpu', 'gpu_kernel_time')
GROUP BY service ORDER BY samples DESC NULLS LAST, gpu_ns DESC LIMIT 500";
fn stacks_sql(service: &str, profile_type: &str, device: Option<&str>) -> String {
    let dev = device
        .map(|d| format!(" AND resource_attributes['gpu.device'] = '{d}'"))
        .unwrap_or_default();
    format!(
        "SELECT frames, sum(value) AS samples, sum(weight_ns) AS cpu_ns FROM profiles
WHERE service = '{service}' AND profile_type = '{profile_type}'{dev}
GROUP BY frames ORDER BY samples DESC LIMIT 5000"
    )
}
fn device_stacks_sql(service: &str) -> String {
    format!(
        "SELECT resource_attributes['gpu.device'] AS device, frames, sum(value) AS samples, sum(weight_ns) AS cpu_ns FROM profiles
WHERE service = '{service}' AND profile_type = 'gpu_kernel_time'
GROUP BY device, frames ORDER BY samples DESC LIMIT 5000"
    )
}

#[tokio::test]
async fn a_profilers_request_reaches_the_profiling_pages_queries() {
    let case = profiles_case();
    assert_eq!(case["event"]["path"], "/v1/profiles");
    let stored = through_the_engine(&case["event"], case["now"].as_f64().unwrap(), "cpu").await;

    let names: Vec<String> = stored
        .rows(SERVICES_SQL)
        .await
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

    let rows = stored.rows(&stacks_sql("checkout", "cpu", None)).await;
    // checkout's three stacks: 30 + 10 + 5 samples at 50 ms each.
    let total: f64 = rows.iter().map(|r| num(&r[1])).sum();
    let cpu_ns: f64 = rows.iter().map(|r| num(&r[2])).sum();
    assert!(
        (total - 45.0).abs() < 1e-9,
        "checkout samples: {total} ({rows:?})"
    );
    assert!(
        (cpu_ns - 45.0 * 50_000_000.0).abs() < 1.0,
        "checkout cpu time: {cpu_ns}"
    );
    let top = &rows[0];
    assert!((num(&top[1]) - 30.0).abs() < 1e-9, "the hottest stack: {top}");
    assert_eq!(
        frames(top),
        ["main", "app.handle", "pricing.compute"],
        "frames run root -> leaf"
    );
}

#[tokio::test]
async fn gpu_kernel_time_lands_under_the_cpu_stack_that_launched_it_by_device() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/profiles/gpu_agent.pb"
    );
    let body = std::fs::read(path).unwrap();
    let event = json!({
        "path": "/v1/profiles",
        "httpMethod": "POST",
        "headers": {"content-type": "application/x-protobuf"},
        "requestContext": {"authorizer": {"tenant": "acme"}},
        "body": base64::engine::general_purpose::STANDARD.encode(&body),
        "isBase64Encoded": true,
    });
    // The fixture's samples were taken at 1_796_792_127 (epoch seconds).
    let stored = through_the_engine(&event, 1_796_792_200.0, "gpu").await;

    // Both profile types, from one process: CPU samples and GPU kernel nanoseconds.
    let types = stored
        .rows(
            "SELECT profile_type, service, sum(value) AS v, sum(weight_ns) AS ns FROM profiles
GROUP BY profile_type, service ORDER BY profile_type",
        )
        .await;
    let service = types[0][1].as_str().unwrap().to_owned();
    let by_type: BTreeMap<String, (f64, f64)> = types
        .iter()
        .map(|r| (r[0].as_str().unwrap().to_owned(), (num(&r[2]), num(&r[3]))))
        .collect();
    assert_eq!(
        by_type.keys().cloned().collect::<Vec<_>>(),
        ["cpu", "gpu_kernel_time"],
        "{types:?}"
    );
    assert!(
        (by_type["cpu"].0 - 40.0).abs() < 1e-9,
        "40 CPU samples: {types:?}"
    );
    // 25 matmul launches x 4 ms + 10 relu_backward x 1 ms = 110 ms of GPU time.
    let gpu_ns = 25.0 * 4_000_000.0 + 10.0 * 1_000_000.0;
    assert!(
        (by_type["gpu_kernel_time"].1 - gpu_ns).abs() < 1.0,
        "GPU time: {types:?}"
    );

    // GPU time per function: the kernel is the leaf, under the Python stack that launched it.
    let rows = stored.rows(&stacks_sql(&service, "gpu_kernel_time", None)).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(
        frames(&rows[0]),
        [
            "main",
            "train",
            "train_step",
            "forward",
            "matmul",
            "matmul_tiled_kernel"
        ]
    );
    assert!((num(&rows[0][2]) - 100_000_000.0).abs() < 1.0, "{rows:?}");
    assert_eq!(
        frames(&rows[1]),
        ["main", "train", "train_step", "backward", "relu_backward_kernel"]
    );
    assert!((num(&rows[1][2]) - 10_000_000.0).abs() < 1.0, "{rows:?}");

    // ... and per GPU: device 0 ran 20 matmuls and the relu kernels, device 1 the other 5 matmuls.
    let devices = stored
        .rows(
            "SELECT resource_attributes['gpu.device'] AS device, sum(weight_ns) AS ns FROM profiles
WHERE profile_type = 'gpu_kernel_time' GROUP BY device ORDER BY device",
        )
        .await;
    assert_eq!(
        devices,
        [json!(["0", 90_000_000]), json!(["1", 20_000_000])],
        "GPU time per device"
    );
    // CPU samples carry no device.
    let cpu_devices = stored
        .rows(
            "SELECT count(*) AS n FROM profiles
WHERE profile_type = 'cpu' AND resource_attributes['gpu.device'] IS NOT NULL",
        )
        .await;
    assert_eq!(cpu_devices, [json!([0])]);

    // The page's own GPU queries: the service list shows both kinds ...
    let services = stored.rows(SERVICES_SQL).await;
    assert_eq!(services.len(), 1, "{services:?}");
    assert!((num(&services[0][1]) - 40.0).abs() < 1e-9, "{services:?}");
    assert!((num(&services[0][2]) - gpu_ns).abs() < 1.0, "{services:?}");
    // ... one GPU's flame graph holds only that GPU's kernels ...
    let one = stored
        .rows(&stacks_sql(&service, "gpu_kernel_time", Some("1")))
        .await;
    assert_eq!(one.len(), 1, "{one:?}");
    assert_eq!(frames(&one[0]).last(), Some(&"matmul_tiled_kernel"));
    assert!((num(&one[0][2]) - 20_000_000.0).abs() < 1.0, "{one:?}");
    // ... and the device table gets each GPU's stacks.
    let mut by_device: Vec<(String, f64)> = stored
        .rows(&device_stacks_sql(&service))
        .await
        .iter()
        .map(|r| (r[0].as_str().unwrap().to_owned(), num(&r[3])))
        .collect();
    by_device.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)));
    assert_eq!(
        by_device,
        [
            ("0".to_owned(), 10_000_000.0),
            ("0".to_owned(), 80_000_000.0),
            ("1".to_owned(), 20_000_000.0)
        ]
    );
}
