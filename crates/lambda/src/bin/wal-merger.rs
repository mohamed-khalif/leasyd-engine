//! The WAL merger Lambda (`obs-wal-merger`, run every minute, one at a time): joins the write-ahead
//! log's objects (`WAL_BUCKET`) into the `_incoming/` files Firehose writes today (`DATA_BUCKET`), a
//! pass every `MERGE_POLL_S` (5) seconds until the invocation is nearly out of time. A tenant's
//! objects of one signal and hour become a file once the oldest has waited the tenant's
//! `buffer_seconds` (`BUFFER_SECONDS`, 30, when the tenant has none) or they reach 64 MB.
//! `{"flush": true}` merges everything now.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_ingest::wal::{MAX_FILE_BYTES, Merged, merge_pass};
use leasyd_lambda::tenants::DynamoTenants;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use serde_json::{Value, json};

fn var(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_owned())
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// Each tenant's buffer, re-read every 5 minutes.
struct Buffers {
    tenants: Option<DynamoTenants>,
    default: f64,
    cache: Mutex<HashMap<String, (f64, f64)>>,
}

impl Buffers {
    async fn refresh(&self, names: &[String], t: f64) {
        let Some(table) = &self.tenants else { return };
        for name in names {
            let fresh = self
                .cache
                .lock()
                .ok()
                .and_then(|c| c.get(name).copied())
                .is_some_and(|(at, _)| t - at < 300.0);
            if fresh {
                continue;
            }
            let secs = match table.buffer_seconds(name).await {
                Ok(v) => v.unwrap_or(self.default),
                Err(e) => {
                    println!(
                        "{}",
                        json!({"buffer_seconds": "read failed", "tenant": name, "error": e.chars().take(200).collect::<String>()})
                    );
                    self.default
                }
            };
            if let Ok(mut c) = self.cache.lock() {
                c.insert(name.clone(), (t, secs));
            }
        }
    }

    fn get(&self, tenant: &str) -> f64 {
        self.cache
            .lock()
            .ok()
            .and_then(|c| c.get(tenant).map(|(_, s)| *s))
            .unwrap_or(self.default)
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let aws = aws_config::load_from_env().await;
    let wal_bucket = std::env::var("WAL_BUCKET")?;
    let wal: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::from_env()
            .with_bucket_name(&wal_bucket)
            .with_s3_express(wal_bucket.ends_with("--x-s3"))
            .build()?,
    );
    let data: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::from_env()
            .with_bucket_name(std::env::var("DATA_BUCKET")?)
            .build()?,
    );
    let table = var("TENANTS_TABLE", "");
    let buffers = Buffers {
        tenants: (!table.is_empty()).then(|| DynamoTenants {
            client: aws_sdk_dynamodb::Client::new(&aws),
            table,
        }),
        default: var("BUFFER_SECONDS", "30").parse()?,
        cache: Mutex::new(HashMap::new()),
    };
    let poll = Duration::from_secs_f64(var("MERGE_POLL_S", "5").parse()?);
    let (wal, data, buffers) = (&wal, &data, &buffers);
    lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| async move {
        let flush = event.payload["flush"].as_bool().unwrap_or(false);
        // Stop with time to finish a pass: up to 20 s before the deadline.
        let deadline_ms = event.context.deadline.saturating_sub(20_000);
        let start = Instant::now();
        let mut total = Merged::default();
        let mut passes = 0;
        loop {
            let pass_start = Instant::now();
            let tenants = leasyd_ingest::wal::pending(wal.as_ref())
                .await
                .map(|g| g.into_iter().map(|((t, _, _), _)| t).collect::<Vec<_>>())
                .unwrap_or_default();
            buffers.refresh(&tenants, now()).await;
            let get = |t: &str| buffers.get(t);
            match merge_pass(wal.as_ref(), data.as_ref(), now(), &get, MAX_FILE_BYTES, flush).await {
                Ok(m) => {
                    total.files += m.files;
                    total.objects += m.objects;
                    total.bytes += m.bytes;
                    total.waiting = m.waiting;
                }
                Err(e) => println!("{}", json!({"merge_failed": e})),
            }
            passes += 1;
            let now_ms = u64::try_from(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis())).unwrap_or(u64::MAX);
            if flush || now_ms + u64::try_from(poll.as_millis()).unwrap_or(0) >= deadline_ms {
                break;
            }
            tokio::time::sleep(poll.saturating_sub(pass_start.elapsed())).await;
        }
        let out = json!({"passes": passes, "files": total.files, "objects": total.objects, "bytes": total.bytes,
                         "waiting": total.waiting, "ms": start.elapsed().as_millis()});
        println!("{out}");
        Ok::<Value, Error>(out)
    }))
    .await
}
