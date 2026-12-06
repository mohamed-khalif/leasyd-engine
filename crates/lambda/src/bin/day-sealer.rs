//! `obs-day-sealer` (every 15 minutes): builds the day and hour ID filters from compaction's digests,
//! as `handler.sealer`. `{"only": {"tenant", "signal", "dt"[, "hour"]}}` seals that day or hour now.
//! Settings: `BUCKET`, `INDEX_TABLE`, `SEAL_AFTER_HOURS` (2), `SEAL_HOUR_AFTER_MINUTES` (20),
//! `KEEP_IDS_DAYS` (3).

use std::sync::Arc;

use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_compact::seal::{Period, SealSettings, seal_run};
use leasyd_lambda::compaction_catalog::DynamoCatalog;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use serde_json::Value;

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

fn num(name: &str, default: i64) -> i64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let aws = aws_config::load_from_env().await;
    let bucket = std::env::var("BUCKET")?;
    let store: Arc<dyn ObjectStore> =
        Arc::new(AmazonS3Builder::from_env().with_bucket_name(&bucket).build()?);
    let cat = DynamoCatalog {
        client: aws_sdk_dynamodb::Client::new(&aws),
        index: std::env::var("INDEX_TABLE")?,
        usage: String::new(),
    };
    let cfg = SealSettings {
        seal_after_hours: num("SEAL_AFTER_HOURS", 2),
        seal_hour_after_minutes: num("SEAL_HOUR_AFTER_MINUTES", 20),
        keep_ids_days: num("KEEP_IDS_DAYS", 3),
    };
    let (store, cat, cfg) = (&store, &cat, &cfg);
    lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| async move {
        let only = event.payload.get("only").map(|o| Period {
            tenant: o["tenant"].as_str().unwrap_or_default().to_owned(),
            signal: o["signal"].as_str().unwrap_or_default().to_owned(),
            day: o["dt"].as_str().unwrap_or_default().to_owned(),
            hour: o["hour"].as_str().map(str::to_owned),
        });
        if let Some(p) = &only
            && !leasyd_compact::worker::tenant_ok(&p.tenant)
        {
            return Err(Error::from(format!("invalid tenant id {:?}", p.tenant)));
        }
        // Stop starting seals 90 s before the deadline.
        let deadline = event.context.deadline.saturating_sub(90_000);
        let out_of_time = move || {
            let ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis());
            u64::try_from(ms).unwrap_or(u64::MAX) > deadline
        };
        let owner = event.context.request_id.clone();
        let out = seal_run(store.as_ref(), cat, cfg, now(), &owner, only, &out_of_time).await?;
        Ok::<Value, Error>(out)
    }))
    .await
}
