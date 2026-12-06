//! `obs-compaction-worker`: compacts one plan (`{"tenant", "signal", "dt", "hour", "batch_id"}`) into
//! Parquet, filters, summaries and catalog entries, as `handler.worker`. See `leasyd_compact::worker`.

use std::sync::Arc;

use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_lambda::compaction_catalog::DynamoCatalog;
use leasyd_lambda::compaction_settings;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use serde_json::Value;

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let aws = aws_config::load_from_env().await;
    let cfg = compaction_settings::from_env();
    let store: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::from_env()
            .with_bucket_name(&cfg.bucket)
            .build()?,
    );
    let cat = DynamoCatalog {
        client: aws_sdk_dynamodb::Client::new(&aws),
        index: std::env::var("INDEX_TABLE")?,
        usage: std::env::var("USAGE_TABLE").unwrap_or_default(),
    };
    let (cfg, store, cat) = (&cfg, &store, &cat);
    lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| async move {
        if event.payload.get("summaries_backfill").is_some() {
            return Err(Error::from(
                "summaries_backfill is not in the Rust worker yet: run it on the Python one",
            ));
        }
        let owner = event.context.request_id.clone();
        let out =
            leasyd_compact::worker::work(store.as_ref(), cat, cfg, &event.payload, &owner, now()).await?;
        Ok::<Value, Error>(out)
    }))
    .await
}
