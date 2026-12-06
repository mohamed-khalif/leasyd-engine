//! `obs-recent-indexer` (each new raw file, an S3 "Object Created" event through EventBridge): the
//! fast lane, as `handler.recent_indexer`. See `leasyd_compact::worker::fast_lane`.
//! Settings: `BUCKET`, `INDEX_TABLE`, `BLOOM_ATTRIBUTES`, `MAX_ROWS_PER_FILE`, `BLOOM_INLINE_MAX_BYTES`.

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
        usage: String::new(),
    };
    let (cfg, store, cat) = (&cfg, &store, &cat);
    lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| async move {
        let out = leasyd_compact::worker::fast_lane(store.as_ref(), cat, cfg, &event.payload, now()).await?;
        Ok::<Value, Error>(out)
    }))
    .await
}
