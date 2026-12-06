//! `obs-compaction-dispatcher` (scheduled): plans every closed raw hour and starts a worker
//! (`WORKER_FUNCTION`) per plan, as `handler.dispatcher`. See `leasyd_compact::worker`.

use std::sync::Arc;

use aws_sdk_lambda::primitives::Blob;
use aws_sdk_lambda::types::InvocationType;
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
    let lam = aws_sdk_lambda::Client::new(&aws);
    let worker = std::env::var("WORKER_FUNCTION")?;
    let (cfg, store, cat, lam, worker) = (&cfg, &store, &cat, &lam, &worker);
    lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| async move {
        let owner = event.context.request_id.clone();
        let invoke = move |payload: Value| -> futures::future::BoxFuture<'static, Result<(), String>> {
            let lam = lam.clone();
            let worker = worker.clone();
            Box::pin(async move {
                let body = serde_json::to_vec(&payload).map_err(|e| e.to_string())?;
                lam.invoke()
                    .function_name(worker)
                    .invocation_type(InvocationType::Event)
                    .payload(Blob::new(body))
                    .send()
                    .await
                    .map(|_| ())
                    .map_err(|e| format!("{e:?}"))
            })
        };
        let out = leasyd_compact::worker::dispatch(store.as_ref(), cat, cfg, &owner, now(), &invoke).await?;
        Ok::<Value, Error>(out)
    }))
    .await
}
