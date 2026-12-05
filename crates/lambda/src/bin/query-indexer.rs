//! The indexer Lambda: builds each given compacted Parquet file's index (`leasyd_index`) and keeps it
//! in the results bucket, where the coordinator looks for it. For a backfill, or after compaction:
//!
//! ```json
//! {"tenant": "acme", "signal": "logs", "files": ["s3://bucket/key.parquet", ...]}
//! ```
//! -> `{"indexed": n, "failed": [{"file": ..., "error": ...}]}`. Files are read as the tenant.

use std::sync::Arc;

use futures::StreamExt;
use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_lambda::{TenantS3, index_prefix, results_store, valid_tenant};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use serde::Deserialize;
use serde_json::{Value, json};

/// Files indexed at the same time.
const PARALLEL: usize = 4;

#[derive(Deserialize)]
struct Event {
    tenant: String,
    signal: String,
    files: Vec<String>,
}

fn bucket_of(file: &str) -> Option<&str> {
    file.strip_prefix("s3://").and_then(|r| r.split('/').next())
}

struct Ctx {
    s3: TenantS3,
    results: Arc<dyn ObjectStore>,
}

async fn index_one(
    store: &dyn ObjectStore,
    results: &dyn ObjectStore,
    tenant: &str,
    signal: &str,
    file: &str,
) -> Result<(), String> {
    let key = file
        .strip_prefix("s3://")
        .and_then(|rest| rest.split_once('/'))
        .map(|(_, key)| key)
        .ok_or("not an s3:// path")?;
    let bytes = store
        .get(&Path::from(key))
        .await
        .map_err(|e| e.to_string())?
        .bytes()
        .await
        .map_err(|e| e.to_string())?;
    let signal = signal.to_owned();
    let index = tokio::task::spawn_blocking(move || leasyd_index::build(&signal, &bytes))
        .await
        .map_err(|e| e.to_string())??;
    let body = leasyd_index::encode(&index)?;
    let path = Path::from(leasyd_index::key(&index_prefix(tenant), file));
    results
        .put(&path, PutPayload::from(body))
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

async fn handle(ctx: &Ctx, event: LambdaEvent<Event>) -> Result<Value, Error> {
    let Event {
        tenant,
        signal,
        files,
    } = event.payload;
    if !valid_tenant(&tenant) || leasyd_index::columns(&signal) == (&[][..], &[][..]) {
        return Ok(json!({"error": "bad tenant or signal"}));
    }
    let mut buckets: Vec<String> = files
        .iter()
        .filter_map(|f| bucket_of(f))
        .map(str::to_owned)
        .collect();
    buckets.sort();
    buckets.dedup();
    let stores = ctx.s3.stores_for(&tenant, buckets).await?;
    let results: Vec<(String, Result<(), String>)> = futures::stream::iter(files.into_iter().map(|file| {
        let (stores, tenant, signal) = (&stores, &tenant, &signal);
        async move {
            let bucket = bucket_of(&file).unwrap_or_default();
            let store = stores
                .iter()
                .find(|(url, _)| url == &format!("s3://{bucket}"))
                .map(|(_, s)| Arc::clone(s));
            let out = match store {
                Some(s) => index_one(s.as_ref(), ctx.results.as_ref(), tenant, signal, &file).await,
                None => Err("no store for this file".into()),
            };
            (file, out)
        }
    }))
    .buffer_unordered(PARALLEL)
    .collect()
    .await;
    let failed: Vec<Value> = results
        .iter()
        .filter_map(|(f, r)| r.as_ref().err().map(|e| json!({"file": f, "error": e})))
        .collect();
    Ok(json!({"indexed": results.len() - failed.len(), "failed": failed}))
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let ctx = Arc::new(Ctx {
        s3: TenantS3::from_env().await?,
        results: results_store()?.0,
    });
    lambda_runtime::run(service_fn(move |e| {
        let ctx = Arc::clone(&ctx);
        async move { handle(&ctx, e).await }
    }))
    .await
}
