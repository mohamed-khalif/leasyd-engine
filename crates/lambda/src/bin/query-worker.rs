//! The query worker Lambda: `leasyd_worker::Request` in, `leasyd_worker::Reply` out (Arrow IPC inline,
//! or the S3 location of an answer too big for a Lambda response), or `{"error": ...}` for a bad
//! query. Reads S3 as the request's tenant; keeps and reuses each compacted file's answer (the
//! per-file result cache, `leasyd_worker::cache`).

use std::sync::Arc;

use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_lambda::{TenantS3, result_key, results_store, valid_tenant};
use leasyd_query::QueryError;
use leasyd_worker::Request;
use leasyd_worker::cache::{StoreCache, handle_cached};
use leasyd_worker::sql::SqlRequest;
use object_store::{ObjectStore, ObjectStoreExt};
use serde_json::{Value, json};

type Results = (Arc<dyn ObjectStore>, String);

/// How long a warm-up call holds its container.
const WARM_HOLD: std::time::Duration = std::time::Duration::from_millis(250);

async fn handle(
    s3: &TenantS3,
    results: &Results,
    cache: &StoreCache,
    event: LambdaEvent<Value>,
) -> Result<Value, Error> {
    // A warm-up call from the coordinator's schedule: held briefly, so parallel calls each keep
    // their own container warm.
    if event.payload.get("warm").is_some() {
        tokio::time::sleep(WARM_HOLD).await;
        return Ok(json!({"warm": true}));
    }
    if event.payload.get("sql").is_some() {
        let req: SqlRequest = serde_json::from_value(event.payload)?;
        return handle_sql(s3, results, req).await;
    }
    let req: Request = serde_json::from_value(event.payload)?;
    if !valid_tenant(&req.tenant) {
        return Ok(json!({"error": "bad tenant"}));
    }
    let stores = s3.stores(&req).await?;
    match handle_cached(&req, &stores, cache).await {
        Ok((output, stats)) => {
            let reply = output
                .to_reply()?
                .fit(results.0.as_ref(), &results.1, &result_key(&req.tenant))
                .await?;
            let reply = leasyd_worker::Reply {
                cache_hits: stats.hits,
                cache_misses: stats.misses,
                ..reply
            };
            Ok(serde_json::to_value(reply)?)
        }
        Err(QueryError::Bad(msg)) => Ok(json!({"error": msg})),
        Err(e) => Err(e.into()),
    }
}

/// A SQL request: the answer, or where it was put when too big for a Lambda response.
async fn handle_sql(s3: &TenantS3, results: &Results, req: SqlRequest) -> Result<Value, Error> {
    if !valid_tenant(&req.tenant) {
        return Ok(json!({"error": "bad tenant"}));
    }
    let mut buckets: Vec<String> = req
        .tables
        .values()
        .flatten()
        .filter_map(|f| {
            f.file_path
                .strip_prefix("s3://")?
                .split('/')
                .next()
                .map(str::to_owned)
        })
        .collect();
    buckets.sort();
    buckets.dedup();
    let stores = s3.stores_for(&req.tenant, buckets).await?;
    match leasyd_worker::sql::run(&req, &stores).await {
        Ok(answer) => {
            let body = serde_json::to_vec(&answer)?;
            if body.len() <= leasyd_worker::wire::MAX_INLINE_BYTES {
                return Ok(serde_json::from_slice(&body)?);
            }
            let key = result_key(&req.tenant);
            results
                .0
                .put(&object_store::path::Path::from(key.as_str()), body.into())
                .await?;
            Ok(json!({"location": format!("{}/{key}", results.1)}))
        }
        Err(QueryError::Bad(msg)) => Ok(json!({"error": msg})),
        Err(e) => Err(e.into()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let s3 = Arc::new(TenantS3::from_env().await?);
    let results = Arc::new(results_store()?);
    // The per-file result cache, in the results bucket (its lifecycle rule expires entries).
    let cache = Arc::new(StoreCache {
        store: Arc::clone(&results.0),
        prefix: std::env::var("CACHE_PREFIX").unwrap_or_else(|_| "_engine/cache".into()),
    });
    lambda_runtime::run(service_fn(move |e| {
        let (s3, results, cache) = (Arc::clone(&s3), Arc::clone(&results), Arc::clone(&cache));
        async move { handle(&s3, &results, &cache, e).await }
    }))
    .await
}
