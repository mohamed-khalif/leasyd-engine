//! The query worker Lambda: `leasyd_worker::Request` in, `leasyd_worker::Reply` out (Arrow IPC inline,
//! or the S3 location of an answer too big for a Lambda response), or `{"error": ...}` for a bad
//! query. Reads S3 as the request's tenant.

use std::sync::Arc;

use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_lambda::{TenantS3, result_key, results_store, valid_tenant};
use leasyd_query::QueryError;
use leasyd_worker::Request;
use object_store::ObjectStore;
use serde_json::{Value, json};

type Results = (Arc<dyn ObjectStore>, String);

async fn handle(s3: &TenantS3, results: &Results, event: LambdaEvent<Request>) -> Result<Value, Error> {
    let req = event.payload;
    if !valid_tenant(&req.tenant) {
        return Ok(json!({"error": "bad tenant"}));
    }
    let stores = s3.stores(&req).await?;
    match leasyd_worker::handle(&req, &stores).await {
        Ok(output) => {
            let reply = output
                .to_reply()?
                .fit(results.0.as_ref(), &results.1, &result_key(&req.tenant))
                .await?;
            Ok(serde_json::to_value(reply)?)
        }
        Err(QueryError::Bad(msg)) => Ok(json!({"error": msg})),
        Err(e) => Err(e.into()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let s3 = Arc::new(TenantS3::from_env().await?);
    let results = Arc::new(results_store()?);
    lambda_runtime::run(service_fn(move |e| {
        let (s3, results) = (Arc::clone(&s3), Arc::clone(&results));
        async move { handle(&s3, &results, e).await }
    }))
    .await
}
