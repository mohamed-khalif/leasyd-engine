//! The query worker Lambda: `leasyd_worker::Request` in, `Partial` out (or `{"error": ...}` for a
//! bad query). Reads S3 as the request's tenant.

use std::sync::Arc;

use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_lambda::{MAX_RESPONSE_BYTES, TenantS3, valid_tenant};
use leasyd_query::QueryError;
use leasyd_worker::Request;
use serde_json::{Value, json};

async fn handle(s3: &TenantS3, event: LambdaEvent<Request>) -> Result<Value, Error> {
    let req = event.payload;
    if !valid_tenant(&req.tenant) {
        return Ok(json!({"error": "bad tenant"}));
    }
    let stores = s3.stores(&req).await?;
    match leasyd_worker::handle(&req, &stores).await {
        Ok(partial) => {
            let out = serde_json::to_value(&partial)?;
            if out.to_string().len() > MAX_RESPONSE_BYTES {
                return Err("this worker's answer is over Lambda's 6 MB limit; narrow the query".into());
            }
            Ok(out)
        }
        Err(QueryError::Bad(msg)) => Ok(json!({"error": msg})),
        Err(e) => Err(e.into()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let s3 = Arc::new(TenantS3::from_env().await?);
    lambda_runtime::run(service_fn(move |e| {
        let s3 = Arc::clone(&s3);
        async move { handle(&s3, e).await }
    }))
    .await
}
