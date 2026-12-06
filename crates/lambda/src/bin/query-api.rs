//! The HTTP API Lambda (`obs-query-api`, behind API Gateway): `leasyd_service::api::handle`, with the
//! coordinator (`COORDINATOR_FUNCTION`, default `obs-query`) invoked and waited for up to the API's
//! deadline, job states in the data bucket and limits in `obs-tenants`.

use std::sync::Arc;
use std::time::Duration;

use aws_sdk_lambda::primitives::Blob;
use aws_sdk_lambda::types::InvocationType;
use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_lambda::jobstore::S3Jobs;
use leasyd_lambda::tenants::DynamoTenants;
use leasyd_lambda::{env, results_store};
use leasyd_service::api::{Coordinator, CoordinatorError, handle};
use leasyd_service::limits::Limits;
use leasyd_service::system_clock;
use serde_json::{Value, json};

struct LambdaCoordinator {
    client: aws_sdk_lambda::Client,
    function: String,
}

fn refused(e: &str) -> bool {
    [
        "TooManyRequests",
        "Throttl",
        "ResourceNotReady",
        "EC2ThrottledException",
        "ServiceException",
    ]
    .iter()
    .any(|k| e.contains(k))
}

impl Coordinator for LambdaCoordinator {
    async fn run(&self, payload: Value, wait_s: f64) -> Result<Option<Value>, CoordinatorError> {
        let body = serde_json::to_vec(&payload).map_err(|e| CoordinatorError::Failed(e.to_string()))?;
        let call = self
            .client
            .invoke()
            .function_name(&self.function)
            .payload(Blob::new(body));
        let fail = |e: String| {
            if refused(&e) {
                println!(
                    "{}",
                    json!({"coordinator_unavailable": e.chars().take(200).collect::<String>()})
                );
                CoordinatorError::Unavailable(
                    "the query engine is busy right now; try again in a minute".into(),
                )
            } else {
                CoordinatorError::Failed(e)
            }
        };
        if wait_s <= 0.0 {
            call.invocation_type(InvocationType::Event)
                .send()
                .await
                .map_err(|e| fail(format!("{e:?}")))?;
            return Ok(None);
        }
        // Never retried: a retry would run the query twice. Past the wait, the call runs on.
        match tokio::time::timeout(Duration::from_secs_f64(wait_s), call.send()).await {
            Err(_) => Ok(None),
            Ok(Err(e)) => Err(fail(format!("{e:?}"))),
            Ok(Ok(out)) => {
                let bytes = out.payload().map(Blob::as_ref).unwrap_or_default();
                if out.function_error().is_some() {
                    return Err(CoordinatorError::Failed(format!(
                        "query coordinator failed: {}",
                        String::from_utf8_lossy(bytes)
                            .chars()
                            .take(300)
                            .collect::<String>()
                    )));
                }
                serde_json::from_slice(bytes)
                    .map(Some)
                    .map_err(|e| CoordinatorError::Failed(e.to_string()))
            }
        }
    }
}

/// A fresh job id: 16 random bytes as hex.
fn new_job() -> String {
    let mut bytes = [0u8; 16];
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        let _ = std::io::Read::read_exact(&mut f, &mut bytes);
    }
    bytes.iter().fold(String::with_capacity(32), |mut out, b| {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
        out
    })
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let config = aws_config::load_from_env().await;
    // The coordinator may take up to its timeout; the API waits at most its own deadline.
    let lambda_config = aws_sdk_lambda::config::Builder::from(&config)
        .retry_config(aws_config::retry::RetryConfig::disabled())
        .build();
    let coordinator = Arc::new(LambdaCoordinator {
        client: aws_sdk_lambda::Client::from_conf(lambda_config),
        function: env("COORDINATOR_FUNCTION").unwrap_or_else(|_| "obs-query".into()),
    });
    let clock = system_clock();
    let limits = Arc::new(Limits::new(
        DynamoTenants {
            client: aws_sdk_dynamodb::Client::new(&config),
            table: env("TENANTS_TABLE").unwrap_or_else(|_| "obs-tenants".into()),
        },
        Arc::clone(&clock),
    ));
    let jobs = Arc::new(S3Jobs {
        store: results_store()?.0,
    });
    lambda_runtime::run(service_fn(move |e: LambdaEvent<Value>| {
        let (coordinator, limits, jobs, clock) = (
            Arc::clone(&coordinator),
            Arc::clone(&limits),
            Arc::clone(&jobs),
            Arc::clone(&clock),
        );
        async move {
            if e.payload.get("warm").is_some() {
                tokio::time::sleep(Duration::from_millis(500)).await;
                return Ok::<Value, Error>(json!({"warm": true}));
            }
            Ok(handle(
                &e.payload,
                &limits,
                jobs.as_ref(),
                coordinator.as_ref(),
                clock(),
                new_job,
            )
            .await)
        }
    }))
    .await
}
