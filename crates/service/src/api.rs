//! The HTTP API (API Gateway -> `obs-query-api`), as the current one:
//!
//! - `POST /v1/query` (API key) and `POST /v1/app/query` (signed-in user): a query as a job, run by
//!   the coordinator and waited for up to `SYNC_DEADLINE_S` (`"async": true`: not waited for), else
//!   `202 {job, status: running}`;
//! - `GET` / `DELETE .../query/{job}`: a job's answer, or cancel it;
//! - `GET /v1/app/me`: who the signed-in user is.
//!
//! The tenant comes only from the authorizer (the key's `tenant`, or the user's `custom:tenant`).

use std::future::Future;

use serde_json::{Value, json};

use crate::http;
use crate::jobs::{self, JobStore, STORE_MARGIN_S, SYNC_DEADLINE_S};
use crate::limits::{Limits, Table};

/// Why the coordinator wasn't run or didn't answer in time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoordinatorError {
    /// Lambda refused the call (throttled, out of capacity): the query never started.
    Unavailable(String),
    /// It failed otherwise.
    Failed(String),
}

/// Runs a job in the coordinator, waiting up to `wait_s` for its answer (0: not waiting) -> the
/// answer, or None while it runs on.
pub trait Coordinator: Sync {
    /// Invokes the coordinator with `payload`.
    fn run(
        &self,
        payload: Value,
        wait_s: f64,
    ) -> impl Future<Output = Result<Option<Value>, CoordinatorError>> + Send;
}

fn tenant_ok(t: &str) -> bool {
    let b = t.as_bytes();
    (3..=40).contains(&b.len())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && b[0] != b'-'
        && b[b.len() - 1] != b'-'
}

fn iso(epoch: f64) -> String {
    #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
    chrono::DateTime::from_timestamp(epoch as i64, 0)
        .map_or_else(String::new, |t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

/// Answers one API Gateway event. `new_job` makes a fresh job id (32 hex digits).
pub async fn handle<S: JobStore, T: Table, C: Coordinator>(
    event: &Value,
    limits: &Limits<T>,
    store: &S,
    coordinator: &C,
    now: f64,
    new_job: impl FnOnce() -> String,
) -> Value {
    let auth = &event["requestContext"]["authorizer"];
    let claims = &auth["claims"];
    let tenant = auth["tenant"]
        .as_str()
        .or_else(|| claims["custom:tenant"].as_str())
        .unwrap_or_default()
        .to_owned();
    if !tenant_ok(&tenant) {
        return http::error(401, "no tenant for this key or user", None);
    }
    if event["resource"] == "/v1/app/me" {
        return http::answer(200, &json!({"tenant": tenant, "email": claims["email"]}), None);
    }
    let job_param = event["pathParameters"]["job"].as_str().unwrap_or_default();
    match event["httpMethod"].as_str() {
        Some("GET") => return jobs::job_status(store, &tenant, job_param, now).await,
        Some("DELETE") => return jobs::cancel_job(store, &tenant, job_param).await,
        _ => {}
    }
    if let Some(refused) = limits.over_limit(&tenant, "query").await {
        return refused;
    }
    let body = event["body"].as_str().unwrap_or_default();
    let body = if event["isBase64Encoded"].as_bool().unwrap_or(false) {
        decode_base64(body).unwrap_or_default()
    } else {
        body.to_owned()
    };
    let Ok(q) = serde_json::from_str::<Value>(&body) else {
        return http::error(400, "body must be a JSON query", None);
    };
    let Value::Object(mut q) = q else {
        return http::error(400, "body must be a JSON object", None);
    };
    let is_async = q.remove("async").is_some_and(|v| v.as_bool().unwrap_or(false));
    if is_async && let Some(refused) = limits.over_limit(&tenant, "job").await {
        return refused;
    }
    let job = new_job();
    if let Some(refused) = limits.take_slot(&tenant, &job).await {
        return refused;
    }
    if let Err(e) = store
        .put(&tenant, &job, &json!({"status": "running", "started": iso(now)}))
        .await
    {
        limits.give_back_slot(&tenant, &job).await;
        return http::error(500, &format!("the query couldn't start: {e}"), None);
    }
    let wait_s = if is_async { 0.0 } else { SYNC_DEADLINE_S };
    let payload = json!({"answer_job": {"id": job, "tenant": tenant, "query": Value::Object(q),
                                        "store_after": now + wait_s - STORE_MARGIN_S, "started": now}});
    match coordinator.run(payload, wait_s).await {
        Ok(Some(answer)) => answer,
        Ok(None) => http::answer(
            202,
            &json!({"job": job, "status": "running",
                    "message": "the query runs in the background; GET /v1/app/query/{job} (or /v1/query/{job}) for its answer"}),
            None,
        ),
        Err(e) => {
            // The coordinator refused the call, so the query never started: free its slot now.
            limits.give_back_slot(&tenant, &job).await;
            let out = match &e {
                CoordinatorError::Unavailable(msg) => jobs::unavailable(msg),
                CoordinatorError::Failed(_) => http::error(500, "the query couldn't start", None),
            };
            let _ = store
                .put(&tenant, &job, &json!({"status": "done", "answer": out}))
                .await;
            out
        }
    }
}

/// API Gateway's binary bodies (standard base64).
fn decode_base64(text: &str) -> Option<String> {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(text.trim())
        .ok()?;
    String::from_utf8(bytes).ok()
}
