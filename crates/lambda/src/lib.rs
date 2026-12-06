//! What the engine's Lambda functions share: checking the tenant, reading S3 as the tenant, and
//! running workers as Lambda invocations. The binaries in `src/bin` only wire these to the runtime.
//!
//! Tenant isolation: a worker reads S3 only with credentials of the tenant reader role, assumed with
//! the tenant as a session tag (as the current engine does), so IAM refuses any object outside that
//! tenant's prefix even if a bug asked for one.

pub mod compaction_catalog;
pub mod compaction_settings;
pub mod ingest_tenants;
pub mod jobstore;
pub mod tenants;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aws_sdk_lambda::primitives::Blob;
use leasyd_coordinator::Workers;
use leasyd_query::{Partial, QueryError};
use leasyd_worker::sql::{SqlAnswer, SqlRequest};
use leasyd_worker::{Request, Stores};
use object_store::aws::AmazonS3Builder;
use object_store::{ObjectStore, ObjectStoreExt};

const SESSION: Duration = Duration::from_hours(1);
const RENEW_BEFORE: Duration = Duration::from_mins(5);

/// Whether a tenant name is valid (the current engine's rule: lowercase letters, digits and dashes).
#[must_use]
pub fn valid_tenant(t: &str) -> bool {
    let b = t.as_bytes();
    (3..=40).contains(&b.len())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && b[0] != b'-'
        && b[b.len() - 1] != b'-'
}

/// A required setting.
pub fn env(name: &str) -> Result<String, QueryError> {
    std::env::var(name).map_err(|_| QueryError::Engine(format!("{name} is not set")))
}

/// The buckets of a request's `s3://` files.
#[must_use]
pub fn buckets(req: &Request) -> Vec<String> {
    let mut out: Vec<String> = req
        .files
        .iter()
        .filter_map(|f| f.file_path.strip_prefix("s3://"))
        .filter_map(|rest| rest.split('/').next())
        .map(str::to_owned)
        .collect();
    out.sort();
    out.dedup();
    out
}

struct Creds {
    key: String,
    secret: String,
    token: String,
    until: Instant,
}

/// S3 access as each tenant, via the tenant reader role; credentials are kept while still valid.
pub struct TenantS3 {
    sts: aws_sdk_sts::Client,
    role: String,
    region: String,
    cache: Mutex<HashMap<String, Arc<Creds>>>,
}

impl TenantS3 {
    /// From the Lambda's own AWS configuration and `TENANT_READER_ROLE_ARN`.
    pub async fn from_env() -> Result<Self, QueryError> {
        let config = aws_config::load_from_env().await;
        let region = config
            .region()
            .map_or_else(|| "us-east-1".into(), ToString::to_string);
        Ok(Self {
            sts: aws_sdk_sts::Client::new(&config),
            role: env("TENANT_READER_ROLE_ARN")?,
            region,
            cache: Mutex::default(),
        })
    }

    async fn creds(&self, tenant: &str) -> Result<Arc<Creds>, QueryError> {
        if let Some(c) = self.cache.lock().ok().and_then(|m| m.get(tenant).cloned())
            && c.until > Instant::now() + RENEW_BEFORE
        {
            return Ok(c);
        }
        let tag = aws_sdk_sts::types::Tag::builder()
            .key("tenant")
            .value(tenant)
            .build()
            .map_err(|e| QueryError::Engine(e.to_string()))?;
        let out = self
            .sts
            .assume_role()
            .role_arn(&self.role)
            .role_session_name(format!("engine-{tenant}").chars().take(64).collect::<String>())
            .duration_seconds(i32::try_from(SESSION.as_secs()).unwrap_or(3600))
            .tags(tag)
            .send()
            .await
            .map_err(|e| QueryError::Engine(format!("assuming the tenant reader role: {e}")))?;
        let c = out
            .credentials()
            .ok_or_else(|| QueryError::Engine("no credentials returned".into()))?;
        let creds = Arc::new(Creds {
            key: c.access_key_id().to_owned(),
            secret: c.secret_access_key().to_owned(),
            token: c.session_token().to_owned(),
            until: Instant::now() + SESSION,
        });
        if let Ok(mut m) = self.cache.lock() {
            m.insert(tenant.to_owned(), Arc::clone(&creds));
        }
        Ok(creds)
    }

    /// The tenant's credentials: (access key, secret key, session token).
    ///
    /// # Errors
    /// The role can't be assumed.
    pub async fn keys(&self, tenant: &str) -> Result<(String, String, String), QueryError> {
        let c = self.creds(tenant).await?;
        Ok((c.key.clone(), c.secret.clone(), c.token.clone()))
    }

    /// Object stores for a request's buckets, reading as its tenant.
    pub async fn stores(&self, req: &Request) -> Result<Stores, QueryError> {
        self.stores_for(&req.tenant, buckets(req)).await
    }

    /// Object stores for some buckets, reading as a tenant (keyed `s3://bucket`).
    pub async fn stores_for(&self, tenant: &str, buckets: Vec<String>) -> Result<Stores, QueryError> {
        let creds = self.creds(tenant).await?;
        let mut out: Stores = Vec::new();
        for bucket in buckets {
            let s3 = AmazonS3Builder::new()
                .with_bucket_name(&bucket)
                .with_region(&self.region)
                .with_access_key_id(&creds.key)
                .with_secret_access_key(&creds.secret)
                .with_token(&creds.token)
                .build()
                .map_err(|e| QueryError::Engine(e.to_string()))?;
            out.push((format!("s3://{bucket}"), Arc::new(s3) as Arc<dyn ObjectStore>));
        }
        Ok(out)
    }
}

/// Where workers hand over answers too big for a Lambda response: `RESULTS_BUCKET` (a bucket whose
/// lifecycle rule deletes objects after a day), read and written with the function's own role.
/// -> (the store, its URL `s3://bucket`).
pub fn results_store() -> Result<(Arc<dyn ObjectStore>, String), QueryError> {
    let bucket = env("RESULTS_BUCKET")?;
    let s3 = AmazonS3Builder::from_env()
        .with_bucket_name(&bucket)
        .build()
        .map_err(|e| QueryError::Engine(e.to_string()))?;
    Ok((Arc::new(s3), format!("s3://{bucket}")))
}

/// Where a tenant's file indexes are kept in the results bucket: `INDEX_PREFIX` (default
/// `_engine/index`) and the tenant.
#[must_use]
pub fn index_prefix(tenant: &str) -> String {
    let base = std::env::var("INDEX_PREFIX").unwrap_or_else(|_| "_engine/index".into());
    format!("{base}/{tenant}")
}

/// A unique key for one handed-over answer.
#[must_use]
pub fn result_key(tenant: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    format!(
        "_engine/results/{tenant}/{}-{}-{}.json",
        now.as_nanos(),
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

/// Workers that are invocations of the worker Lambda function.
pub struct LambdaWorkers {
    /// The Lambda client.
    pub client: aws_sdk_lambda::Client,
    /// The worker function's name.
    pub function: String,
    /// Where big answers are handed over (see `results_store`).
    pub results: (Arc<dyn ObjectStore>, String),
}

impl LambdaWorkers {
    /// Invokes the worker function -> its JSON answer (`{"error": ...}` as a bad query).
    async fn invoke(&self, payload: Vec<u8>) -> Result<serde_json::Value, QueryError> {
        let out = self
            .client
            .invoke()
            .function_name(&self.function)
            .payload(Blob::new(payload))
            .send()
            .await
            .map_err(|e| QueryError::Engine(format!("invoking a worker: {e}")))?;
        let body = out.payload().map(Blob::as_ref).unwrap_or_default();
        if let Some(err) = out.function_error() {
            return Err(QueryError::Engine(format!(
                "a worker failed ({err}): {}",
                String::from_utf8_lossy(body)
            )));
        }
        let v: serde_json::Value =
            serde_json::from_slice(body).map_err(|e| QueryError::Engine(e.to_string()))?;
        if let Some(msg) = v.get("error").and_then(|m| m.as_str()) {
            return Err(QueryError::Bad(msg.to_owned()));
        }
        Ok(v)
    }
}

impl Workers for LambdaWorkers {
    async fn run(&self, req: Request) -> Result<Partial, QueryError> {
        let payload = serde_json::to_vec(&req).map_err(|e| QueryError::Engine(e.to_string()))?;
        let v = self.invoke(payload).await?;
        let reply: leasyd_worker::Reply =
            serde_json::from_value(v).map_err(|e| QueryError::Engine(e.to_string()))?;
        let reply = reply.resolve(self.results.0.as_ref(), &self.results.1).await?;
        let mut partial = reply.to_output()?.to_partial();
        (partial.cache_hits, partial.cache_misses) = (reply.cache_hits, reply.cache_misses);
        Ok(partial)
    }

    async fn run_sql(&self, req: SqlRequest) -> Result<SqlAnswer, QueryError> {
        let payload = serde_json::to_vec(&req).map_err(|e| QueryError::Engine(e.to_string()))?;
        let mut v = self.invoke(payload).await?;
        // An answer too big for a Lambda response was put in the results bucket.
        if let Some(location) = v.get("location").and_then(|l| l.as_str()).map(str::to_owned) {
            let key = location
                .strip_prefix(&format!("{}/", self.results.1))
                .ok_or_else(|| QueryError::Engine(format!("unexpected answer location {location}")))?;
            let path = object_store::path::Path::from(key);
            let bytes = self
                .results
                .0
                .get(&path)
                .await
                .map_err(|e| QueryError::Engine(e.to_string()))?
                .bytes()
                .await
                .map_err(|e| QueryError::Engine(e.to_string()))?;
            let _ = self.results.0.delete(&path).await;
            v = serde_json::from_slice(&bytes).map_err(|e| QueryError::Engine(e.to_string()))?;
        }
        serde_json::from_value(v).map_err(|e| QueryError::Engine(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenants_follow_the_current_rule() {
        for ok in ["acme", "abcd-ltd", "a1b"] {
            assert!(valid_tenant(ok), "{ok}");
        }
        for bad in ["ab", "-acme", "acme-", "Acme", "ac_me", "a/b", &"a".repeat(41)] {
            assert!(!valid_tenant(bad), "{bad}");
        }
    }

    #[test]
    fn buckets_of_a_request() {
        let req: Request = serde_json::from_str(
            r#"{"tenant":"acme","query":{"start":"2026-01-01T00:00:00Z","end":"2026-01-01T01:00:00Z"},
                "files":[{"file_path":"s3://b1/x.parquet"},{"file_path":"s3://b1/y.parquet"},
                         {"file_path":"s3://b2/z.parquet"},{"file_path":"/local/w.parquet"}]}"#,
        )
        .unwrap();
        assert_eq!(buckets(&req), vec!["b1", "b2"]);
    }
}
