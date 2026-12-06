//! Job states and cancel markers in the data bucket, where the current query service keeps them:
//! `_results/jobs/<tenant>/<job>.json` and `.cancel` (the bucket's lifecycle rule removes them).

use std::sync::Arc;

use leasyd_service::jobs::JobStore;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use serde_json::Value;

/// Jobs in a bucket.
pub struct S3Jobs {
    /// The data bucket.
    pub store: Arc<dyn ObjectStore>,
}

fn key(tenant: &str, job: &str, ext: &str) -> Path {
    Path::from(format!("_results/jobs/{tenant}/{job}.{ext}"))
}

/// Absent: not found, or forbidden (without `s3:ListBucket` S3 answers a missing key with 403).
fn absent(e: &object_store::Error) -> bool {
    matches!(e, object_store::Error::NotFound { .. })
        || e.to_string().contains("403")
        || e.to_string().contains("AccessDenied")
}

impl JobStore for S3Jobs {
    async fn put(&self, tenant: &str, job: &str, state: &Value) -> Result<(), String> {
        let body = serde_json::to_vec(state).map_err(|e| e.to_string())?;
        self.store
            .put(&key(tenant, job, "json"), PutPayload::from(body))
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    async fn get(&self, tenant: &str, job: &str) -> Result<Option<Value>, String> {
        match self.store.get(&key(tenant, job, "json")).await {
            Ok(r) => {
                let bytes = r.bytes().await.map_err(|e| e.to_string())?;
                serde_json::from_slice(&bytes)
                    .map(Some)
                    .map_err(|e| e.to_string())
            }
            Err(e) if absent(&e) => Ok(None),
            Err(e) => Err(e.to_string()),
        }
    }

    async fn cancel(&self, tenant: &str, job: &str) -> Result<(), String> {
        self.store
            .put(&key(tenant, job, "cancel"), PutPayload::default())
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    async fn is_cancelled(&self, tenant: &str, job: &str) -> Result<bool, String> {
        match self.store.head(&key(tenant, job, "cancel")).await {
            Ok(_) => Ok(true),
            Err(e) if absent(&e) => Ok(false),
            Err(e) => Err(e.to_string()),
        }
    }
}
