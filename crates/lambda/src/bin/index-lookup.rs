//! `obs-index-lookup`: which files could hold a query's rows, as `lookup.py`. See
//! `leasyd_compact::lookup`. The event is `{"tenant", "start", "end", "signal", "services", "match"}`;
//! the answer `{"files", "stats"}`. The catalog and the bucket are read as the tenant (the tenant
//! reader role, with the tenant as a session tag), so IAM refuses anything outside it.
//! Settings: `BUCKET`, `INDEX_TABLE`, `TENANT_READER_ROLE_ARN`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_compact::lookup::{Request, check, lookup};
use leasyd_lambda::TenantS3;
use leasyd_lambda::compaction_catalog::DynamoCatalog;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use serde_json::Value;

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// A tenant's clients, kept while its credentials are the same (warm invocations reuse their
/// connections).
type Clients = (String, Arc<DynamoCatalog>, Arc<dyn ObjectStore>);

struct Ctx {
    aws: aws_config::SdkConfig,
    tenants: TenantS3,
    bucket: String,
    index: String,
    clients: Mutex<HashMap<String, Clients>>,
}

impl Ctx {
    async fn clients(&self, tenant: &str) -> Result<(Arc<DynamoCatalog>, Arc<dyn ObjectStore>), Error> {
        let (key, secret, token) = self.tenants.keys(tenant).await?;
        if let Some((t, cat, store)) = self.clients.lock().ok().and_then(|m| m.get(tenant).cloned())
            && t == token
        {
            return Ok((cat, store));
        }
        let creds = aws_sdk_dynamodb::config::Credentials::new(
            &key,
            &secret,
            Some(token.clone()),
            None,
            "tenant-reader",
        );
        let conf = aws_sdk_dynamodb::config::Builder::from(&self.aws)
            .credentials_provider(creds)
            .build();
        let cat = Arc::new(DynamoCatalog {
            client: aws_sdk_dynamodb::Client::from_conf(conf),
            index: self.index.clone(),
            usage: String::new(),
        });
        let mut s3 = AmazonS3Builder::new()
            .with_bucket_name(&self.bucket)
            .with_access_key_id(&key)
            .with_secret_access_key(&secret)
            .with_token(&token);
        if let Some(r) = self.aws.region() {
            s3 = s3.with_region(r.to_string());
        }
        let store: Arc<dyn ObjectStore> = Arc::new(s3.build()?);
        if let Ok(mut m) = self.clients.lock() {
            m.insert(tenant.to_owned(), (token, Arc::clone(&cat), Arc::clone(&store)));
        }
        Ok((cat, store))
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let ctx = Ctx {
        aws: aws_config::load_from_env().await,
        tenants: TenantS3::from_env().await?,
        bucket: std::env::var("BUCKET")?,
        index: std::env::var("INDEX_TABLE")?,
        clients: Mutex::default(),
    };
    let ctx = &ctx;
    lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| async move {
        let req = Request::from_event(&event.payload)?;
        // Refused before any credentials are asked for, as lookup.py.
        check(&req)?;
        let (cat, store) = ctx.clients(&req.tenant).await?;
        let out = lookup(store.as_ref(), cat.as_ref(), &req, now()).await?;
        Ok::<Value, Error>(out)
    }))
    .await
}
