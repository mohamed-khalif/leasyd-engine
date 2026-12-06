//! The ingest Lambda (`obs-ingest`, behind API Gateway): `leasyd_ingest::handle`, each request's
//! records written to the write-ahead log (`WAL_BUCKET`, an S3 Express One Zone bucket), limits,
//! drop rules and the meter in `obs-tenants` (`TENANTS_TABLE`; empty: none).
//!
//! Settings as the current ingest: `RETENTION_DAYS` (30), `MAX_FUTURE_SECONDS` (3600),
//! `RECORD_COMPRESSION` (`gzip`), `METER_FLUSH_S` (0), `CONTACT_EMAIL`.

use std::sync::Arc;

use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_ingest::meter::{Meter, Tenants};
use leasyd_ingest::wal::StoreWal;
use leasyd_ingest::{Config, Deps};
use leasyd_lambda::tenants::DynamoTenants;
use object_store::aws::AmazonS3Builder;
use serde_json::Value;

fn var(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_owned())
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// Random numbers for sampling without a trace id (xorshift, seeded from the OS).
struct Rng(u64);

impl leasyd_ingest::droprules::Random for Rng {
    fn next(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        #[allow(clippy::cast_precision_loss, reason = "53 random bits")]
        let x = (self.0 >> 11) as f64 / (1u64 << 53) as f64;
        x
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let aws = aws_config::load_from_env().await;
    let table = var("TENANTS_TABLE", "");
    let tenants: Option<Box<dyn Tenants>> = (!table.is_empty()).then(|| {
        Box::new(DynamoTenants {
            client: aws_sdk_dynamodb::Client::new(&aws),
            table,
        }) as Box<dyn Tenants>
    });
    let config = Config {
        retention_days: var("RETENTION_DAYS", "30").parse()?,
        max_future_s: var("MAX_FUTURE_SECONDS", "3600").parse()?,
        gzip_records: var("RECORD_COMPRESSION", "gzip") == "gzip",
    };
    let meter = Meter::new(
        tenants,
        var("METER_FLUSH_S", "0").parse()?,
        &var("CONTACT_EMAIL", "support@leasyd.com"),
        now(),
    );
    let bucket = std::env::var("WAL_BUCKET")?;
    let store = AmazonS3Builder::from_env()
        .with_bucket_name(&bucket)
        .with_s3_express(bucket.ends_with("--x-s3"))
        .build()?;
    let wal = StoreWal {
        store: Arc::new(store),
    };
    let seed = u64::from_str_radix(&leasyd_ingest::wal::random_id(), 16).unwrap_or(0x9e37_79b9_7f4a_7c15) | 1;
    let rng = std::sync::Mutex::new(Rng(seed));
    let (config, meter, wal, rng) = (&config, &meter, &wal, &rng);
    lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| async move {
        let mut r = Rng(rng.lock().map_or(seed, |g| g.0));
        let mut deps = Deps {
            config,
            meter,
            wal,
            rng: &mut r,
            now: now(),
        };
        let out = leasyd_ingest::handle(&event.payload, &mut deps).await;
        if let Ok(mut g) = rng.lock() {
            g.0 = r.0;
        }
        Ok::<Value, Error>(out)
    }))
    .await
}
