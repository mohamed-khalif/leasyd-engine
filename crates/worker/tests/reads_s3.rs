//! A worker reads `s3://` files through the object store it is given, and gives the same answer as
//! over the same files on disk. (An in-memory store stands in for S3: no network, no AWS.)

use std::sync::Arc;

use leasyd_query::{FileRef, Query};
use leasyd_worker::{Request, Stores, handle};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, memory::InMemory, path::Path};

fn fixture(name: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(name)
}

fn file(path: String, size: u64) -> FileRef {
    FileRef {
        file_path: path,
        size_bytes: size,
        kind: "parquet".into(),
        min_ts: String::new(),
        max_ts: String::new(),
        range: None,
        row_groups: None,
        row_group_count: None,
    }
}

#[tokio::test]
async fn s3_and_local_files_give_the_same_answer() {
    let bytes = std::fs::read(fixture("logs.parquet")).unwrap();
    let size = bytes.len() as u64;
    let store = Arc::new(InMemory::new());
    let key = "data/tenant=acme/logs/dt=2026-01-17/hour=20/service=shop-web/part-1.parquet";
    store
        .put(&Path::from(key), PutPayload::from(bytes))
        .await
        .unwrap();
    let stores: Stores = vec![("s3://test-bucket".into(), store as Arc<dyn ObjectStore>)];

    let query: Query = serde_json::from_str(
        r#"{"signal":"logs","start":"2026-01-17T19:00:00Z","end":"2026-01-17T21:00:00Z","group_by":["severity_text"]}"#,
    )
    .unwrap();
    let over_s3 = handle(
        &Request {
            tenant: "acme".into(),
            query: query.clone(),
            files: vec![file(format!("s3://test-bucket/{key}"), size)],
        },
        &stores,
    )
    .await
    .unwrap();
    let local = fixture("logs.parquet")
        .canonicalize()
        .unwrap()
        .display()
        .to_string();
    let on_disk = handle(
        &Request {
            tenant: "acme".into(),
            query,
            files: vec![file(local, size)],
        },
        &Vec::new(),
    )
    .await
    .unwrap();
    let (over_s3, on_disk) = (over_s3.to_partial(), on_disk.to_partial());
    assert!(!over_s3.rows.is_empty());
    let sorted = |mut r: Vec<Vec<serde_json::Value>>| {
        r.sort_by_key(|x| serde_json::to_string(x).unwrap());
        r
    };
    assert_eq!(sorted(over_s3.rows), sorted(on_disk.rows));
}

#[tokio::test]
async fn no_parquet_files_is_an_empty_answer() {
    let query: Query =
        serde_json::from_str(r#"{"start":"2026-01-17T19:00:00Z","end":"2026-01-17T21:00:00Z"}"#).unwrap();
    let raw = file("s3://test-bucket/_incoming/x.json.gz".into(), 10);
    let out = handle(
        &Request {
            tenant: "acme".into(),
            query,
            files: vec![raw],
        },
        &Vec::new(),
    )
    .await
    .unwrap();
    assert!(out.to_partial().rows.is_empty());
}
