//! A worker's answer survives the trip to the coordinator: as Arrow IPC inline, and through S3 when it
//! is too big for a Lambda response (an in-memory store stands in for S3).

use leasyd_query::{FileRef, Query};
use leasyd_worker::{Reply, Request, handle};
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};

async fn output(q: &str) -> leasyd_worker::Output {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spans.parquet")
        .canonicalize()
        .unwrap();
    let file = FileRef {
        size_bytes: std::fs::metadata(&path).unwrap().len(),
        file_path: path.display().to_string(),
        kind: "parquet".into(),
        min_ts: String::new(),
        max_ts: String::new(),
        range: None,
        row_groups: None,
        row_group_count: None,
    };
    let query: Query = serde_json::from_str(q).unwrap();
    handle(
        &Request {
            tenant: "acme".into(),
            query,
            files: vec![file],
        },
        &Vec::new(),
    )
    .await
    .unwrap()
}

const SEARCH: &str = r#"{"signal":"traces","start":"2026-01-17T19:00:00Z","end":"2026-01-17T21:00:00Z","search":{"limit":50}}"#;
const PCT: &str = r#"{"signal":"traces","start":"2026-01-17T19:00:00Z","end":"2026-01-17T21:00:00Z",
  "group_by":["name"],"aggs":[{"fn":"p95","field":"duration_ns"},{"fn":"avg","field":"duration_ns"}]}"#;

#[tokio::test]
async fn inline_arrow_gives_the_same_rows() {
    for q in [SEARCH, PCT] {
        let out = output(q).await;
        let reply: Reply =
            serde_json::from_str(&serde_json::to_string(&out.to_reply().unwrap()).unwrap()).unwrap();
        let back = reply.to_output().unwrap().to_partial();
        let direct = out.to_partial();
        assert_eq!(back.columns, direct.columns);
        assert_eq!(back.rows, direct.rows);
        assert_eq!(back.histograms, direct.histograms);
        assert!(!direct.rows.is_empty());
    }
}

#[tokio::test]
async fn a_big_answer_goes_through_s3_and_is_removed_after() {
    let store = InMemory::new();
    let out = output(SEARCH).await;
    let reply = out.to_reply().unwrap();
    let small = reply
        .clone()
        .fit_under(usize::MAX, &store, "s3://results", "k1")
        .await
        .unwrap();
    assert!(small.location.is_none() && small.main.is_some());

    let big = reply
        .fit_under(100, &store, "s3://results", "_engine/results/acme/k2.json")
        .await
        .unwrap();
    assert_eq!(
        big.location.as_deref(),
        Some("s3://results/_engine/results/acme/k2.json")
    );
    assert!(big.main.is_none());
    let path = Path::from("_engine/results/acme/k2.json");
    assert!(store.head(&path).await.is_ok());

    let resolved = big.resolve(&store, "s3://results").await.unwrap();
    assert_eq!(
        resolved.to_output().unwrap().to_partial().rows,
        out.to_partial().rows
    );
    assert!(
        store.head(&path).await.is_err(),
        "the handed-over answer is deleted once read"
    );
}
