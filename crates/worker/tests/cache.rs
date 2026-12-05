//! The per-file result cache gives the same answers as no cache, reuses files' answers across queries,
//! also when the time range moves (for files wholly inside it), and never reuses an answer that
//! depends on the range. An in-memory store stands in for S3.

use std::sync::Arc;

use leasyd_query::{FileRef, Query};
use leasyd_worker::cache::{CacheStats, StoreCache, handle_cached};
use leasyd_worker::{Request, handle};
use object_store::memory::InMemory;
use serde_json::Value;

fn fixture(name: &str) -> String {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(name)
        .canonicalize()
        .unwrap()
        .display()
        .to_string()
}

/// The logs fixture (rows from 20:00:03 to 20:02:11 on 2026-01-17), as the lookup describes it.
fn logs(kind: &str) -> FileRef {
    let path = fixture("logs.parquet");
    FileRef {
        size_bytes: std::fs::metadata(&path).unwrap().len(),
        file_path: path,
        kind: kind.into(),
        min_ts: "2026-01-17T20:00:03.175602Z".into(),
        max_ts: "2026-01-17T20:02:11.970725Z".into(),
        range: None,
        row_groups: None,
        row_group_count: None,
    }
}

fn spans() -> FileRef {
    let path = fixture("spans.parquet");
    FileRef {
        size_bytes: std::fs::metadata(&path).unwrap().len(),
        file_path: path,
        kind: "parquet".into(),
        min_ts: "2026-01-17T20:00:00.085790Z".into(),
        max_ts: "2026-01-17T20:00:55.776419Z".into(),
        range: None,
        row_groups: None,
        row_group_count: None,
    }
}

fn req(query: &str, files: Vec<FileRef>) -> Request {
    let query: Query = serde_json::from_str(query).unwrap();
    Request {
        tenant: "acme".into(),
        query,
        files,
    }
}

fn rows(out: &leasyd_worker::Output) -> Vec<String> {
    let mut r: Vec<String> = out
        .to_partial()
        .rows
        .iter()
        .map(|x| Value::from(x.clone()).to_string())
        .collect();
    r.sort();
    r
}

fn cache() -> StoreCache {
    StoreCache {
        store: Arc::new(InMemory::new()),
        prefix: "_engine/cache".into(),
    }
}

const BY_SEVERITY: &str = r#"{"start":"2026-01-17T19:00:00Z","end":"2026-01-17T21:00:00Z","group_by":["severity_text"],
  "aggs":[{"fn":"count"},{"fn":"p95","field":"attributes.rum.vital.value"}]}"#;

#[tokio::test]
async fn second_run_is_served_from_the_cache_with_the_same_answer() {
    let c = cache();
    let r = req(BY_SEVERITY, vec![logs("parquet")]);
    let plain = handle(&r, &Vec::new()).await.unwrap();
    let (cold, s1) = handle_cached(&r, &Vec::new(), &c).await.unwrap();
    let (warm, s2) = handle_cached(&r, &Vec::new(), &c).await.unwrap();
    assert_eq!(s1, CacheStats { hits: 0, misses: 1 });
    assert_eq!(s2, CacheStats { hits: 1, misses: 0 });
    assert_eq!(rows(&cold), rows(&plain));
    assert_eq!(rows(&warm), rows(&plain));
    // Histogram rows in any order (the merge adds them up).
    let hist = |o: &leasyd_worker::Output| {
        let mut h: Vec<String> = o
            .to_partial()
            .histograms
            .iter()
            .flat_map(|(i, rs)| rs.iter().map(move |r| format!("{i}{r:?}")))
            .collect();
        h.sort();
        h
    };
    assert_eq!(hist(&warm), hist(&plain));
    assert!(!hist(&plain).is_empty());
}

#[tokio::test]
async fn a_moving_window_reuses_files_wholly_inside_it() {
    let c = cache();
    let at = |start: &str, end: &str| {
        req(
            &format!(r#"{{"start":"{start}","end":"{end}","group_by":["severity_text"]}}"#),
            vec![logs("parquet")],
        )
    };
    let (_, s1) = handle_cached(
        &at("2026-01-17T19:00:00Z", "2026-01-17T21:00:00Z"),
        &Vec::new(),
        &c,
    )
    .await
    .unwrap();
    let (_, s2) = handle_cached(
        &at("2026-01-17T19:01:00Z", "2026-01-17T21:01:00Z"),
        &Vec::new(),
        &c,
    )
    .await
    .unwrap();
    assert_eq!(
        (s1.misses, s2.hits),
        (1, 1),
        "the file is inside both ranges: one key"
    );
}

#[tokio::test]
async fn a_file_partly_inside_the_range_is_not_reused_for_another_range() {
    let c = cache();
    let at = |start: &str, end: &str| {
        req(
            &format!(r#"{{"start":"{start}","end":"{end}","group_by":["severity_text"]}}"#),
            vec![logs("parquet")],
        )
    };
    let a = at("2026-01-17T20:01:00Z", "2026-01-17T21:00:00Z");
    let b = at("2026-01-17T20:02:00Z", "2026-01-17T21:00:00Z");
    let (out_a, _) = handle_cached(&a, &Vec::new(), &c).await.unwrap();
    let (out_b, sb) = handle_cached(&b, &Vec::new(), &c).await.unwrap();
    assert_eq!(sb, CacheStats { hits: 0, misses: 1 });
    assert_eq!(rows(&out_a), rows(&handle(&a, &Vec::new()).await.unwrap()));
    assert_eq!(rows(&out_b), rows(&handle(&b, &Vec::new()).await.unwrap()));
    assert_ne!(rows(&out_a), rows(&out_b));
}

#[tokio::test]
async fn searches_over_cached_files_stay_newest_first_and_within_the_limit() {
    let store = cache();
    let search = r#"{"signal":"logs","start":"2026-01-17T19:00:00Z","end":"2026-01-17T21:00:00Z","search":{"limit":7}}"#;
    // The same file twice, as two byte ranges that both cover it: two cache entries.
    let mut first = logs("parquet");
    let mut second = logs("parquet");
    first.range = Some((0, first.size_bytes));
    second.range = Some((0, second.size_bytes + 1));
    let request = req(search, vec![first, second]);
    for _ in 0..2 {
        let (out, _) = handle_cached(&request, &Vec::new(), &store).await.unwrap();
        let partial = out.to_partial();
        assert_eq!(partial.rows.len(), 7);
        let ts: Vec<&str> = partial.rows.iter().map(|row| row[0].as_str().unwrap()).collect();
        assert!(ts.windows(2).all(|pair| pair[0] >= pair[1]), "{ts:?}");
    }
}

#[tokio::test]
async fn fast_lane_files_are_not_cached_and_signals_do_not_mix() {
    let c = cache();
    let r = req(BY_SEVERITY, vec![logs("raw")]);
    let (_, s1) = handle_cached(&r, &Vec::new(), &c).await.unwrap();
    let (_, s2) = handle_cached(&r, &Vec::new(), &c).await.unwrap();
    assert_eq!((s1, s2), (CacheStats::default(), CacheStats::default()));
    let t = req(
        r#"{"signal":"traces","start":"2026-01-17T19:00:00Z","end":"2026-01-17T21:00:00Z","group_by":["name"]}"#,
        vec![spans()],
    );
    let (out, s) = handle_cached(&t, &Vec::new(), &c).await.unwrap();
    assert_eq!(s.misses, 1);
    assert_eq!(out.to_partial().rows.len(), 2);
}
