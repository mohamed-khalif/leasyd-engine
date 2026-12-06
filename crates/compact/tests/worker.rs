//! Part 4 against the Python compaction Lambdas (`tests/golden/worker/state.json`, from
//! `make_worker_golden.py`): from the same bucket and catalog, the dispatcher starts the same workers
//! and they leave the same objects and catalog items (Parquet contents are part 1's test; times,
//! file sizes and the digests' order differ by design).
#![allow(
    clippy::too_many_lines,
    clippy::case_sensitive_file_extension_comparisons,
    reason = "a test, comparing step by step"
)]

use std::sync::{Arc, Mutex};

use base64::Engine as _;
use leasyd_compact::catalog::{Attr, Catalog, Item, MemCatalog};
use leasyd_compact::seal::{Period, SealSettings, seal_run};
use leasyd_compact::worker::{Settings, dispatch, fast_lane, work};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};
use serde_json::Value;

fn attr(v: &Value) -> Attr {
    let (k, x) = v.as_object().unwrap().iter().next().unwrap();
    match k.as_str() {
        "S" => Attr::S(x.as_str().unwrap().into()),
        "N" => Attr::N(x.as_str().unwrap().into()),
        "B" => Attr::B(
            base64::engine::general_purpose::STANDARD
                .decode(x.as_str().unwrap())
                .unwrap(),
        ),
        "L" => Attr::L(x.as_array().unwrap().iter().map(attr).collect()),
        "M" => Attr::M(item(x)),
        "SS" => Attr::SS(
            x.as_array()
                .unwrap()
                .iter()
                .map(|s| s.as_str().unwrap().to_owned())
                .collect(),
        ),
        "BOOL" => Attr::Bool(x.as_bool().unwrap()),
        other => panic!("attribute type {other}"),
    }
}

fn item(v: &Value) -> Item {
    v.as_object()
        .unwrap()
        .iter()
        .map(|(k, x)| (k.clone(), attr(x)))
        .collect()
}

/// Fields that differ by design: times, and Parquet sizes (another writer).
const VOLATILE: [&str; 7] = [
    "compacted_at",
    "planned_at",
    "size_bytes",
    "stored_bytes",
    "indexed_at",
    "sealed_at",
    "received_at",
];

fn normalized(items: impl Iterator<Item = Item>) -> Vec<String> {
    let mut out: Vec<String> = items
        .map(|mut it| {
            for k in VOLATILE {
                it.remove(k);
            }
            format!("{it:?}")
        })
        .collect();
    out.sort();
    out
}

fn digests(bytes: &[u8]) -> Vec<Vec<u8>> {
    let mut d: Vec<Vec<u8>> = bytes.chunks(12).map(<[u8]>::to_vec).collect();
    d.sort();
    d
}

/// The fast lane, from the raw files alone, leaves what Python's left (the "before" state).
#[tokio::test]
async fn fast_lane_as_python() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/golden/worker/state.json"
    );
    let state: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let store = InMemory::new();
    for (k, b) in state["raw"].as_object().unwrap() {
        let body = base64::engine::general_purpose::STANDARD
            .decode(b.as_str().unwrap())
            .unwrap();
        store
            .put(&Path::from(k.as_str()), PutPayload::from(body))
            .await
            .unwrap();
    }
    let cat = MemCatalog::default();
    let cfg = Settings {
        bucket: "obs-data".into(),
        ..Settings::default()
    };
    for (k, want) in state["fast_keys"]
        .as_array()
        .unwrap()
        .iter()
        .zip(state["fast_results"].as_array().unwrap())
    {
        let key = k.as_str().unwrap().replace('=', "%3D");
        let event = serde_json::json!({"detail": {"object": {"key": key}}, "time": "2026-09-26T21:05:00Z"});
        let got = fast_lane(&store, &cat, &cfg, &event, 1_796_600_000.0)
            .await
            .unwrap();
        assert_eq!(&got, want);
    }
    let problems = check_state(&store, &cat, &state["before"], "after the fast lane").await;
    assert!(
        problems.is_empty(),
        "{} differences:\n{}",
        problems.len(),
        problems.join("\n")
    );
    // Skipped: not a raw file, an unknown signal, a file already compacted.
    for (key, why) in [
        ("_incoming/_errors/x.gz", "not a raw file"),
        (
            "_incoming/tenant=acme/events/dt=2026-09-26/hour=20/x.gz",
            "unknown signal",
        ),
        (
            "_incoming/tenant=acme/logs/dt=2026-09-26/hour=20/gone.gz",
            "already compacted",
        ),
    ] {
        let event = serde_json::json!({"detail": {"object": {"key": key}}});
        let got = fast_lane(&store, &cat, &cfg, &event, 1_796_600_000.0)
            .await
            .unwrap();
        assert!(got["skipped"].as_str().unwrap().starts_with(why), "{got}");
    }
}

#[tokio::test]
async fn same_objects_and_catalog_as_python() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/golden/worker/state.json"
    );
    let state: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let store = InMemory::new();
    for (k, b) in state["before"]["objects"].as_object().unwrap() {
        let body = base64::engine::general_purpose::STANDARD
            .decode(b.as_str().unwrap())
            .unwrap();
        store
            .put(&Path::from(k.as_str()), PutPayload::from(body))
            .await
            .unwrap();
    }
    let cat = MemCatalog::default();
    let before: Vec<Item> = state["before"]["tables"]["obs-index"]
        .as_array()
        .unwrap()
        .iter()
        .map(item)
        .collect();
    cat.batch_put(before).await.unwrap();
    let cfg = Settings {
        bucket: "obs-data".into(),
        signals: vec!["logs".into(), "traces".into()],
        max_input_files: 2,
        allow_crash: true,
        ..Settings::default()
    };
    let now = 1_796_600_000.0; // well after the scenario's hours
    let invoked: Arc<Mutex<Vec<Value>>> = Arc::default();
    let sink = Arc::clone(&invoked);
    let invoke = move |p: Value| -> futures::future::BoxFuture<'static, Result<(), String>> {
        sink.lock().unwrap().push(p);
        Box::pin(async { Ok(()) })
    };
    dispatch(&store, &cat, &cfg, "req-1", now, &invoke).await.unwrap();
    let payloads = invoked.lock().unwrap().clone();
    assert_eq!(
        Value::Array(payloads.clone()),
        state["invoked"],
        "workers started"
    );
    // As Python ran it: the first worker stopped after writing its entries, then after committing.
    // Then the hour-21 chunk's worker, after writing its entries.
    for (i, crash) in [(0, "index"), (0, "commit"), (2, "index")] {
        let mut p = payloads[i].clone();
        assert_eq!(p["batch_id"], state["invoked"][i]["batch_id"]);
        p["crash_after"] = serde_json::json!(crash);
        let e = work(&store, &cat, &cfg, &p, "req-1", now).await.unwrap_err();
        assert!(e.contains(crash), "{e}");
    }
    for p in &payloads {
        work(&store, &cat, &cfg, p, "req-1", now).await.unwrap();
    }

    let mut problems = check_state(&store, &cat, &state["after"], "after the workers").await;

    // Part 5: the day sealer, as Python ran it: one hour on request, then two scheduled runs.
    let scfg = SealSettings::default();
    let hour = Period {
        tenant: "acme".into(),
        signal: "logs".into(),
        day: "2026-09-26".into(),
        hour: Some("20".into()),
    };
    let r = seal_run(&store, &cat, &scfg, now, "req-2", Some(hour), &|| false)
        .await
        .unwrap();
    assert_eq!(r, state["seal_hour"]);
    problems.extend(check_state(&store, &cat, &state["after_hour"], "after sealing the hour").await);
    let r = seal_run(&store, &cat, &scfg, now, "req-2", None, &|| false)
        .await
        .unwrap();
    assert_eq!(r, state["seal1"]);
    problems.extend(check_state(&store, &cat, &state["after_seal1"], "after sealing the days").await);
    let r = seal_run(&store, &cat, &scfg, now, "req-2", None, &|| false)
        .await
        .unwrap();
    assert_eq!(r, state["seal2"]);
    problems.extend(check_state(&store, &cat, &state["after_seal2"], "after deleting the digests").await);

    // A late raw file after the digests are gone, then a scheduled seal and a forced one of its hour.
    let late = base64::engine::general_purpose::STANDARD
        .decode(state["late_raw"].as_str().unwrap())
        .unwrap();
    store
        .put(
            &Path::from("_incoming/tenant=acme/logs/dt=2026-09-26/hour=20/late.json.gz"),
            PutPayload::from(late),
        )
        .await
        .unwrap();
    invoked.lock().unwrap().clear();
    dispatch(&store, &cat, &cfg, "req-1", now, &invoke).await.unwrap();
    let payloads = invoked.lock().unwrap().clone();
    assert_eq!(
        Value::Array(payloads.clone()),
        state["late_invoked"],
        "late workers"
    );
    for p in &payloads {
        work(&store, &cat, &cfg, p, "req-1", now).await.unwrap();
    }
    let r = seal_run(&store, &cat, &scfg, now, "req-2", None, &|| false)
        .await
        .unwrap();
    assert_eq!(r, state["seal3"]);
    let hour = Period {
        tenant: "acme".into(),
        signal: "logs".into(),
        day: "2026-09-26".into(),
        hour: Some("20".into()),
    };
    let r = seal_run(&store, &cat, &scfg, now, "req-2", Some(hour), &|| false)
        .await
        .unwrap();
    assert_eq!(r, state["seal4"]);
    problems.extend(check_state(&store, &cat, &state["after_late"], "after the late file").await);
    assert!(
        problems.is_empty(),
        "{} differences:\n{}",
        problems.len(),
        problems.join("\n")
    );
}

/// The bucket and catalog against a recorded state.
async fn check_state(store: &InMemory, cat: &MemCatalog, want_state: &Value, when: &str) -> Vec<String> {
    // Objects: the same keys; filters byte for byte, digests as sets.
    let mut problems = Vec::new();
    let want = want_state["objects"].as_object().unwrap();
    let got: Vec<String> = {
        use futures::TryStreamExt as _;
        let metas: Vec<_> = store.list(None).try_collect().await.unwrap();
        let mut v: Vec<String> = metas.into_iter().map(|m| m.location.to_string()).collect();
        v.sort();
        v
    };
    let want_keys: Vec<String> = want.keys().cloned().collect();
    if got != want_keys {
        problems.push(format!(
            "objects:\n  only rust {:?}\n  only python {:?}",
            got.iter().filter(|k| !want.contains_key(*k)).collect::<Vec<_>>(),
            want_keys.iter().filter(|k| !got.contains(k)).collect::<Vec<_>>()
        ));
    }
    for k in got.iter().filter(|k| want.contains_key(*k)) {
        let ours = store
            .get(&Path::from(k.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        let theirs = base64::engine::general_purpose::STANDARD
            .decode(want[k].as_str().unwrap())
            .unwrap();
        let same = if k.ends_with(".bin") {
            digests(&ours) == digests(&theirs)
        } else if k.ends_with(".parquet") {
            true
        } else {
            ours == theirs
        };
        if !same {
            problems.push(format!("{k}: contents differ"));
        }
    }

    // Catalog and usage items.
    let got_index = normalized(cat.index.lock().unwrap().values().cloned());
    let want_index = normalized(
        want_state["tables"]["obs-index"]
            .as_array()
            .unwrap()
            .iter()
            .map(item),
    );
    for x in got_index.iter().filter(|x| !want_index.contains(x)) {
        problems.push(format!("index only rust:   {x}"));
    }
    for x in want_index.iter().filter(|x| !got_index.contains(x)) {
        problems.push(format!("index only python: {x}"));
    }
    let got_usage = normalized(cat.usage.lock().unwrap().values().cloned());
    let want_usage = normalized(
        want_state["tables"]["obs-usage"]
            .as_array()
            .unwrap()
            .iter()
            .map(item),
    );
    if got_usage != want_usage {
        problems.push(format!(
            "usage:\n  rust   {got_usage:#?}\n  python {want_usage:#?}"
        ));
    }
    problems.into_iter().map(|p| format!("{when}: {p}")).collect()
}
