//! The index lookup against the Python one (`lookup.py`), from the same catalog and filters at each
//! stage of `make_worker_golden.py`'s run (`state["lookup_runs"]`): fast lane only, planned, a
//! worker stopped after writing its entries, after committing, compacted, and sealed days.

use base64::Engine as _;
use leasyd_compact::catalog::{Attr, Item, MemCatalog};
use leasyd_compact::lookup::{Request, lookup};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt as _, PutPayload};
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

#[tokio::test]
async fn same_files_as_the_python_lookup() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/golden/worker/state.json"
    );
    let state: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let queries = state["lookups"].as_array().unwrap();
    let mut problems = Vec::new();
    let mut compared = 0;
    for (label, run) in state["lookup_runs"].as_object().unwrap() {
        let store = InMemory::new();
        for (k, b) in run["state"]["objects"].as_object().unwrap() {
            let body = base64::engine::general_purpose::STANDARD
                .decode(b.as_str().unwrap())
                .unwrap();
            store
                .put(&Path::from(k.as_str()), PutPayload::from(body))
                .await
                .unwrap();
        }
        let cat = MemCatalog::default();
        {
            let mut idx = cat.index.lock().unwrap();
            for it in run["state"]["tables"]["obs-index"].as_array().unwrap() {
                let it = item(it);
                idx.insert(leasyd_compact::catalog::key_of(&it), it);
            }
        }
        let now = run["now"].as_f64().unwrap();
        for (q, want) in queries.iter().zip(run["results"].as_array().unwrap()) {
            compared += 1;
            let got = match Request::from_event(q) {
                Ok(req) => lookup(&store, &cat, &req, now).await,
                Err(e) => Err(e),
            };
            let got = match got {
                Ok(mut v) => {
                    let s = v["stats"].as_object_mut().unwrap();
                    s.remove("ms");
                    s.remove("read_units");
                    v
                }
                Err(e) => serde_json::json!({"error": e.kind}),
            };
            if &got != want {
                problems.push(format!("{label} {q}:\n  rust   {got}\n  python {want}"));
            }
        }
    }
    assert_eq!(compared, 132);
    assert!(
        problems.is_empty(),
        "{} differ:\n{}",
        problems.len(),
        problems.join("\n")
    );
}
