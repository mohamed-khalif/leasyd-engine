//! Pruning with the index never changes an answer, and does leave out files and row groups. The logs
//! fixture is rewritten with several row groups; queries use values taken from the data itself.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use leasyd_index::{build, decode, encode, prune, useful_for};
use leasyd_query::{FileRef, Query};
use leasyd_worker::{Request, handle};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::WriterProperties;
use serde_json::{Value, json};

const GROUPS: usize = 8;

fn fixture() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/logs.parquet")
        .canonicalize()
        .unwrap()
}

/// The logs fixture rewritten with `GROUPS` row groups (sorted by service, as compaction does, so
/// row groups differ); its path and its batches.
fn multi_group_file() -> (String, Vec<RecordBatch>) {
    let file = std::fs::File::open(fixture()).unwrap();
    let batches: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let schema = batches[0].schema();
    let all = arrow::compute::concat_batches(&schema, &batches).unwrap();
    let service = all.column_by_name("service").unwrap();
    let order = arrow::compute::sort_to_indices(service.as_ref(), None, None).unwrap();
    let all = arrow::compute::take_record_batch(&all, &order).unwrap();
    let rows = all.num_rows();
    let dir = std::env::temp_dir().join(format!("leasyd-index-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("logs-groups.parquet");
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows.div_ceil(GROUPS)))
        .build();
    let mut w = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        Arc::clone(&schema),
        Some(props),
    )
    .unwrap();
    w.write(&all).unwrap();
    w.close().unwrap();
    (path.display().to_string(), vec![all])
}

fn texts(batches: &[RecordBatch], col: &str) -> Vec<String> {
    batches
        .iter()
        .flat_map(|b| {
            let a = b.column_by_name(col).unwrap().as_string::<i32>();
            (0..a.len())
                .filter(|i| !a.is_null(*i))
                .map(|i| a.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn query(extra: &Value) -> Query {
    let mut q = json!({"signal":"logs","start":"2026-01-17T19:00:00Z","end":"2026-01-17T21:00:00Z"});
    for (k, v) in extra.as_object().unwrap() {
        q[k] = v.clone();
    }
    serde_json::from_value(q).unwrap()
}

async fn rows(q: &Query, files: Vec<FileRef>) -> Vec<String> {
    let req = Request {
        tenant: "acme".into(),
        query: q.clone(),
        files,
    };
    let mut r: Vec<String> = handle(&req, &Vec::new())
        .await
        .unwrap()
        .to_partial()
        .rows
        .iter()
        .map(|x| Value::from(x.clone()).to_string())
        .collect();
    r.sort();
    r
}

#[tokio::test]
async fn pruned_answers_equal_full_answers() {
    let (path, batches) = multi_group_file();
    let bytes = bytes::Bytes::from(std::fs::read(&path).unwrap());
    let index = build("logs", &bytes).unwrap();
    assert_eq!(index.row_groups.len(), GROUPS);
    assert_eq!(
        decode(&encode(&index).unwrap()),
        Some(index.clone()),
        "stored form round-trips"
    );

    let file = FileRef {
        size_bytes: bytes.len() as u64,
        file_path: path,
        kind: "parquet".into(),
        min_ts: String::new(),
        max_ts: String::new(),
        range: None,
        row_groups: None,
        row_group_count: None,
    };
    let services: BTreeSet<String> = texts(&batches, "service").into_iter().collect();
    let severities: BTreeSet<String> = texts(&batches, "severity_text").into_iter().collect();
    let bodies = texts(&batches, "body");
    // Pieces of real bodies (from different places), in another case, and terms no body has.
    let pieces: Vec<String> = [bodies.len() / 7, bodies.len() / 2, bodies.len() - 3]
        .iter()
        .filter_map(|&i| bodies[i].get(2..9).map(str::to_uppercase))
        .collect();

    let mut cases: Vec<Value> = Vec::new();
    for s in &services {
        cases.push(json!({"services":[s]}));
        cases.push(json!({"where":[{"field":"service","op":"=","value":s}]}));
    }
    for s in &severities {
        cases.push(json!({"where":[{"field":"severity_text","op":"in","value":[s,"nope"]}]}));
    }
    for p in &pieces {
        cases.push(json!({"where":[{"field":"body","op":"contains","value":p}]}));
    }
    cases.push(json!({"where":[{"field":"body","op":"contains","value":"zq#xj!"}]}));
    cases.push(json!({"where":[{"field":"body","op":"contains","value":"e"}]}));
    cases.push(json!({"where":[{"field":"service","op":"=","value":"no-such-service"}]}));

    let mut skipped_groups = 0;
    let mut skipped_files = 0;
    for extra in &cases {
        for shape in [
            json!({"group_by":["service","severity_text"]}),
            json!({"search":{"limit":5000}}),
            json!({}),
        ] {
            let mut e = extra.clone();
            e.as_object_mut()
                .unwrap()
                .extend(shape.as_object().unwrap().clone());
            let q = query(&e);
            let (kept, stats) = prune(&q, vec![file.clone()], &[Some(Arc::new(index.clone()))]);
            skipped_groups += stats.row_groups_skipped;
            skipped_files += stats.files_skipped;
            if stats.files_skipped > 0 {
                assert_eq!(
                    kept.len(),
                    1,
                    "one file kept, reading nothing, for the answer's shape"
                );
                assert_eq!(kept[0].row_groups.as_deref(), Some(&[][..]));
            }
            assert_eq!(rows(&q, kept).await, rows(&q, vec![file.clone()]).await, "{e}");
        }
    }
    assert!(skipped_groups > 0, "some row groups were left out");
    assert!(skipped_files > 0, "some queries skipped the file");
    assert!(!useful_for(&query(
        &json!({"where":[{"field":"body","op":"contains","value":"ab"}]})
    )));
}

#[test]
fn case_insensitive_matches_are_never_ruled_out() {
    use leasyd_index::{Bloom, RowGroupIndex};
    // "\u{212A}" (KELVIN SIGN) matches "k" case-insensitively, "\u{17F}" (LONG S) matches "s".
    let mut bloom = Bloom::for_items(16);
    let value = "Ma\u{212A}e \u{17F}ure, Café";
    let chars: Vec<char> = value
        .chars()
        .map(|c| match c {
            '\u{212A}' => 'k',
            '\u{17F}' => 's',
            c if c.is_ascii() => c.to_ascii_lowercase(),
            _ => '\u{FFFD}',
        })
        .collect();
    for w in chars.windows(3) {
        bloom.insert(w.iter().collect::<String>().as_bytes());
    }
    let group = RowGroupIndex {
        rows: 1,
        text: [("body".to_owned(), bloom)].into(),
        values: std::collections::BTreeMap::default(),
    };
    for term in ["MAKE", "sure", "caf", "CAFÉ", "é"] {
        let q = query(&json!({"where":[{"field":"body","op":"contains","value":term}]}));
        assert!(group.may_match(&q), "{term}");
    }
    let q = query(&json!({"where":[{"field":"body","op":"contains","value":"absent"}]}));
    assert!(!group.may_match(&q));
}
