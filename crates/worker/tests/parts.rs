//! The worker's table reads exactly what it is given: byte ranges of a file add up to the whole file,
//! the size it is given is trusted (no request asks the store for it), and an older file without a
//! newer column reads that column as null.

use arrow::array::RecordBatch;
use leasyd_query::{FileRef, Query};
use leasyd_worker::{Request, handle};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::WriterProperties;

fn fixture(name: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(name)
}

fn batches(name: &str) -> Vec<RecordBatch> {
    let f = std::fs::File::open(fixture(name)).unwrap();
    ParquetRecordBatchReaderBuilder::try_new(f)
        .unwrap()
        .build()
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// Writes batches to a temporary Parquet file with small row groups; -> its path.
fn write(name: &str, batches: &[RecordBatch], rows_per_group: usize) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("leasyd-parts-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows_per_group))
        .build();
    let mut w = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        batches[0].schema(),
        Some(props),
    )
    .unwrap();
    for b in batches {
        w.write(b).unwrap();
    }
    w.close().unwrap();
    path
}

fn file(path: &std::path::Path, range: Option<(u64, u64)>, size: Option<u64>) -> FileRef {
    FileRef {
        file_path: path.display().to_string(),
        size_bytes: size.unwrap_or_else(|| std::fs::metadata(path).unwrap().len()),
        kind: "parquet".into(),
        min_ts: String::new(),
        max_ts: String::new(),
        range,
        row_groups: None,
        row_group_count: None,
    }
}

fn query(json: &str) -> Query {
    serde_json::from_str(json).unwrap()
}

const COUNT: &str = r#"{"signal":"logs","start":"2026-01-17T19:00:00Z","end":"2026-01-17T21:00:00Z"}"#;

async fn count(files: Vec<FileRef>) -> i64 {
    let p = handle(
        &Request {
            tenant: "acme".into(),
            query: query(COUNT),
            files,
        },
        &Vec::new(),
    )
    .await
    .unwrap();
    p.to_partial().rows.iter().map(|r| r[0].as_i64().unwrap()).sum()
}

#[tokio::test]
async fn byte_ranges_add_up_to_the_whole_file() {
    let path = write("logs-small-groups.parquet", &batches("logs.parquet"), 20); // 217 rows: 11 row groups
    let size = std::fs::metadata(&path).unwrap().len();
    let whole = count(vec![file(&path, None, None)]).await;
    assert_eq!(whole, 217);
    for n in [2u64, 3, 7] {
        let mut total = 0;
        for i in 0..n {
            total += count(vec![file(&path, Some((size * i / n, size * (i + 1) / n)), None)]).await;
        }
        assert_eq!(total, whole, "{n} ranges");
    }
}

#[tokio::test]
async fn the_given_size_is_used_not_looked_up() {
    let path = fixture("logs.parquet").canonicalize().unwrap();
    let real = std::fs::metadata(&path).unwrap().len();
    assert_eq!(count(vec![file(&path, None, Some(real))]).await, 217);
    // A wrong size reads the wrong bytes as the footer: proof nothing asked the store for the size.
    let req = Request {
        tenant: "acme".into(),
        query: query(COUNT),
        files: vec![file(&path, None, Some(real - 1))],
    };
    assert!(handle(&req, &Vec::new()).await.is_err());
}

#[tokio::test]
async fn an_older_file_without_new_columns_reads_them_as_null() {
    // Spans written before the AI agent columns existed.
    let old: Vec<RecordBatch> = batches("spans.parquet")
        .iter()
        .map(|b| {
            let keep: Vec<usize> = (0..b.num_columns())
                .filter(|&i| !b.schema().field(i).name().starts_with("gen_ai_"))
                .collect();
            b.project(&keep).unwrap()
        })
        .collect();
    let path = write("spans-old.parquet", &old, 1000);
    let q = query(
        r#"{"signal":"traces","start":"2026-01-17T19:00:00Z","end":"2026-01-17T21:00:00Z","group_by":["gen_ai_model"]}"#,
    );
    let p = handle(
        &Request {
            tenant: "acme".into(),
            query: q,
            files: vec![file(&path, None, None)],
        },
        &Vec::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        p.to_partial().rows,
        vec![vec![serde_json::Value::Null, serde_json::json!(107)]]
    );
}
