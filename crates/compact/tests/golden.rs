//! Part 1 against the Python compaction (`tests/golden/compact/`, from `make_compact_golden.py`): the
//! same files (paths, row counts, time ranges) holding the same rows in the same order (rows with the
//! same sort key may come in any order, as in `DuckDB`).

use arrow::array::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use leasyd_schema::Signal;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;

fn dir(signal: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/golden/compact")
        .join(signal)
}

fn read(bytes: Vec<u8>) -> RecordBatch {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap();
    let batches: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
    arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
}

/// Each row as text, column by column.
fn rows_text(b: &RecordBatch) -> Vec<Vec<String>> {
    let opts = FormatOptions::default().with_null("NULL");
    let fmts: Vec<_> = b
        .columns()
        .iter()
        .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).unwrap())
        .collect();
    (0..b.num_rows())
        .map(|i| fmts.iter().map(|f| f.value(i).to_string()).collect())
        .collect()
}

fn key_cols(signal: Signal) -> Vec<&'static str> {
    match signal {
        Signal::Metrics => vec!["metric_name", "ts_unix_nano"],
        Signal::Profiles => vec!["profile_type", "ts_unix_nano"],
        _ => vec!["ts_unix_nano"],
    }
}

fn check(signal_dir: &str, signal: Signal) -> Vec<String> {
    let d = dir(signal_dir);
    let meta: Value = serde_json::from_slice(&std::fs::read(d.join("written.json")).unwrap()).unwrap();
    let raw = std::fs::read(d.join("raw.json.gz")).unwrap();
    let got = leasyd_compact::compact(signal, &[raw], "golden", "2026-09-26", "20", 40).unwrap();
    let want = meta["written"].as_array().unwrap();
    let mut problems = Vec::new();
    let summary = |w: &Value| {
        format!(
            "{} {} {} {}",
            w["relpath"].as_str().unwrap(),
            w["rows"],
            w["min_ts"].as_str().unwrap(),
            w["max_ts"].as_str().unwrap()
        )
    };
    let got_s: Vec<String> = got
        .iter()
        .map(|w| format!("{} {} {} {}", w.relpath, w.rows, w.min_ts, w.max_ts))
        .collect();
    let want_s: Vec<String> = want.iter().map(summary).collect();
    if got_s != want_s {
        problems.push(format!(
            "{signal_dir} files:\n  rust   {got_s:#?}\n  python {want_s:#?}"
        ));
        return problems;
    }
    for (g, w) in got.iter().zip(want) {
        let py = read(std::fs::read(d.join("parquet").join(w["relpath"].as_str().unwrap())).unwrap());
        let ours = read(g.bytes.clone());
        for (pf, of) in py.schema().fields().iter().zip(ours.schema().fields()) {
            if pf.name() != of.name() || !pf.data_type().equals_datatype(of.data_type()) {
                problems.push(format!(
                    "{} column {}: python {:?}, rust {} {:?}",
                    g.relpath,
                    pf.name(),
                    pf.data_type(),
                    of.name(),
                    of.data_type()
                ));
            }
        }
        let (pt, ot) = (rows_text(&py), rows_text(&ours));
        let names: Vec<String> = py.schema().fields().iter().map(|f| f.name().clone()).collect();
        let keys: Vec<usize> = key_cols(signal)
            .iter()
            .map(|k| names.iter().position(|n| n == k).unwrap())
            .collect();
        let key = |r: &Vec<String>| keys.iter().map(|i| r[*i].clone()).collect::<Vec<_>>();
        if pt.iter().map(key).collect::<Vec<_>>() != ot.iter().map(key).collect::<Vec<_>>() {
            problems.push(format!("{}: rows in another order", g.relpath));
        }
        let (mut ps, mut os) = (pt.clone(), ot.clone());
        ps.sort();
        os.sort();
        for (p, o) in ps.iter().zip(&os) {
            for (i, (a, b)) in p.iter().zip(o).enumerate() {
                if a != b {
                    problems.push(format!("{} {}:\n  python {a}\n  rust   {b}", g.relpath, names[i]));
                }
            }
        }
    }
    problems
}

#[test]
fn same_files_and_rows_as_python() {
    let mut all = Vec::new();
    for (d, s) in [
        ("logs", Signal::Logs),
        ("traces", Signal::Spans),
        ("metrics", Signal::Metrics),
        ("profiles", Signal::Profiles),
    ] {
        all.extend(check(d, s));
    }
    all.dedup();
    assert!(
        all.is_empty(),
        "{} differences:\n{}",
        all.len(),
        all.iter().take(40).cloned().collect::<Vec<_>>().join("\n")
    );
}
