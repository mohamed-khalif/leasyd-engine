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

#[allow(clippy::too_many_lines, reason = "one comparison after another")]
fn check(signal_dir: &str, signal: Signal) -> Vec<String> {
    let d = dir(signal_dir);
    let meta: Value = serde_json::from_slice(&std::fs::read(d.join("written.json")).unwrap()).unwrap();
    let raw = std::fs::read(d.join("raw.json.gz")).unwrap();
    let opts = leasyd_compact::Options {
        max_rows: 40,
        ..leasyd_compact::Options::default()
    };
    let compacted = leasyd_compact::compact(signal, &[raw], "golden", "2026-09-26", "20", &opts).unwrap();
    let got = &compacted.written;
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
    // Part 2: each file's filter, byte for byte, and the ID digests (as sets: DuckDB's order varies).
    for (g, w) in got.iter().zip(want) {
        let b = &w["bloom"];
        let bits = base64::Engine::decode(
            &base64::engine::general_purpose::STANDARD,
            b["bits"].as_str().unwrap(),
        )
        .unwrap();
        let want_b = (
            b["m"].as_u64().unwrap(),
            b["k"].as_u64().unwrap(),
            b["n"].as_u64().unwrap(),
            bits,
        );
        let got_b = (g.bloom.m, g.bloom.k, g.bloom.n, g.bloom.bits.clone());
        if got_b != want_b {
            problems.push(format!(
                "{}: filter m/k/n rust {:?} python {:?}{}",
                g.relpath,
                (got_b.0, got_b.1, got_b.2),
                (want_b.0, want_b.1, want_b.2),
                if got_b.3 == want_b.3 { "" } else { ", bits differ" }
            ));
        }
    }
    let mut want_d: Vec<(String, Vec<[u8; 12]>)> = meta["digests"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| {
            let bytes =
                base64::Engine::decode(&base64::engine::general_purpose::STANDARD, v.as_str().unwrap())
                    .unwrap();
            let mut ds: Vec<[u8; 12]> = bytes.chunks(12).map(|c| c.try_into().unwrap()).collect();
            ds.sort_unstable();
            (k.clone(), ds)
        })
        .collect();
    want_d.sort();
    let mut got_d: Vec<(String, Vec<[u8; 12]>)> = compacted
        .digests
        .iter()
        .flat_map(|((day, hour), groups)| {
            groups.iter().map(move |(g, bytes)| {
                (
                    format!("{day}/{hour}/{g}"),
                    bytes.chunks(12).map(|c| c.try_into().unwrap()).collect(),
                )
            })
        })
        .collect();
    got_d.sort();
    if got_d != want_d {
        problems.push(format!(
            "{signal_dir} digests: rust {:?}, python {:?}",
            got_d
                .iter()
                .map(|(k, v)| (k.clone(), v.len()))
                .collect::<Vec<_>>(),
            want_d
                .iter()
                .map(|(k, v)| (k.clone(), v.len()))
                .collect::<Vec<_>>()
        ));
    }
    // Part 3: the summaries.
    let want_sum = meta["summaries"].as_array().unwrap();
    let got_sum: Vec<String> = compacted
        .summaries
        .iter()
        .map(|x| {
            format!(
                "{} {} {} {} {}",
                x.table, x.written.relpath, x.written.rows, x.written.min_ts, x.written.max_ts
            )
        })
        .collect();
    let want_sum_s: Vec<String> = want_sum
        .iter()
        .map(|w| format!("{} {}", w["table"].as_str().unwrap(), summary(w)))
        .collect();
    if got_sum == want_sum_s {
        for (x, w) in compacted.summaries.iter().zip(want_sum) {
            let path = d
                .join("summaries")
                .join(w["table"].as_str().unwrap())
                .join(w["relpath"].as_str().unwrap());
            let py = read(std::fs::read(path).unwrap());
            let ours = read(x.written.bytes.clone());
            compare(
                &format!("{} {}", x.table, x.written.relpath),
                &py,
                &ours,
                &["ts"],
                &mut problems,
            );
        }
    } else {
        problems.push(format!(
            "{signal_dir} summaries:\n  rust   {got_sum:#?}\n  python {want_sum_s:#?}"
        ));
    }
    for (g, w) in got.iter().zip(want) {
        let py = read(std::fs::read(d.join("parquet").join(w["relpath"].as_str().unwrap())).unwrap());
        let ours = read(g.bytes.clone());
        compare(&g.relpath, &py, &ours, &key_cols(signal), &mut problems);
    }
    problems
}

fn compare(what: &str, py: &RecordBatch, ours: &RecordBatch, key_names: &[&str], problems: &mut Vec<String>) {
    for (pf, of) in py.schema().fields().iter().zip(ours.schema().fields()) {
        if pf.name() != of.name() || !pf.data_type().equals_datatype(of.data_type()) {
            problems.push(format!(
                "{what} column {}: python {:?}, rust {} {:?}",
                pf.name(),
                pf.data_type(),
                of.name(),
                of.data_type()
            ));
        }
    }
    let (pt, ot) = (rows_text(py), rows_text(ours));
    let names: Vec<String> = py.schema().fields().iter().map(|f| f.name().clone()).collect();
    let keys: Vec<usize> = key_names
        .iter()
        .map(|k| names.iter().position(|n| n == k).unwrap())
        .collect();
    let key = |r: &Vec<String>| keys.iter().map(|i| r[*i].clone()).collect::<Vec<_>>();
    if pt.iter().map(key).collect::<Vec<_>>() != ot.iter().map(key).collect::<Vec<_>>() {
        problems.push(format!("{what}: rows in another order"));
    }
    let (mut ps, mut os) = (pt.clone(), ot.clone());
    ps.sort();
    os.sort();
    for (p, o) in ps.iter().zip(&os) {
        for (i, (a, b)) in p.iter().zip(o).enumerate() {
            if a != b {
                problems.push(format!("{what} {}:\n  python {a}\n  rust   {b}", names[i]));
            }
        }
    }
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
