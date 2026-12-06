//! Compaction (`services/compaction/compact.py` and its Lambdas), in parts; see `docs/INGEST.md`.
//! Part 1: raw OTLP JSON files -> Parquet files per (service, event hour), the same rows as today.
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::too_many_lines,
    reason = "a faithful port of the DuckDB SQL"
)]

pub mod duck;
pub mod rows;
pub mod write;

use std::io::Read as _;

use leasyd_schema::Signal;

pub use write::Written;

/// Files of at most this many rows (`DEFAULT_MAX_ROWS_PER_FILE`).
pub const DEFAULT_MAX_ROWS_PER_FILE: usize = 4_000_000;

/// A raw file as plain text: one gzip stream, gzip members back to back, gzip inside gzip, or plain.
pub fn plain(raw: &[u8]) -> Result<Vec<u8>, String> {
    let mut data = raw.to_vec();
    while data.starts_with(b"\x1f\x8b") {
        let mut out = Vec::new();
        flate2::read::MultiGzDecoder::new(&data[..])
            .read_to_end(&mut out)
            .map_err(|e| format!("bad gzip: {e}"))?;
        data = out;
    }
    Ok(data)
}

/// The start of the arrival hour (`dt`, `HH`) in nanoseconds: the time of items without one.
pub fn hour_start_ns(dt: &str, hour: &str) -> Result<i64, String> {
    let t = chrono::NaiveDateTime::parse_from_str(&format!("{dt} {hour}:00:00"), "%Y-%m-%d %H:%M:%S")
        .map_err(|e| format!("bad arrival hour {dt} {hour}: {e}"))?;
    Ok(t.and_utc().timestamp_micros() * 1000)
}

/// Compacts raw files of one signal into Parquet files (in memory), as `compact.compact()`.
pub fn compact(
    signal: Signal,
    raw_files: &[Vec<u8>],
    batch_id: &str,
    arrival_dt: &str,
    arrival_hour: &str,
    max_rows: usize,
) -> Result<Vec<Written>, String> {
    let fallback = hour_start_ns(arrival_dt, arrival_hour)?;
    let mut all = Vec::new();
    for raw in raw_files {
        let text = plain(raw)?;
        all.extend(rows::rows(signal, &text, fallback).map_err(|e| e.0)?);
    }
    write::write(signal, all, batch_id, max_rows)
}
