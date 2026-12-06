//! Compacts raw files, reports time and peak memory, and (with `KEEP_DIR`) writes the files and a
//! `written.json` (each file's rows, times and filter; summaries; digests) for comparison:
//! `cargo run --release --example time_compact -- <signal> <dt> <hour> <raw.json.gz>...`.
use base64::Engine as _;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let signal = leasyd_schema::Signal::from_name(&args[1]).expect("a signal");
    let (dt, hour) = (args[2].as_str(), args[3].as_str());
    let raws: Vec<Vec<u8>> = args[4..]
        .iter()
        .map(|p| std::fs::read(p).expect("a raw file"))
        .collect();
    let input: usize = raws.iter().map(Vec::len).sum();
    let t = std::time::Instant::now();
    let c = leasyd_compact::compact(
        signal,
        &raws,
        "bench",
        dt,
        hour,
        &leasyd_compact::Options::default(),
    )
    .expect("compacts");
    let ms = t.elapsed().as_secs_f64() * 1000.0;
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    if let Ok(dir) = std::env::var("KEEP_DIR") {
        let save = |rel: &str, bytes: &[u8]| {
            let p = std::path::Path::new(&dir).join(rel);
            std::fs::create_dir_all(p.parent().expect("a folder")).expect("mkdir");
            std::fs::write(p, bytes).expect("write");
        };
        let mut written = Vec::new();
        for w in &c.written {
            save(&format!("parquet/{}", w.relpath), &w.bytes);
            written.push(serde_json::json!({"relpath": w.relpath, "rows": w.rows, "min_ts": w.min_ts, "max_ts": w.max_ts,
                "bloom": {"m": w.bloom.m, "k": w.bloom.k, "n": w.bloom.n, "bits": b64(&w.bloom.bits)}}));
        }
        let mut summaries = Vec::new();
        for x in &c.summaries {
            save(
                &format!("summaries/{}/{}", x.table, x.written.relpath),
                &x.written.bytes,
            );
            summaries.push(
                serde_json::json!({"table": x.table, "relpath": x.written.relpath, "rows": x.written.rows,
                "min_ts": x.written.min_ts, "max_ts": x.written.max_ts}),
            );
        }
        let digests: serde_json::Map<String, serde_json::Value> = c
            .digests
            .iter()
            .flat_map(|((d, h), groups)| {
                groups
                    .iter()
                    .map(move |(g, bytes)| (format!("{d}/{h}/{g}"), serde_json::json!(b64(bytes))))
            })
            .collect();
        save(
            "written.json",
            serde_json::json!({"written": written, "summaries": summaries, "digests": digests})
                .to_string()
                .as_bytes(),
        );
    }
    let row_count: usize = c.written.iter().map(|w| w.rows).sum();
    let bytes: usize = c.written.iter().map(|w| w.bytes.len()).sum();
    let peak_kb = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse::<u64>().ok())
        })
        .unwrap_or(0);
    println!(
        "rust: {} KB raw -> {} files, {row_count} rows, {bytes} bytes in {ms:.0} ms, peak memory {} MB",
        input / 1000,
        c.written.len(),
        peak_kb / 1024
    );
}
