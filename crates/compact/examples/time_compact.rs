//! Times compaction of raw files and reports peak memory:
//! `cargo run --release --example time_compact -- <signal> <raw.json.gz>...`.
fn main() {
    let args: Vec<String> = std::env::args().collect();
    let signal = leasyd_schema::Signal::from_name(&args[1]).expect("a signal");
    let raws: Vec<Vec<u8>> = args[2..]
        .iter()
        .map(|p| std::fs::read(p).expect("a raw file"))
        .collect();
    let input: usize = raws.iter().map(Vec::len).sum();
    let t = std::time::Instant::now();
    let out = leasyd_compact::compact(
        signal,
        &raws,
        "bench",
        "2026-09-26",
        "20",
        &leasyd_compact::Options::default(),
    )
    .expect("compacts")
    .written;
    if let Ok(dir) = std::env::var("KEEP_DIR") {
        for w in &out {
            let p = std::path::Path::new(&dir).join(&w.relpath);
            std::fs::create_dir_all(p.parent().expect("a folder")).expect("mkdir");
            std::fs::write(p, &w.bytes).expect("write");
        }
    }
    let row_count: usize = out.iter().map(|w| w.rows).sum();
    let bytes: usize = out.iter().map(|w| w.bytes.len()).sum();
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
        "rust: {} MB raw -> {} files, {row_count} rows, {bytes} bytes in {:.0} ms, peak memory {} MB",
        input / 1_000_000,
        out.len(),
        t.elapsed().as_secs_f64() * 1000.0,
        peak_kb / 1024
    );
}
