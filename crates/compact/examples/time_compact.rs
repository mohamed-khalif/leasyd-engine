//! Times compaction of one raw file: `cargo run --release --example time_compact -- <signal> <raw.json.gz>`.
fn main() {
    let args: Vec<String> = std::env::args().collect();
    let signal = leasyd_schema::Signal::from_name(&args[1]).expect("a signal");
    let raw = std::fs::read(&args[2]).expect("the raw file");
    let t = std::time::Instant::now();
    let out = leasyd_compact::compact(
        signal,
        &[raw],
        "bench",
        "2026-09-26",
        "20",
        &leasyd_compact::Options::default(),
    )
    .expect("compacts")
    .written;
    let rows: usize = out.iter().map(|w| w.rows).sum();
    let bytes: usize = out.iter().map(|w| w.bytes.len()).sum();
    println!(
        "rust: {} files, {rows} rows, {bytes} bytes in {:.0} ms",
        out.len(),
        t.elapsed().as_secs_f64() * 1000.0
    );
}
