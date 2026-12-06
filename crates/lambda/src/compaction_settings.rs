//! The compaction Lambdas' settings, from the same environment variables as the current ones.

use leasyd_compact::worker::Settings;

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn num<T: std::str::FromStr>(name: &str, default: T) -> T {
    var(name).and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// `BUCKET`, `COMPACT_SIGNALS`, `GRACE_MINUTES`, `MAX_INPUT_FILES`, `MAX_INPUT_BYTES`,
/// `MAX_ROWS_PER_FILE`, `BLOOM_ATTRIBUTES`, `BLOOM_INLINE_MAX_BYTES`, `USAGE_TABLE`.
#[must_use]
pub fn from_env() -> Settings {
    let d = Settings::default();
    let list = |name: &str, default: Vec<String>| {
        var(name).map_or(default, |v| {
            v.split(',')
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
    };
    Settings {
        bucket: var("BUCKET").unwrap_or_default(),
        signals: list("COMPACT_SIGNALS", d.signals),
        grace_minutes: num("GRACE_MINUTES", d.grace_minutes),
        max_input_files: num("MAX_INPUT_FILES", d.max_input_files),
        max_input_bytes: num("MAX_INPUT_BYTES", d.max_input_bytes),
        max_rows: num("MAX_ROWS_PER_FILE", d.max_rows),
        bloom_attributes: list("BLOOM_ATTRIBUTES", d.bloom_attributes),
        bloom_inline_max: num("BLOOM_INLINE_MAX_BYTES", d.bloom_inline_max),
        usage: var("USAGE_TABLE").is_some(),
        allow_crash: var("ALLOW_CRASH_INJECTION").as_deref() == Some("true"),
    }
}
