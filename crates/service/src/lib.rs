//! The product rules around the engine, as the current query service (`query.py`) applies them:
//! per-tenant limits (`limits`), query jobs (`jobs`), how long data is kept (`retention`) and the
//! HTTP answers (`http`). Storage is behind small traits, implemented with AWS in `leasyd-lambda`
//! and in memory for tests.

pub mod api;
pub mod http;
pub mod jobs;
pub mod limits;
pub mod retention;

/// The time now, in epoch seconds (a function, so tests can set it).
pub type Clock = std::sync::Arc<dyn Fn() -> f64 + Send + Sync>;

/// The system clock.
#[must_use]
pub fn system_clock() -> Clock {
    std::sync::Arc::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0.0, |d| d.as_secs_f64())
    })
}
