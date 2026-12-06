//! Leasyd's JSON queries: what they mean (`model`), the SQL a worker runs for them (`compile`), and
//! how the workers' partial answers become the answer (`merge`). No I/O here: workers and the
//! coordinator do that.

pub mod compile;
pub mod counters;
pub mod merge;
pub mod model;
pub mod plan;

pub use compile::{Compiled, Kind, compile, compile_inside_range};
pub use merge::{Answer, Partial, merge};
pub use model::Query;
pub use plan::{FileRef, plan_chunks};

/// Why a query failed.
#[derive(Debug, thiserror::Error)]
pub enum QueryError {
    /// The query itself is wrong (the caller's mistake): HTTP 400.
    #[error("{0}")]
    Bad(String),
    /// Running it failed: HTTP 500.
    #[error("query failed: {0}")]
    Engine(String),
}
