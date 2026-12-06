//! The JSON query, exactly as Leasyd's API takes it today (the current engine's `query.py`):
//!
//! ```json
//! {"signal": "logs", "start": "2026-09-27T00:00:00Z", "end": "2026-09-27T23:59:59Z",
//!  "services": ["checkout"],
//!  "where": [{"field": "severity_number", "op": ">=", "value": 17}],
//!  "match": {"trace_id": "4bf9..."},
//!  "group_by": ["attributes.http.route"], "aggs": [{"fn": "count"}, {"fn": "p95", "field": "duration_ns"}],
//!  "order": "desc", "limit": 100}
//! ```
//! or `"search": {"limit": 100}` instead of `group_by`/`aggs` for the newest matching rows.
//! Unknown keys are ignored, as the current engine does (callers send e.g. `workers`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One JSON query.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Query {
    /// `logs` (default), `traces` or `metrics`.
    #[serde(default = "logs")]
    pub signal: String,
    /// Start of the time range (RFC 3339), inclusive.
    pub start: String,
    /// End of the time range (RFC 3339), inclusive.
    pub end: String,
    /// Only these services.
    #[serde(default)]
    pub services: Option<Vec<String>>,
    /// Conditions, all of which must hold.
    #[serde(default, rename = "where")]
    pub conditions: Vec<Condition>,
    /// ID lookups (case-insensitive equality): an ID column, else an attribute of that name.
    #[serde(default, rename = "match")]
    pub id_match: BTreeMap<String, Value>,
    /// Group-by fields (aggregate mode).
    #[serde(default)]
    pub group_by: Vec<String>,
    /// Aggregates (aggregate mode); default `count`.
    #[serde(default)]
    pub aggs: Vec<Agg>,
    /// Search mode: the newest matching rows.
    #[serde(default)]
    pub search: Option<Search>,
    /// Order of aggregate results by the first aggregate: `desc` (default) or `asc`.
    #[serde(default)]
    pub order: Option<String>,
    /// Most aggregate groups returned (default 100).
    #[serde(default)]
    pub limit: Option<i64>,
    /// Fold the answer to its first `collapse` group columns, counting the groups under each
    /// (`groups`) and adding up counts and sums (e.g. series per metric).
    #[serde(default)]
    pub collapse: Option<i64>,
    /// Most groups a query may return, above the API's 10,000 (set by `PromQL`, at most 50,000).
    #[serde(default)]
    pub max_rows: Option<i64>,
    /// The tenant (set by the API from the caller's credentials, never by the caller).
    #[serde(default)]
    pub tenant: Option<String>,
}

fn logs() -> String {
    "logs".to_owned()
}

/// A condition on one field.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Condition {
    /// A column, `attributes.<key>`, `resource.<key>` or `label.<key>[|<key>...]`.
    pub field: String,
    /// `= != < <= > >= contains in not_in exists not_exists regex not_regex` (default `=`).
    #[serde(default = "eq")]
    pub op: String,
    /// The value (absent for `exists` / `not_exists`).
    #[serde(default)]
    pub value: Option<Value>,
}

fn eq() -> String {
    "=".to_owned()
}

/// An aggregate.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Agg {
    /// `count sum min max avg last` or a percentile `pNN`.
    #[serde(rename = "fn")]
    pub func: String,
    /// The field (not for `count`).
    #[serde(default)]
    pub field: Option<String>,
}

/// Search mode.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct Search {
    /// How many rows (default 100, at most 10,000).
    #[serde(default)]
    pub limit: Option<i64>,
}
