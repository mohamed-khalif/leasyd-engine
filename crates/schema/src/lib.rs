//! The tables Leasyd stores and their columns: one place for the whole engine.
//!
//! These are exactly the columns of the Parquet files Leasyd's current (Python + `DuckDB`) engine writes,
//! so the new engine reads its files and it reads ours, with no data migration (docs/DESIGN.md, goal 2).
//! The tests check that against files that engine wrote (`tests/fixtures/`).
//!
//! Conventions shared by every table:
//! - `ts` is the item's time (UTC, microseconds, no time zone) and `ts_unix_nano` the same in nanoseconds.
//! - `service` is the resource's `service.name` (or `unknown`).
//! - Attributes are maps of string to string (`attributes`, `resource_attributes`); other attribute
//!   types are stored as their text.

use std::sync::{Arc, LazyLock};

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};

/// A kind of data Leasyd stores. Each has its own table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Signal {
    /// Log records: one row each.
    Logs,
    /// Spans: one row each, with their events and links nested.
    Spans,
    /// Metric data points: one row each; every metric type shares the table (`metric_type`).
    Metrics,
    /// CPU profiles: one row per stack, process, profile type and minute.
    Profiles,
}

impl Signal {
    /// Every signal, in a fixed order.
    pub const ALL: [Signal; 4] = [Signal::Logs, Signal::Spans, Signal::Metrics, Signal::Profiles];

    /// The table's name in SQL (`logs`, `spans`, `metrics`, `profiles`).
    #[must_use]
    pub fn table(self) -> &'static str {
        match self {
            Signal::Logs => "logs",
            Signal::Spans => "spans",
            Signal::Metrics => "metrics",
            Signal::Profiles => "profiles",
        }
    }

    /// The signal's name in storage paths and the OTLP endpoint (`/v1/<name>`): spans are `traces`.
    #[must_use]
    pub fn path_name(self) -> &'static str {
        match self {
            Signal::Spans => "traces",
            other => other.table(),
        }
    }

    /// The signal of a storage path name or table name (`traces` and `spans` are both spans).
    #[must_use]
    pub fn from_name(name: &str) -> Option<Signal> {
        match name {
            "logs" => Some(Signal::Logs),
            "traces" | "spans" => Some(Signal::Spans),
            "metrics" => Some(Signal::Metrics),
            "profiles" => Some(Signal::Profiles),
            _ => None,
        }
    }

    /// The table's columns.
    #[must_use]
    pub fn schema(self) -> SchemaRef {
        match self {
            Signal::Logs => LOGS.clone(),
            Signal::Spans => SPANS.clone(),
            Signal::Metrics => METRICS.clone(),
            Signal::Profiles => PROFILES.clone(),
        }
    }
}

/// A nullable column.
fn col(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, true)
}

/// UTC time in microseconds, stored without a time zone (as `DuckDB`'s `TIMESTAMP`).
fn timestamp() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

/// A string-to-string map, as attributes are stored.
#[must_use]
pub fn attribute_map() -> DataType {
    let entries = Field::new(
        "key_value",
        DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, true),
        ])),
        false,
    );
    DataType::Map(Arc::new(entries), false)
}

/// A list column, as Parquet stores lists (items named `element`, nullable).
fn list(item: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("element", item, true)))
}

fn strct(fields: Vec<Field>) -> DataType {
    DataType::Struct(Fields::from(fields))
}

static LOGS: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        col("ts", timestamp()),
        col("ts_unix_nano", DataType::Int64),
        col("observed_ts", timestamp()),
        col("service", DataType::Utf8),
        col("severity_number", DataType::Int32),
        col("severity_text", DataType::Utf8),
        col("body", DataType::Utf8),
        col("trace_id", DataType::Utf8),
        col("span_id", DataType::Utf8),
        col("scope_name", DataType::Utf8),
        col("attributes", attribute_map()),
        col("resource_attributes", attribute_map()),
    ]))
});

static SPANS: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        col("ts", timestamp()),
        col("ts_unix_nano", DataType::Int64),
        col("end_ts", timestamp()),
        col("duration_ns", DataType::Int64),
        col("service", DataType::Utf8),
        col("name", DataType::Utf8),
        col("kind", DataType::Int32),
        col("status_code", DataType::Int32),
        col("status_message", DataType::Utf8),
        col("trace_id", DataType::Utf8),
        col("span_id", DataType::Utf8),
        col("parent_span_id", DataType::Utf8),
        col("trace_state", DataType::Utf8),
        col("scope_name", DataType::Utf8),
        col("attributes", attribute_map()),
        col("resource_attributes", attribute_map()),
        col(
            "events",
            list(strct(vec![
                col("ts", timestamp()),
                col("name", DataType::Utf8),
                col("attributes", attribute_map()),
            ])),
        ),
        col(
            "links",
            list(strct(vec![
                col("trace_id", DataType::Utf8),
                col("span_id", DataType::Utf8),
                col("trace_state", DataType::Utf8),
                col("attributes", attribute_map()),
            ])),
        ),
        // AI agent spans (OpenTelemetry GenAI conventions); NULL on every other span.
        col("session_id", DataType::Utf8),
        col("gen_ai_operation", DataType::Utf8),
        col("gen_ai_model", DataType::Utf8),
        col("gen_ai_agent", DataType::Utf8),
        col("gen_ai_tool", DataType::Utf8),
        col("gen_ai_input_tokens", DataType::Int64),
        col("gen_ai_output_tokens", DataType::Int64),
        col("gen_ai_cost", DataType::Float64),
    ]))
});

static METRICS: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        col("ts", timestamp()),
        col("ts_unix_nano", DataType::Int64),
        col("start_ts", timestamp()),
        col("service", DataType::Utf8),
        col("metric_name", DataType::Utf8),
        col("metric_type", DataType::Utf8),
        col("unit", DataType::Utf8),
        col("description", DataType::Utf8),
        col("temporality", DataType::Int32),
        col("is_monotonic", DataType::Boolean),
        col("value", DataType::Float64),
        col("count", DataType::Int64),
        col("sum", DataType::Float64),
        col("min", DataType::Float64),
        col("max", DataType::Float64),
        col("bucket_counts", list(DataType::Int64)),
        col("explicit_bounds", list(DataType::Float64)),
        col("exp_scale", DataType::Int32),
        col("exp_zero_count", DataType::Int64),
        col("exp_positive_offset", DataType::Int32),
        col("exp_positive_bucket_counts", list(DataType::Int64)),
        col("exp_negative_offset", DataType::Int32),
        col("exp_negative_bucket_counts", list(DataType::Int64)),
        col(
            "quantiles",
            list(strct(vec![
                col("quantile", DataType::Float64),
                col("value", DataType::Float64),
            ])),
        ),
        col("flags", DataType::Int32),
        col("scope_name", DataType::Utf8),
        col("attributes", attribute_map()),
        col("resource_attributes", attribute_map()),
    ]))
});

static PROFILES: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        col("ts", timestamp()),
        col("ts_unix_nano", DataType::Int64),
        col("service", DataType::Utf8),
        col("profile_type", DataType::Utf8),
        col("value", DataType::Int64),
        col("weight_ns", DataType::Int64),
        col("frames", list(DataType::Utf8)),
        col("resource_attributes", attribute_map()),
    ]))
});

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip() {
        for s in Signal::ALL {
            assert_eq!(Signal::from_name(s.table()), Some(s));
            assert_eq!(Signal::from_name(s.path_name()), Some(s));
        }
        assert_eq!(Signal::Spans.path_name(), "traces");
        assert_eq!(Signal::from_name("events"), None);
    }

    #[test]
    fn every_table_has_the_common_columns() {
        for s in Signal::ALL {
            let schema = s.schema();
            for name in ["ts", "ts_unix_nano", "service", "resource_attributes"] {
                assert!(schema.field_with_name(name).is_ok(), "{} lacks {name}", s.table());
            }
        }
    }
}

/// A table SQL can read: a signal's table, or a summary derived from one (`svc_1m`, `edge_1m`, `rum`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SqlTable {
    /// The name in SQL.
    pub name: &'static str,
    /// The name the file lookup and storage use (`traces` for spans; a summary's own name).
    pub path_name: &'static str,
}

impl SqlTable {
    /// Every table, in a fixed order.
    pub const ALL: [SqlTable; 7] = [
        SqlTable {
            name: "logs",
            path_name: "logs",
        },
        SqlTable {
            name: "spans",
            path_name: "traces",
        },
        SqlTable {
            name: "metrics",
            path_name: "metrics",
        },
        SqlTable {
            name: "profiles",
            path_name: "profiles",
        },
        SqlTable {
            name: "svc_1m",
            path_name: "svc_1m",
        },
        SqlTable {
            name: "edge_1m",
            path_name: "edge_1m",
        },
        SqlTable {
            name: "rum",
            path_name: "rum",
        },
    ];

    /// The table of a SQL name (any case).
    #[must_use]
    pub fn named(name: &str) -> Option<SqlTable> {
        Self::ALL.into_iter().find(|t| t.name.eq_ignore_ascii_case(name))
    }

    /// The table's columns.
    #[must_use]
    pub fn schema(self) -> SchemaRef {
        match Signal::from_name(self.name) {
            Some(signal) => signal.schema(),
            None => match self.name {
                "svc_1m" => SVC_1M.clone(),
                "edge_1m" => EDGE_1M.clone(),
                _ => RUM.clone(),
            },
        }
    }
}

/// Per minute, service and platform: requests, errors, their total duration and the service's details.
static SVC_1M: LazyLock<SchemaRef> = LazyLock::new(|| {
    let mut fields = vec![
        col("ts", timestamp()),
        col("service", DataType::Utf8),
        col("platform", DataType::Utf8),
        col("requests", DataType::Int64),
        col("errors", DataType::Int64),
        col("duration_ns_sum", DataType::Int64),
    ];
    for name in [
        "namespace",
        "version",
        "language",
        "runtime",
        "runtime_version",
        "k8s_namespace",
        "k8s_deployment",
        "k8s_pod",
        "cloud",
        "account",
        "region",
        "zone",
        "host",
    ] {
        fields.push(col(name, DataType::Utf8));
    }
    Arc::new(Schema::new(fields))
});

/// Per minute: calls from one service to another.
static EDGE_1M: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        col("ts", timestamp()),
        col("source", DataType::Utf8),
        col("target", DataType::Utf8),
        col("calls", DataType::Int64),
        col("errors", DataType::Int64),
    ]))
});

/// The browser script's events (the Web page).
static RUM: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        col("ts", timestamp()),
        col("service", DataType::Utf8),
        col("trace_id", DataType::Utf8),
        col("body", DataType::Utf8),
        col("severity_number", DataType::Int32),
        col("attributes", attribute_map()),
        col("resource_attributes", attribute_map()),
    ]))
});
