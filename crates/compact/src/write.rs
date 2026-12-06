//! Rows -> Parquet files, as `compact.compact()` writes them: one group per (service, event day,
//! event hour), its rows in order (`ts_unix_nano`; metrics by `metric_name` first, profiles by
//! `profile_type`), split every `max_rows` rows into `part-<batch>-NNN.parquet`.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, ListArray, MapArray, RecordBatch,
    StringArray, StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields, SchemaRef};
use leasyd_schema::Signal;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;

use crate::rows::{Cols, Map, Row};

/// Rows per row group (`DuckDB`'s `ROW_GROUP_SIZE 122880`).
pub const ROW_GROUP_ROWS: usize = 122_880;

/// One written file.
#[derive(Debug, Clone)]
pub struct Written {
    /// `service.name` (as stored; the path has it made safe).
    pub service: String,
    /// Event day.
    pub dt: String,
    /// Event hour.
    pub hour: String,
    /// Part number.
    pub part: usize,
    /// `dt=<day>/hour=<HH>/service=<safe>/part-<batch>-NNN.parquet`.
    pub relpath: String,
    /// Rows.
    pub rows: usize,
    /// Earliest and latest `ts` (`2026-09-26T20:00:00.000000Z`).
    pub min_ts: String,
    /// Latest.
    pub max_ts: String,
    /// The Parquet file.
    pub bytes: Vec<u8>,
    /// Its search filter.
    pub bloom: crate::bloom::Bloom,
}

/// `[^A-Za-z0-9._-]` -> `_`, at most 128 characters, never empty.
#[must_use]
pub fn safe_service(name: &str) -> String {
    let s: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .take(128)
        .collect();
    if s.is_empty() { "unknown".into() } else { s }
}

fn day_hour(ts_us: i64) -> (String, String) {
    let t = chrono::DateTime::from_timestamp_micros(ts_us).unwrap_or_default();
    (t.format("%Y-%m-%d").to_string(), t.format("%H").to_string())
}

/// `strftime(ts, '%Y-%m-%dT%H:%M:%S.%fZ')`.
#[must_use]
pub fn iso_us(ts_us: i64) -> String {
    chrono::DateTime::from_timestamp_micros(ts_us)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%S.%6fZ")
        .to_string()
}

fn sort_key(r: &Row) -> (Option<&str>, i64) {
    match &r.cols {
        Cols::Metric(m) => (m.metric_name.as_deref(), r.ts_ns),
        Cols::Profile { profile_type, .. } => (Some(profile_type.as_str()), r.ts_ns),
        _ => (None, r.ts_ns),
    }
}

/// Orders rows as the files hold them (NULL names last, as `DuckDB` sorts).
pub fn sort_rows(rows: &mut [Row]) {
    rows.sort_by(|a, b| {
        let (ka, ta) = sort_key(a);
        let (kb, tb) = sort_key(b);
        let k = match (ka, kb) {
            (Some(x), Some(y)) => x.cmp(y),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        };
        k.then(ta.cmp(&tb))
    });
}

/// Writes the rows of one signal as files.
pub fn write(
    signal: Signal,
    rows: Vec<Row>,
    batch_id: &str,
    max_rows: usize,
    bloom: &dyn Fn(&[Row]) -> crate::bloom::Bloom,
) -> Result<Vec<Written>, String> {
    // (service, dt, hour) groups, in order.
    let mut groups: std::collections::BTreeMap<(String, String, String), Vec<Row>> =
        std::collections::BTreeMap::new();
    for r in rows {
        let (dt, hour) = day_hour(r.ts_us());
        groups
            .entry((r.service.to_string(), dt, hour))
            .or_default()
            .push(r);
    }
    let mut out = Vec::new();
    for ((service, dt, hour), mut group) in groups {
        sort_rows(&mut group);
        for (part, chunk) in group.chunks(max_rows.max(1)).enumerate() {
            let relpath = format!(
                "dt={dt}/hour={hour}/service={}/part-{batch_id}-{part:03}.parquet",
                safe_service(&service)
            );
            let batch = batch(signal, chunk)?;
            let bytes = parquet_bytes(&batch)?;
            let lo = chunk.iter().map(Row::ts_us).min().unwrap_or_default();
            let hi = chunk.iter().map(Row::ts_us).max().unwrap_or_default();
            out.push(Written {
                service: service.clone(),
                dt: dt.clone(),
                hour: hour.clone(),
                part,
                relpath,
                rows: chunk.len(),
                min_ts: iso_us(lo),
                max_ts: iso_us(hi),
                bytes,
                bloom: bloom(chunk),
            });
        }
    }
    Ok(out)
}

/// Columns whose values repeat (dictionary-encoded, as `DuckDB` chooses for them); the rest (times,
/// ids, messages, attribute values) are written plain, which compresses better for values that are
/// mostly distinct.
const DICTIONARY_COLUMNS: [&str; 22] = [
    "service",
    "severity_number",
    "severity_text",
    "scope_name",
    "attributes.key_value.key",
    "resource_attributes.key_value.key",
    "resource_attributes.key_value.value",
    "name",
    "kind",
    "status_code",
    "status_message",
    "metric_name",
    "metric_type",
    "unit",
    "description",
    "temporality",
    "is_monotonic",
    "flags",
    "profile_type",
    "frames.list.element",
    "events.list.element.name",
    "gen_ai_operation",
];

/// Time columns, written as deltas (sorted or nearly so within a file): 2% smaller files than
/// `DuckDB`'s, which reads them (as `DataFusion` does).
const DELTA_COLUMNS: [&str; 6] = [
    "ts",
    "ts_unix_nano",
    "observed_ts",
    "end_ts",
    "start_ts",
    "duration_ns",
];

/// The Parquet writer's settings.
pub fn writer_props() -> Result<WriterProperties, String> {
    let mut b = WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(3).map_err(|e| e.to_string())?,
        ))
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_dictionary_enabled(false);
    for c in DICTIONARY_COLUMNS {
        b = b.set_column_dictionary_enabled(
            ColumnPath::from(c.split('.').map(str::to_owned).collect::<Vec<_>>()),
            true,
        );
    }
    for c in DELTA_COLUMNS {
        b = b.set_column_encoding(ColumnPath::from(c), parquet::basic::Encoding::DELTA_BINARY_PACKED);
    }
    Ok(b.build())
}

/// A Parquet writer into `buf` with `writer_props`, without the Arrow schema copy in the footer
/// (as `DuckDB` writes them: smaller files; readers take the types from the Parquet schema).
pub fn parquet_writer<'b>(
    buf: &'b mut Vec<u8>,
    schema: SchemaRef,
) -> Result<ArrowWriter<&'b mut Vec<u8>>, String> {
    let opts = parquet::arrow::arrow_writer::ArrowWriterOptions::new()
        .with_properties(writer_props()?)
        .with_skip_arrow_metadata(true);
    ArrowWriter::try_new_with_options(buf, schema, opts).map_err(|e| e.to_string())
}

/// A batch as a zstd Parquet file.
pub fn parquet_bytes(batch: &RecordBatch) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    let mut w = parquet_writer(&mut buf, batch.schema())?;
    w.write(batch).map_err(|e| e.to_string())?;
    w.close().map_err(|e| e.to_string())?;
    Ok(buf)
}

// ------------------------------------------------------------------ arrays

pub(crate) fn strings<'a>(v: impl Iterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(v.collect::<StringArray>())
}

pub(crate) fn ts_us(v: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(v.collect::<TimestampMicrosecondArray>())
}

pub(crate) fn i64s(v: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(v.collect::<Int64Array>())
}

pub(crate) fn i32s(v: impl Iterator<Item = Option<i32>>) -> ArrayRef {
    Arc::new(v.collect::<Int32Array>())
}

fn f64s(v: impl Iterator<Item = Option<f64>>) -> ArrayRef {
    Arc::new(v.collect::<Float64Array>())
}

pub(crate) fn field_of(schema: &Fields, name: &str) -> Arc<Field> {
    schema
        .iter()
        .find(|f| f.name() == name)
        .cloned()
        .unwrap_or_else(|| unreachable!("no column {name}"))
}

/// A map column (`MAP(VARCHAR, VARCHAR)`), never NULL.
pub(crate) fn maps<'a>(dt: &DataType, v: impl Iterator<Item = &'a Map>) -> ArrayRef {
    let DataType::Map(entries, sorted) = dt else {
        unreachable!("a map type")
    };
    let DataType::Struct(kv) = entries.data_type() else {
        unreachable!("map entries")
    };
    let mut offsets = vec![0i32];
    let (mut keys, mut values): (Vec<&str>, Vec<Option<&str>>) = (Vec::new(), Vec::new());
    for m in v {
        for (k, x) in m {
            keys.push(k);
            values.push(x.as_deref());
        }
        offsets.push(i32::try_from(keys.len()).unwrap_or(i32::MAX));
    }
    let entries_array = StructArray::new(
        kv.clone(),
        vec![
            Arc::new(StringArray::from(keys)) as ArrayRef,
            Arc::new(StringArray::from(values)),
        ],
        None,
    );
    Arc::new(MapArray::new(
        entries.clone(),
        OffsetBuffer::new(offsets.into()),
        entries_array,
        None,
        *sorted,
    ))
}

/// A list column from per-row items (None: a NULL list).
fn list_of(dt: &DataType, lens: &[Option<usize>], values: ArrayRef) -> ArrayRef {
    let DataType::List(item) = dt else {
        unreachable!("a list type")
    };
    let mut offsets = vec![0i32];
    let mut total = 0usize;
    for l in lens {
        total += l.unwrap_or(0);
        offsets.push(i32::try_from(total).unwrap_or(i32::MAX));
    }
    let nulls = NullBuffer::from(lens.iter().map(Option::is_some).collect::<Vec<_>>());
    let nulls = (nulls.null_count() > 0).then_some(nulls);
    Arc::new(ListArray::new(
        item.clone(),
        OffsetBuffer::new(offsets.into()),
        values,
        nulls,
    ))
}

fn item_fields(dt: &DataType) -> Fields {
    let DataType::List(item) = dt else {
        unreachable!("a list type")
    };
    let DataType::Struct(f) = item.data_type() else {
        unreachable!("a list of structs")
    };
    f.clone()
}

fn struct_of(fields: Fields, columns: Vec<ArrayRef>) -> ArrayRef {
    Arc::new(StructArray::new(fields, columns, None))
}

/// The rows of one file as a batch with the signal's schema.
pub fn batch(signal: Signal, rows: &[Row]) -> Result<RecordBatch, String> {
    let schema: SchemaRef = signal.schema();
    let f = schema.fields();
    let common_ts = ts_us(rows.iter().map(|r| Some(r.ts_us())));
    let ts_ns = i64s(rows.iter().map(|r| Some(r.ts_ns)));
    let service = strings(rows.iter().map(|r| Some(&*r.service)));
    let res = maps(
        field_of(f, "resource_attributes").data_type(),
        rows.iter().map(|r| r.resource_attributes.as_ref()),
    );
    let columns: Vec<ArrayRef> = match signal {
        Signal::Logs => {
            let l: Vec<_> = rows
                .iter()
                .map(|r| match &r.cols {
                    Cols::Log {
                        observed_ns,
                        severity_number,
                        severity_text,
                        body,
                        trace_id,
                        span_id,
                        scope_name,
                        attributes,
                    } => (
                        observed_ns,
                        severity_number,
                        severity_text,
                        body,
                        trace_id,
                        span_id,
                        scope_name,
                        attributes,
                    ),
                    _ => unreachable!("log rows"),
                })
                .collect();
            vec![
                common_ts,
                ts_ns,
                ts_us(l.iter().map(|x| x.0.map(|n| n / 1000))),
                service,
                i32s(l.iter().map(|x| *x.1)),
                strings(l.iter().map(|x| x.2.as_deref())),
                strings(l.iter().map(|x| x.3.as_deref())),
                strings(l.iter().map(|x| x.4.as_deref())),
                strings(l.iter().map(|x| x.5.as_deref())),
                strings(l.iter().map(|x| x.6.as_deref())),
                maps(field_of(f, "attributes").data_type(), l.iter().map(|x| x.7)),
                res,
            ]
        }
        Signal::Spans => spans_columns(f, rows, common_ts, ts_ns, service, res),
        Signal::Metrics => metrics_columns(f, rows, common_ts, ts_ns, service, res),
        Signal::Profiles => {
            let p: Vec<_> = rows
                .iter()
                .map(|r| match &r.cols {
                    Cols::Profile {
                        profile_type,
                        value,
                        weight_ns,
                        frames,
                    } => (profile_type, value, weight_ns, frames),
                    _ => unreachable!("profile rows"),
                })
                .collect();
            let frames_dt = field_of(f, "frames").data_type().clone();
            let lens: Vec<Option<usize>> = p.iter().map(|x| Some(x.3.len())).collect();
            let items = strings(p.iter().flat_map(|x| x.3.iter().map(Option::as_deref)));
            vec![
                common_ts,
                ts_ns,
                service,
                strings(p.iter().map(|x| Some(x.0.as_str()))),
                i64s(p.iter().map(|x| *x.1)),
                i64s(p.iter().map(|x| *x.2)),
                list_of(&frames_dt, &lens, items),
                res,
            ]
        }
    };
    RecordBatch::try_new(schema, columns).map_err(|e| e.to_string())
}

fn attr<'a>(m: &'a Map, k: &str) -> Option<&'a str> {
    m.iter().find(|(key, _)| key == k).and_then(|(_, v)| v.as_deref())
}

fn spans_columns(
    f: &Fields,
    rows: &[Row],
    ts: ArrayRef,
    ts_ns: ArrayRef,
    service: ArrayRef,
    res: ArrayRef,
) -> Vec<ArrayRef> {
    struct S<'a> {
        end_ns: Option<i64>,
        name: Option<&'a str>,
        kind: Option<i32>,
        status_code: i32,
        status_message: Option<&'a str>,
        trace_id: Option<&'a str>,
        span_id: Option<&'a str>,
        parent_span_id: Option<&'a str>,
        trace_state: Option<&'a str>,
        scope_name: Option<&'a str>,
        attributes: &'a Map,
        events: &'a [crate::rows::Event],
        links: &'a [crate::rows::Link],
    }
    let s: Vec<S> = rows
        .iter()
        .map(|r| match &r.cols {
            Cols::Span {
                end_ns,
                name,
                kind,
                status_code,
                status_message,
                trace_id,
                span_id,
                parent_span_id,
                trace_state,
                scope_name,
                attributes,
                events,
                links,
            } => S {
                end_ns: *end_ns,
                name: name.as_deref(),
                kind: *kind,
                status_code: *status_code,
                status_message: status_message.as_deref(),
                trace_id: trace_id.as_deref(),
                span_id: span_id.as_deref(),
                parent_span_id: parent_span_id.as_deref(),
                trace_state: trace_state.as_deref(),
                scope_name: scope_name.as_deref(),
                attributes,
                events,
                links,
            },
            _ => unreachable!("span rows"),
        })
        .collect();
    let map_dt = field_of(f, "attributes").data_type().clone();
    let ev_dt = field_of(f, "events").data_type().clone();
    let ev_fields = item_fields(&ev_dt);
    let all_ev: Vec<&crate::rows::Event> = s.iter().flat_map(|x| x.events.iter()).collect();
    let ev_values = struct_of(
        ev_fields.clone(),
        vec![
            ts_us(all_ev.iter().map(|e| e.ts)),
            strings(all_ev.iter().map(|e| e.name.as_deref())),
            maps(&map_dt, all_ev.iter().map(|e| &e.attributes)),
        ],
    );
    let lk_dt = field_of(f, "links").data_type().clone();
    let lk_fields = item_fields(&lk_dt);
    let all_lk: Vec<&crate::rows::Link> = s.iter().flat_map(|x| x.links.iter()).collect();
    let lk_values = struct_of(
        lk_fields,
        vec![
            strings(all_lk.iter().map(|l| l.trace_id.as_deref())),
            strings(all_lk.iter().map(|l| l.span_id.as_deref())),
            strings(all_lk.iter().map(|l| l.trace_state.as_deref())),
            maps(&map_dt, all_lk.iter().map(|l| &l.attributes)),
        ],
    );
    let ts_list: Vec<i64> = rows.iter().map(|r| r.ts_ns).collect();
    let first = |m: &Map, keys: &[&str]| keys.iter().find_map(|k| attr(m, k)).map(str::to_owned);
    vec![
        ts,
        ts_ns,
        ts_us(s.iter().map(|x| x.end_ns.map(|n| n / 1000))),
        i64s(s.iter().zip(&ts_list).map(|(x, t)| x.end_ns.map(|e| e - t))),
        service,
        strings(s.iter().map(|x| x.name)),
        i32s(s.iter().map(|x| x.kind)),
        i32s(s.iter().map(|x| Some(x.status_code))),
        strings(s.iter().map(|x| x.status_message)),
        strings(s.iter().map(|x| x.trace_id)),
        strings(s.iter().map(|x| x.span_id)),
        strings(s.iter().map(|x| x.parent_span_id)),
        strings(s.iter().map(|x| x.trace_state)),
        strings(s.iter().map(|x| x.scope_name)),
        maps(&map_dt, s.iter().map(|x| x.attributes)),
        res,
        list_of(
            &ev_dt,
            &s.iter().map(|x| Some(x.events.len())).collect::<Vec<_>>(),
            ev_values,
        ),
        list_of(
            &lk_dt,
            &s.iter().map(|x| Some(x.links.len())).collect::<Vec<_>>(),
            lk_values,
        ),
        // GenAI columns from the attributes.
        strings(
            s.iter()
                .map(|x| {
                    first(
                        x.attributes,
                        &["gen_ai.conversation.id", "session.id", "langfuse.session.id"],
                    )
                })
                .collect::<Vec<_>>()
                .iter()
                .map(|v| v.as_deref().filter(|x| !x.is_empty())),
        ),
        strings(s.iter().map(|x| attr(x.attributes, "gen_ai.operation.name"))),
        strings(s.iter().map(|x| {
            attr(x.attributes, "gen_ai.response.model").or_else(|| attr(x.attributes, "gen_ai.request.model"))
        })),
        strings(s.iter().map(|x| attr(x.attributes, "gen_ai.agent.name"))),
        strings(s.iter().map(|x| attr(x.attributes, "gen_ai.tool.name"))),
        i64s(s.iter().map(|x| {
            let v = attr(x.attributes, "gen_ai.usage.input_tokens")
                .or_else(|| attr(x.attributes, "gen_ai.usage.prompt_tokens"));
            crate::duck::try_int(v, i128::from(i64::MIN), i128::from(i64::MAX)).map(|n| n as i64)
        })),
        i64s(s.iter().map(|x| {
            let v = attr(x.attributes, "gen_ai.usage.output_tokens")
                .or_else(|| attr(x.attributes, "gen_ai.usage.completion_tokens"));
            crate::duck::try_int(v, i128::from(i64::MIN), i128::from(i64::MAX)).map(|n| n as i64)
        })),
        f64s(
            s.iter()
                .map(|x| crate::duck::try_double(attr(x.attributes, "gen_ai.usage.cost"))),
        ),
    ]
}

fn metrics_columns(
    f: &Fields,
    rows: &[Row],
    ts: ArrayRef,
    ts_ns: ArrayRef,
    service: ArrayRef,
    res: ArrayRef,
) -> Vec<ArrayRef> {
    let m: Vec<&crate::rows::Metric> = rows
        .iter()
        .map(|r| match &r.cols {
            Cols::Metric(m) => m.as_ref(),
            _ => unreachable!("metric rows"),
        })
        .collect();
    let i64_list = |name: &str, get: &dyn Fn(&crate::rows::Metric) -> &Option<Vec<Option<i64>>>| {
        let dt = field_of(f, name).data_type().clone();
        let lens: Vec<Option<usize>> = m.iter().map(|x| get(x).as_ref().map(Vec::len)).collect();
        let values = i64s(m.iter().flat_map(|x| get(x).iter().flatten().copied()));
        list_of(&dt, &lens, values)
    };
    let bounds_dt = field_of(f, "explicit_bounds").data_type().clone();
    let bounds = list_of(
        &bounds_dt,
        &m.iter()
            .map(|x| x.explicit_bounds.as_ref().map(Vec::len))
            .collect::<Vec<_>>(),
        f64s(m.iter().flat_map(|x| x.explicit_bounds.iter().flatten().copied())),
    );
    let q_dt = field_of(f, "quantiles").data_type().clone();
    let all_q: Vec<&crate::rows::Quantile> = m.iter().flat_map(|x| x.quantiles.iter().flatten()).collect();
    let q_values = struct_of(
        item_fields(&q_dt),
        vec![
            f64s(all_q.iter().map(|q| q.quantile)),
            f64s(all_q.iter().map(|q| q.value)),
        ],
    );
    let quantiles = list_of(
        &q_dt,
        &m.iter()
            .map(|x| x.quantiles.as_ref().map(Vec::len))
            .collect::<Vec<_>>(),
        q_values,
    );
    vec![
        ts,
        ts_ns,
        ts_us(m.iter().map(|x| x.start_ns.map(|n| n / 1000))),
        service,
        strings(m.iter().map(|x| x.metric_name.as_deref())),
        strings(m.iter().map(|x| Some(x.metric_type))),
        strings(m.iter().map(|x| x.unit.as_deref())),
        strings(m.iter().map(|x| x.description.as_deref())),
        i32s(m.iter().map(|x| x.temporality)),
        Arc::new(m.iter().map(|x| x.is_monotonic).collect::<BooleanArray>()),
        f64s(m.iter().map(|x| x.value)),
        i64s(m.iter().map(|x| x.count)),
        f64s(m.iter().map(|x| x.sum)),
        f64s(m.iter().map(|x| x.min)),
        f64s(m.iter().map(|x| x.max)),
        i64_list("bucket_counts", &|x| &x.bucket_counts),
        bounds,
        i32s(m.iter().map(|x| x.exp_scale)),
        i64s(m.iter().map(|x| x.exp_zero_count)),
        i32s(m.iter().map(|x| x.exp_positive_offset)),
        i64_list("exp_positive_bucket_counts", &|x| &x.exp_positive_bucket_counts),
        i32s(m.iter().map(|x| x.exp_negative_offset)),
        i64_list("exp_negative_bucket_counts", &|x| &x.exp_negative_bucket_counts),
        quantiles,
        i32s(m.iter().map(|x| x.flags)),
        strings(m.iter().map(|x| x.scope_name.as_deref())),
        maps(
            field_of(f, "attributes").data_type(),
            m.iter().map(|x| &x.attributes),
        ),
        res,
    ]
}
