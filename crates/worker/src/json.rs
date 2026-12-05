//! Arrow values -> the JSON the API returns, as the current engine writes them (its `_jsonable`):
//! times as `2026-01-17T20:01:10.373859Z` (UTC, microseconds), maps as objects, lists as arrays,
//! structs as objects, NaN and infinities as null.

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, LargeListArray, ListArray, MapArray, StructArray,
};
use arrow::datatypes::{
    DataType, Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow::record_batch::RecordBatch;
use chrono::DateTime;
use serde_json::{Map, Number, Value};

/// The rows of record batches as JSON values (one `Vec` per row, in column order).
#[must_use]
pub fn rows(batches: &[RecordBatch]) -> Vec<Vec<Value>> {
    let mut out = Vec::new();
    for b in batches {
        for r in 0..b.num_rows() {
            out.push(b.columns().iter().map(|c| value(c, r)).collect());
        }
    }
    out
}

fn float(v: f64) -> Value {
    Number::from_f64(v).map_or(Value::Null, Value::Number)
}

fn time_text(micros: i64) -> Value {
    DateTime::from_timestamp_micros(micros).map_or(Value::Null, |t| {
        Value::String(t.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string())
    })
}

/// One cell as JSON.
#[must_use]
pub fn value(a: &ArrayRef, i: usize) -> Value {
    if a.is_null(i) {
        return Value::Null;
    }
    match a.data_type() {
        DataType::Utf8 => Value::String(a.as_string::<i32>().value(i).to_owned()),
        DataType::LargeUtf8 => Value::String(a.as_string::<i64>().value(i).to_owned()),
        DataType::Utf8View => Value::String(a.as_string_view().value(i).to_owned()),
        DataType::Boolean => Value::Bool(
            a.as_any()
                .downcast_ref::<BooleanArray>()
                .is_some_and(|b| b.value(i)),
        ),
        DataType::Int8 => Value::from(a.as_primitive::<Int8Type>().value(i)),
        DataType::Int16 => Value::from(a.as_primitive::<Int16Type>().value(i)),
        DataType::Int32 => Value::from(a.as_primitive::<Int32Type>().value(i)),
        DataType::Int64 => Value::from(a.as_primitive::<Int64Type>().value(i)),
        DataType::UInt8 => Value::from(a.as_primitive::<UInt8Type>().value(i)),
        DataType::UInt16 => Value::from(a.as_primitive::<UInt16Type>().value(i)),
        DataType::UInt32 => Value::from(a.as_primitive::<UInt32Type>().value(i)),
        DataType::UInt64 => Value::from(a.as_primitive::<UInt64Type>().value(i)),
        DataType::Float32 => float(f64::from(a.as_primitive::<Float32Type>().value(i))),
        DataType::Float64 => float(a.as_primitive::<Float64Type>().value(i)),
        DataType::Date32 => {
            let days = a.as_primitive::<Date32Type>().value(i);
            DateTime::from_timestamp(i64::from(days) * 86_400, 0)
                .map_or(Value::Null, |t| Value::String(t.format("%Y-%m-%d").to_string()))
        }
        DataType::Timestamp(unit, _) => time_text(match unit {
            TimeUnit::Second => a
                .as_primitive::<TimestampSecondType>()
                .value(i)
                .saturating_mul(1_000_000),
            TimeUnit::Millisecond => a
                .as_primitive::<TimestampMillisecondType>()
                .value(i)
                .saturating_mul(1_000),
            TimeUnit::Microsecond => a.as_primitive::<TimestampMicrosecondType>().value(i),
            TimeUnit::Nanosecond => a
                .as_primitive::<TimestampNanosecondType>()
                .value(i)
                .div_euclid(1_000),
        }),
        DataType::List(_) => list(
            a.as_any()
                .downcast_ref::<ListArray>()
                .map(|l| l.value(i))
                .as_ref(),
        ),
        DataType::LargeList(_) => list(
            a.as_any()
                .downcast_ref::<LargeListArray>()
                .map(|l| l.value(i))
                .as_ref(),
        ),
        DataType::Map(_, _) => {
            let Some(m) = a.as_any().downcast_ref::<MapArray>() else {
                return Value::Null;
            };
            let entries = m.value(i);
            let (keys, vals) = (entries.column(0), entries.column(1));
            let mut out = Map::new();
            for j in 0..entries.len() {
                let k = match value(keys, j) {
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                out.insert(k, value(vals, j));
            }
            Value::Object(out)
        }
        DataType::Struct(fields) => {
            let Some(s) = a.as_any().downcast_ref::<StructArray>() else {
                return Value::Null;
            };
            Value::Object(
                fields
                    .iter()
                    .zip(s.columns())
                    .map(|(f, c)| (f.name().clone(), value(c, i)))
                    .collect(),
            )
        }
        other => Value::String(format!("<unsupported type {other}>")),
    }
}

fn list(items: Option<&ArrayRef>) -> Value {
    items.map_or(Value::Null, |a| {
        Value::Array((0..a.len()).map(|j| value(a, j)).collect())
    })
}
