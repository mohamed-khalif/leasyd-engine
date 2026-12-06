//! SQL functions the compiled queries use beyond `DataFusion`'s own:
//!
//! - `leasyd_sorted_json(map)`: an attribute map as JSON with its keys sorted (`{"a":"1","b":"2"}`),
//!   so a set of attributes has one text whatever the order it was written in (`json:` groups, the
//!   labels of a series).
//! - `leasyd_hash(text)`: a short stable key for a text (`hash:` groups: one key per attribute set or
//!   series). Its values are opaque: only equal or not matters.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, MapArray, StringArray, StringBuilder};
use arrow::datatypes::DataType;
use datafusion::common::{Result, exec_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

/// Both functions, to register on a session.
#[must_use]
pub fn all() -> Vec<ScalarUDF> {
    vec![ScalarUDF::from(SortedJson::new()), ScalarUDF::from(Hash::new())]
}

/// `leasyd_sorted_json(map)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SortedJson {
    signature: Signature,
}

impl SortedJson {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

fn text(a: &ArrayRef, i: usize) -> Option<String> {
    if a.is_null(i) {
        return None;
    }
    match a.data_type() {
        DataType::Utf8 => Some(a.as_string::<i32>().value(i).to_owned()),
        DataType::LargeUtf8 => Some(a.as_string::<i64>().value(i).to_owned()),
        DataType::Utf8View => Some(a.as_string_view().value(i).to_owned()),
        _ => arrow::util::display::array_value_to_string(a, i).ok(),
    }
}

fn sorted_json(map: &MapArray, i: usize) -> Option<String> {
    if map.is_null(i) {
        return None;
    }
    let entries = map.value(i);
    let (keys, values) = (entries.column(0), entries.column(1));
    let mut m: BTreeMap<String, Option<String>> = BTreeMap::new();
    for j in 0..entries.len() {
        if let Some(k) = text(keys, j) {
            m.insert(k, text(values, j));
        }
    }
    serde_json::to_string(&m).ok()
}

impl ScalarUDFImpl for SortedJson {
    fn name(&self) -> &'static str {
        "leasyd_sorted_json"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let Some(map) = arrays.first().and_then(|a| a.as_any().downcast_ref::<MapArray>()) else {
            return exec_err!("leasyd_sorted_json takes an attribute map");
        };
        let mut out = StringBuilder::with_capacity(rows, rows * 32);
        for i in 0..map.len() {
            out.append_option(sorted_json(map, i));
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}

/// `leasyd_hash(text)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Hash {
    signature: Signature,
}

impl Hash {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

/// FNV-1a, 64 bits: fixed, so keys are the same in every worker and run.
fn fnv(data: &[u8]) -> u64 {
    data.iter().fold(0xcbf2_9ce4_8422_2325_u64, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

impl ScalarUDFImpl for Hash {
    fn name(&self) -> &'static str {
        "leasyd_hash"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let Some(a) = arrays.first() else {
            return exec_err!("leasyd_hash takes one value");
        };
        // A missing value hashes as "" (DuckDB's hash of NULL is a fixed value too).
        let out: StringArray = (0..a.len())
            .map(|i| Some(fnv(text(a, i).unwrap_or_default().as_bytes()).to_string()))
            .collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}
