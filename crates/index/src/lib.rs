//! Indexes that let the coordinator skip files and row groups before any worker starts (Oodle's text
//! index and stats, in a form exact for Leasyd's queries). One index per Parquet file, kept beside the
//! data (`key`), with, for each row group:
//!
//! - **text**: a Bloom filter of the three-character pieces (trigrams, lowercased) of each text column's
//!   values. A `contains` search (any part of a value, any case) can only match a row group holding all
//!   of its term's trigrams, so one missing trigram rules the row group out; never a wrong "out".
//!   Terms shorter than three characters can't be checked and rule nothing out.
//! - **values**: the distinct values of a few low-variety columns (service, severity, span name ...),
//!   when there are at most `MAX_VALUES`, for `=` and `in` conditions and the `services` filter.
//!
//! A row group that can't match is skipped; a file with none that can is not read at all.

pub mod bloom;

use std::collections::{BTreeMap, BTreeSet};

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::DataType;
use leasyd_query::{FileRef, Query};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub use bloom::Bloom;

/// Changes when the index format or meaning changes (old indexes are then ignored).
pub const VERSION: u32 = 1;
/// Distinct values kept per column and row group (more: the column isn't indexed there).
pub const MAX_VALUES: usize = 256;

/// The text and value columns indexed for a signal (`logs`, `traces`, `metrics`).
#[must_use]
pub fn columns(signal: &str) -> (&'static [&'static str], &'static [&'static str]) {
    match signal {
        "logs" => (&["body"], &["service", "severity_text", "scope_name"]),
        "traces" => (&["name", "status_message"], &["service", "name"]),
        "metrics" => (&[], &["service", "metric_name", "metric_type"]),
        _ => (&[], &[]),
    }
}

/// One row group's index.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RowGroupIndex {
    /// Rows in the row group.
    pub rows: u64,
    /// Text column -> trigram filter.
    pub text: BTreeMap<String, Bloom>,
    /// Value column -> its distinct values (absent: more than `MAX_VALUES`).
    pub values: BTreeMap<String, BTreeSet<String>>,
}

/// One file's index.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileIndex {
    /// `VERSION` when built.
    pub version: u32,
    /// The signal (`logs`, `traces`, `metrics`).
    pub signal: String,
    /// Per row group, in file order.
    pub row_groups: Vec<RowGroupIndex>,
}

/// Where a file's index is kept: `<prefix>/<sha256 of the file's path>.idx`.
#[must_use]
pub fn key(prefix: &str, file_path: &str) -> String {
    let hex = Sha256::digest(file_path.as_bytes())
        .iter()
        .fold(String::new(), |mut s, b| {
            use std::fmt::Write;
            let _ = write!(s, "{b:02x}");
            s
        });
    format!("{prefix}/{hex}.idx")
}

/// A character as the index sees it: ASCII lowercased; the two other characters a case-insensitive
/// match pairs with an ASCII letter (KELVIN SIGN with k, LONG S with s) as that letter; anything else
/// as one placeholder (a search term with such characters isn't checked, see `term_trigrams`).
fn fold(c: char) -> char {
    match c {
        '\u{212A}' => 'k',
        '\u{17F}' => 's',
        c if c.is_ascii() => c.to_ascii_lowercase(),
        _ => '\u{FFFD}',
    }
}

/// The folded three-character pieces of a value.
fn trigrams(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().map(fold).collect();
    chars.windows(3).map(|w| w.iter().collect()).collect()
}

/// A search term's pieces, if it can be checked: at least three characters, all ASCII.
fn term_trigrams(term: &str) -> Option<Vec<String>> {
    (term.is_ascii() && term.len() >= 3).then(|| trigrams(term))
}

fn text_of(a: &ArrayRef, i: usize) -> Option<String> {
    if a.is_null(i) {
        return None;
    }
    Some(match a.data_type() {
        DataType::Utf8 => a.as_string::<i32>().value(i).to_owned(),
        DataType::LargeUtf8 => a.as_string::<i64>().value(i).to_owned(),
        DataType::Utf8View => a.as_string_view().value(i).to_owned(),
        _ => arrow::util::display::array_value_to_string(a, i).ok()?,
    })
}

/// Builds the index of a Parquet file (its bytes).
pub fn build(signal: &str, file: &bytes::Bytes) -> Result<FileIndex, String> {
    let (text_cols, value_cols) = columns(signal);
    let builder = ParquetRecordBatchReaderBuilder::try_new(file.clone()).map_err(|e| e.to_string())?;
    let groups = builder.metadata().num_row_groups();
    let mut row_groups = Vec::with_capacity(groups);
    for g in 0..groups {
        let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone())
            .and_then(|b| b.with_row_groups(vec![g]).build())
            .map_err(|e| e.to_string())?;
        let mut grams: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
        let mut values: BTreeMap<&str, Option<BTreeSet<String>>> =
            value_cols.iter().map(|c| (*c, Some(BTreeSet::new()))).collect();
        let mut rows = 0u64;
        for batch in reader {
            let batch = batch.map_err(|e| e.to_string())?;
            rows += batch.num_rows() as u64;
            for col in text_cols {
                let Some(a) = batch.column_by_name(col) else {
                    continue;
                };
                let set = grams.entry(col).or_default();
                for i in 0..a.len() {
                    if let Some(t) = text_of(a, i) {
                        set.extend(trigrams(&t));
                    }
                }
            }
            for col in value_cols {
                let (Some(a), Some(slot)) = (batch.column_by_name(col), values.get_mut(col)) else {
                    continue;
                };
                for i in 0..a.len() {
                    if let (Some(set), Some(v)) = (slot.as_mut(), text_of(a, i)) {
                        set.insert(v);
                        if set.len() > MAX_VALUES {
                            *slot = None;
                        }
                    }
                }
            }
        }
        let text = grams
            .into_iter()
            .map(|(col, set)| {
                let mut bloom = Bloom::for_items(set.len());
                for g in &set {
                    bloom.insert(g.as_bytes());
                }
                (col.to_owned(), bloom)
            })
            .collect();
        let values = values
            .into_iter()
            .filter_map(|(c, s)| s.map(|s| (c.to_owned(), s)))
            .collect();
        row_groups.push(RowGroupIndex { rows, text, values });
    }
    Ok(FileIndex {
        version: VERSION,
        signal: signal.to_owned(),
        row_groups,
    })
}

/// The index as stored: zstd-compressed JSON.
pub fn encode(index: &FileIndex) -> Result<Vec<u8>, String> {
    let json = serde_json::to_vec(index).map_err(|e| e.to_string())?;
    zstd::encode_all(json.as_slice(), 3).map_err(|e| e.to_string())
}

/// A stored index, if it is one of this version.
#[must_use]
pub fn decode(bytes: &[u8]) -> Option<FileIndex> {
    let json = zstd::decode_all(bytes).ok()?;
    serde_json::from_slice::<FileIndex>(&json)
        .ok()
        .filter(|i| i.version == VERSION)
}

fn value_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

impl RowGroupIndex {
    /// Whether rows of this row group may match the query (false: certainly none do).
    #[must_use]
    pub fn may_match(&self, q: &Query) -> bool {
        if let Some(services) = q.services.as_ref().filter(|s| !s.is_empty())
            && let Some(have) = self.values.get("service")
            && !services.iter().any(|s| have.contains(s))
        {
            return false;
        }
        q.conditions.iter().all(|c| {
            let field = c.field.as_str();
            match (c.op.as_str(), &c.value) {
                ("contains", Some(v)) => match (self.text.get(field), term_trigrams(&value_text(v))) {
                    (Some(bloom), Some(grams)) => grams.iter().all(|g| bloom.may_contain(g.as_bytes())),
                    _ => true,
                },
                // A number compares as a number (`as_double`), so only text values are checked.
                ("=", Some(Value::String(v))) => self.values.get(field).is_none_or(|have| have.contains(v)),
                ("in", Some(Value::Array(vs))) => self
                    .values
                    .get(field)
                    .is_none_or(|have| vs.iter().any(|v| have.contains(&value_text(v)))),
                _ => true,
            }
        })
    }
}

impl FileIndex {
    /// The row groups that may match (ascending).
    #[must_use]
    pub fn matching(&self, q: &Query) -> Vec<usize> {
        self.row_groups
            .iter()
            .enumerate()
            .filter(|(_, g)| g.may_match(q))
            .map(|(i, _)| i)
            .collect()
    }
}

/// Whether an index could rule anything out for this query (else don't fetch indexes at all).
#[must_use]
pub fn useful_for(q: &Query) -> bool {
    let (text, values) = columns(&q.signal);
    q.services.as_ref().is_some_and(|s| !s.is_empty())
        || q.conditions.iter().any(|c| {
            (c.op == "contains"
                && text.contains(&c.field.as_str())
                && c.value
                    .as_ref()
                    .is_some_and(|v| term_trigrams(&value_text(v)).is_some()))
                || (matches!(c.op.as_str(), "=" | "in") && values.contains(&c.field.as_str()))
        })
}

/// What pruning did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PruneStats {
    /// Files with an index.
    pub indexed: usize,
    /// Files left out entirely.
    pub files_skipped: usize,
    /// Row groups left out (in files still read).
    pub row_groups_skipped: usize,
}

/// Applies indexes to a lookup's files: files that can't match are dropped; files that partly can are
/// narrowed to the row groups that may (`FileRef::row_groups`). `indexes` is in `files`' order (None:
/// no index for that file, so it's read whole). If every file is left out, the first is kept with no
/// row groups, so the answer still has its shape (a count over no rows is one row saying 0).
#[must_use]
pub fn prune(
    q: &Query,
    files: Vec<FileRef>,
    indexes: &[Option<std::sync::Arc<FileIndex>>],
) -> (Vec<FileRef>, PruneStats) {
    let mut stats = PruneStats::default();
    let mut out = Vec::with_capacity(files.len());
    let mut first_dropped: Option<(FileRef, usize)> = None;
    for (mut f, index) in files.into_iter().zip(indexes) {
        let Some(index) = index.as_ref().filter(|i| i.signal == q.signal) else {
            out.push(f);
            continue;
        };
        stats.indexed += 1;
        let keep = index.matching(q);
        if keep.is_empty() {
            stats.files_skipped += 1;
            if first_dropped.is_none() {
                first_dropped = Some((f, index.row_groups.len()));
            }
            continue;
        }
        if keep.len() < index.row_groups.len() {
            stats.row_groups_skipped += index.row_groups.len() - keep.len();
            f.row_groups = Some(keep);
            f.row_group_count = Some(index.row_groups.len());
        }
        out.push(f);
    }
    if out.is_empty()
        && let Some((mut f, count)) = first_dropped
    {
        f.row_groups = Some(Vec::new());
        f.row_group_count = Some(count);
        out.push(f);
    }
    (out, stats)
}

/// Indexes already read, kept in memory between queries (files and their indexes never change).
/// Only found indexes are kept: a missing one may be built later.
#[derive(Default)]
pub struct IndexCache {
    kept: std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<FileIndex>>>,
}

/// Indexes a cache holds at most (each is a few KB); when full it starts again empty.
const CACHE_MAX: usize = 200_000;
/// Index reads in flight at once.
const LOAD_PARALLEL: usize = 256;

impl IndexCache {
    fn get(&self, path: &str) -> Option<std::sync::Arc<FileIndex>> {
        self.kept.lock().ok()?.get(path).cloned()
    }

    fn put(&self, path: &str, index: &std::sync::Arc<FileIndex>) {
        if let Ok(mut kept) = self.kept.lock() {
            if kept.len() >= CACHE_MAX {
                kept.clear();
            }
            kept.insert(path.to_owned(), std::sync::Arc::clone(index));
        }
    }
}

/// The indexes of `files`, in order: from the cache, else from a store (`prefix` as in `key`). A
/// missing or unreadable index is None (that file is read whole).
pub async fn load(
    store: &dyn object_store::ObjectStore,
    prefix: &str,
    files: &[FileRef],
    cache: &IndexCache,
) -> Vec<Option<std::sync::Arc<FileIndex>>> {
    use futures::StreamExt;
    use object_store::ObjectStoreExt;
    // Owned paths: the futures then borrow nothing of the caller's per item (they must be Send).
    let paths: Vec<String> = files.iter().map(|f| f.file_path.clone()).collect();
    futures::stream::iter(paths.into_iter().map(|file| async move {
        if let Some(hit) = cache.get(&file) {
            return Some(hit);
        }
        let path = object_store::path::Path::from(key(prefix, &file));
        let bytes = store.get(&path).await.ok()?.bytes().await.ok()?;
        let index = std::sync::Arc::new(decode(&bytes)?);
        cache.put(&file, &index);
        Some(index)
    }))
    .buffered(LOAD_PARALLEL)
    .collect()
    .await
}
