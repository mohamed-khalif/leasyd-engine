//! The per-file result cache (Oodle's design): compacted files never change, so a file's answer to a
//! query is worth keeping. A worker looks up each of its files' answers at once, works out only the
//! missing ones (each file on its own), stores those, and combines everything into one answer.
//!
//! The key is a hash of everything the answer depends on: the tenant, the file (path, size, byte
//! range), the exact SQL run on it, and `VERSION`. A file wholly inside the query's time range runs
//! without the time condition (`compile_inside_range`), so a moving window (a dashboard refreshing
//! every minute) gets the same keys for all its older files and reuses their answers.
//!
//! Only compacted Parquet (`kind` "parquet") is cached; fast-lane files are replaced within the hour.

use std::future::Future;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::compute::{SortOptions, concat_batches, sort_to_indices, take_record_batch};
use chrono::DateTime;
use futures::StreamExt;
use futures::future::join_all;
use leasyd_query::{Compiled, FileRef, Kind, QueryError, compile, compile_inside_range};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use sha2::{Digest, Sha256};

use crate::{Output, Part, Reply, Request, Stores, Task};

/// Changes whenever a cached answer could mean something else (bump it with any change to how
/// queries compile or answers are encoded): old entries then simply stop matching.
pub const VERSION: &str = "2";
/// Files a worker works out at the same time.
const PARALLEL: usize = 16;

/// Somewhere to keep answers.
pub trait Cache: Sync {
    /// A kept answer, if any (a failed read is a miss).
    fn get(&self, key: &str) -> impl Future<Output = Option<Reply>> + Send;
    /// Keeps an answer (best effort: a failed write is ignored).
    fn put(&self, key: &str, reply: &Reply) -> impl Future<Output = ()> + Send;
}

/// Answers kept as objects (`<prefix>/<key>.json`) in a store; on AWS, a bucket whose lifecycle rule
/// deletes them after some days.
pub struct StoreCache {
    /// The store.
    pub store: Arc<dyn ObjectStore>,
    /// Key prefix, e.g. `_engine/cache`.
    pub prefix: String,
}

impl StoreCache {
    fn path(&self, key: &str) -> Path {
        Path::from(format!("{}/{key}.json", self.prefix))
    }
}

impl Cache for StoreCache {
    async fn get(&self, key: &str) -> Option<Reply> {
        let bytes = self.store.get(&self.path(key)).await.ok()?.bytes().await.ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    async fn put(&self, key: &str, reply: &Reply) {
        if let Ok(body) = serde_json::to_vec(reply) {
            let _ = self.store.put(&self.path(key), PutPayload::from(body)).await;
        }
    }
}

/// Whether all of a file's rows fall inside the query's time range.
fn within(file: &FileRef, start: &str, end: &str) -> bool {
    let time = |text: &str| DateTime::parse_from_rfc3339(text).ok();
    match (time(&file.min_ts), time(&file.max_ts), time(start), time(end)) {
        (Some(first), Some(last), Some(from), Some(to)) => from <= first && last <= to,
        _ => false,
    }
}

fn key(tenant: &str, f: &FileRef, c: &Compiled) -> String {
    let mut h = Sha256::new();
    for part in [
        VERSION,
        tenant,
        &f.file_path,
        &f.size_bytes.to_string(),
        &format!("{:?}", f.range),
        &format!("{:?}/{:?}", f.row_groups, f.row_group_count),
        &c.sql,
        &c.cap.to_string(),
    ] {
        h.update(part.as_bytes());
        h.update([0]);
    }
    for (i, sql) in &c.histograms {
        h.update(i.to_string().as_bytes());
        h.update(sql.as_bytes());
        h.update([0]);
    }
    let hex = h.finalize().iter().fold(String::with_capacity(64), |mut out, b| {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
        out
    });
    format!("{tenant}/{hex}")
}

fn part(f: &FileRef) -> Part {
    Part {
        path: f.file_path.clone(),
        size: f.size_bytes,
        range: f.range,
        row_groups: f.row_groups.clone().zip(f.row_group_count),
    }
}

/// How the cache did on one request.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheStats {
    /// Files answered from the cache.
    pub hits: usize,
    /// Files worked out (and then kept).
    pub misses: usize,
}

/// Handles a worker request using the cache for its compacted Parquet files.
pub async fn handle_cached<C: Cache>(
    req: &Request,
    stores: &Stores,
    cache: &C,
) -> Result<(Output, CacheStats), QueryError> {
    let signal = leasyd_schema::Signal::from_name(&req.query.signal)
        .ok_or_else(|| QueryError::Bad(format!("unknown signal {:?}", req.query.signal)))?;
    let (full, inside) = (compile(&req.query)?, compile_inside_range(&req.query)?);
    let parquet = |f: &&FileRef| {
        std::path::Path::new(&f.file_path)
            .extension()
            .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
    };
    // Counters need each series' points together, and their edges per worker: one run over all
    // the files, not cached per file.
    if full.contiguous() {
        let task = Task {
            signal,
            files: req.files.iter().filter(parquet).map(part).collect(),
            compiled: full,
        };
        return Ok((crate::run(&task, stores).await?, CacheStats::default()));
    }
    let (cacheable, other): (Vec<&FileRef>, Vec<&FileRef>) = req
        .files
        .iter()
        .filter(parquet)
        .partition(|f| f.kind == "parquet");

    // Each cacheable file: its SQL and key; then every lookup at once.
    let jobs: Vec<(&FileRef, &Compiled, String)> = cacheable
        .iter()
        .map(|f| {
            let c = if within(f, &req.query.start, &req.query.end) {
                &inside
            } else {
                &full
            };
            (*f, c, key(&req.tenant, f, c))
        })
        .collect();
    let found = join_all(jobs.iter().map(|(_, _, k)| cache.get(k))).await;

    let mut outputs: Vec<Output> = Vec::new();
    let mut stats = CacheStats::default();
    let mut missing: Vec<(&FileRef, &Compiled, &String)> = Vec::new();
    for ((f, c, k), hit) in jobs.iter().zip(found) {
        match hit.map(|r| r.to_output()) {
            Some(Ok(out)) => {
                stats.hits += 1;
                outputs.push(out);
            }
            _ => missing.push((f, c, k)),
        }
    }
    // The missing files, each on its own (so each answer can be kept), several at a time.
    let tasks: Vec<Task> = missing
        .iter()
        .map(|(f, c, _)| Task {
            signal,
            files: vec![part(f)],
            compiled: (*c).clone(),
        })
        .collect();
    let worked: Vec<Result<Output, QueryError>> = futures::stream::iter(
        tasks
            .into_iter()
            .map(|task| async move { crate::run(&task, stores).await }),
    )
    .buffered(PARALLEL)
    .collect()
    .await;
    let mut keep = Vec::new();
    for ((_, _, k), out) in missing.iter().zip(worked) {
        let out = out?;
        stats.misses += 1;
        keep.push((*k, out.to_reply()?));
        outputs.push(out);
    }
    join_all(keep.iter().map(|(k, r)| cache.put(k, r))).await;

    // Files not cached (fast lane): one run over all of them.
    if !other.is_empty() {
        let task = Task {
            signal,
            files: other.iter().map(|f| part(f)).collect(),
            compiled: full.clone(),
        };
        outputs.push(crate::run(&task, stores).await?);
    }
    Ok((combine(outputs, &full)?, stats))
}

/// One answer from several: rows and histograms together; a search keeps its newest `limit` rows.
fn combine(outputs: Vec<Output>, c: &Compiled) -> Result<Output, QueryError> {
    let err = |e: arrow::error::ArrowError| QueryError::Engine(e.to_string());
    let Some(first) = outputs.iter().find(|o| !o.schema.fields().is_empty()) else {
        return Ok(outputs.into_iter().next().unwrap_or_else(crate::empty_output));
    };
    let schema = Arc::clone(&first.schema);
    let truncated = outputs.iter().any(|o| o.truncated);
    let mut main: Vec<RecordBatch> = Vec::new();
    let mut histograms: Vec<(usize, arrow::datatypes::SchemaRef, Vec<RecordBatch>)> = Vec::new();
    for o in outputs {
        if o.schema.fields().is_empty() {
            continue;
        }
        main.extend(o.main);
        for (i, s, b) in o.histograms {
            match histograms.iter_mut().find(|h| h.0 == i) {
                Some(h) => h.2.extend(b),
                None => histograms.push((i, s, b)),
            }
        }
    }
    if let Kind::Search { limit } = c.kind {
        let all = concat_batches(&schema, &main).map_err(err)?;
        if let Ok(ts) = all.schema().index_of("ts") {
            let opts = SortOptions {
                descending: true,
                nulls_first: false,
            };
            let idx = sort_to_indices(all.column(ts).as_ref(), Some(opts), Some(limit)).map_err(err)?;
            main = vec![take_record_batch(&all, &idx).map_err(err)?];
        } else {
            main = vec![all.slice(0, limit.min(all.num_rows()))];
        }
    }
    Ok(Output {
        schema,
        main,
        histograms,
        truncated,
        edges: None,
    })
}
