//! The query coordinator Lambda:
//!
//! ```json
//! {"tenant": "acme", "query": {...}, "max_workers": 64}
//! ```
//! or `{"tenant": "acme", "sql": "SELECT ...", "start": ..., "end": ...}` (read-only SQL),
//! or `{"tenant": "acme", "promql": "...", "time": ...}` / `"start", "end", "step"` (`PromQL`),
//! -> the answer (`columns`, `rows`) with `stats` (files, bytes, workers, and how long the lookup and
//! the workers took), or `{"error": ...}` for a bad query.
//!
//! Files come from the current engine's index lookup function (`LOOKUP_FUNCTION`, obs-index-lookup), so
//! both engines read exactly the same files. Then each file's own index (`leasyd_index`, written by
//! the indexer function into the results bucket) leaves out files and row groups that can't match.
//! Workers run as `WORKER_FUNCTION` invocations.

use std::time::Instant;

use aws_sdk_lambda::primitives::Blob;
use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_coordinator::answer;
use leasyd_index::IndexCache;
use leasyd_lambda::{LambdaWorkers, env, index_prefix, results_store, valid_tenant};
use leasyd_query::plan::TARGET_BYTES_PER_WORKER;
use leasyd_query::{FileRef, Query, QueryError};
use leasyd_worker::sql::SqlRequest;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Event {
    tenant: String,
    query: Query,
    #[serde(default)]
    max_workers: Option<usize>,
}

#[derive(Deserialize)]
struct Lookup {
    files: Vec<FileRef>,
}

struct Ctx {
    workers: LambdaWorkers,
    lookup: String,
    max_workers: usize,
    /// Bytes per worker (`BYTES_PER_WORKER`): fewer means more workers, each with less to read.
    target_bytes: u64,
    indexes: IndexCache,
}

async fn lookup(ctx: &Ctx, tenant: &str, q: &Query) -> Result<Vec<FileRef>, Error> {
    let body = json!({"tenant": tenant, "start": q.start, "end": q.end, "signal": q.signal,
                      "services": q.services, "match": q.id_match});
    lookup_files(ctx, &body).await
}

async fn lookup_files(ctx: &Ctx, body: &Value) -> Result<Vec<FileRef>, Error> {
    let out = ctx
        .workers
        .client
        .invoke()
        .function_name(&ctx.lookup)
        .payload(Blob::new(serde_json::to_vec(&body)?))
        .send()
        .await?;
    let bytes = out.payload().map(Blob::as_ref).unwrap_or_default();
    if let Some(err) = out.function_error() {
        return Err(format!(
            "the index lookup failed ({err}): {}",
            String::from_utf8_lossy(bytes)
        )
        .into());
    }
    Ok(serde_json::from_slice::<Lookup>(bytes)?.files)
}

/// Keeps containers warm (`{"warm": n}`, from a schedule): this one, and `n` workers at once (each
/// holds its call briefly, so the calls land on `n` separate containers).
async fn warm(ctx: &Ctx, n: usize) -> Value {
    let t0 = Instant::now();
    let n = n.min(ctx.max_workers);
    let calls = (0..n).map(|_| {
        ctx.workers
            .client
            .invoke()
            .function_name(&ctx.workers.function)
            .payload(Blob::new(br#"{"warm": true}"#.to_vec()))
            .send()
    });
    let ok = futures::future::join_all(calls)
        .await
        .iter()
        .filter(|r| r.is_ok())
        .count();
    json!({"warmed": ok, "ms": t0.elapsed().as_millis()})
}

#[derive(Deserialize)]
struct SqlEvent {
    tenant: String,
    sql: String,
    start: String,
    end: String,
}

/// `{"tenant", "sql", "start", "end"}`: each table the query reads, its files from the lookup; one
/// worker runs the query over them.
async fn handle_sql(ctx: &Ctx, event: SqlEvent) -> Result<Value, Error> {
    let t0 = Instant::now();
    if !valid_tenant(&event.tenant) {
        return Ok(json!({"error": "bad tenant"}));
    }
    let tables = match leasyd_worker::sql::check(&event.sql) {
        Ok(t) => t,
        Err(e) => return Ok(json!({"error": e.to_string()})),
    };
    let mut files = std::collections::BTreeMap::new();
    for t in tables {
        let body =
            json!({"tenant": event.tenant, "start": event.start, "end": event.end, "signal": t.path_name});
        files.insert(t.name.to_owned(), lookup_files(ctx, &body).await?);
    }
    let count: usize = files.values().map(Vec::len).sum();
    let bytes: u64 = files.values().flatten().map(|f: &FileRef| f.size_bytes).sum();
    let req = SqlRequest {
        tenant: event.tenant,
        sql: event.sql,
        start: event.start,
        end: event.end,
        tables: files,
    };
    match leasyd_coordinator::answer_sql(req, &ctx.workers).await {
        Ok(answer) => {
            let mut out = serde_json::to_value(answer)?;
            out["stats"] = json!({"files": count, "bytes": bytes, "total_ms": t0.elapsed().as_millis(),
                                  "engine": "rust-datafusion"});
            Ok(out)
        }
        Err(QueryError::Bad(msg)) => Ok(json!({"error": msg})),
        Err(e) => Err(e.into()),
    }
}

async fn handle(ctx: &Ctx, event: LambdaEvent<Value>) -> Result<Value, Error> {
    if let Some(n) = event.payload.get("warm") {
        return Ok(warm(ctx, usize::try_from(n.as_u64().unwrap_or(0)).unwrap_or(0)).await);
    }
    if event.payload.get("sql").is_some() {
        return handle_sql(ctx, serde_json::from_value(event.payload)?).await;
    }
    if event.payload.get("promql").is_some() {
        return handle_promql(ctx, serde_json::from_value(event.payload)?).await;
    }
    let Event {
        tenant,
        query,
        max_workers,
    } = serde_json::from_value(event.payload)?;
    if !valid_tenant(&tenant) {
        return Ok(json!({"error": "bad tenant"}));
    }
    match answer_json(ctx, &tenant, &query, max_workers).await {
        Ok(out) => Ok(out),
        Err(QueryError::Bad(msg)) => Ok(json!({"error": msg})),
        Err(e) => Err(e.into()),
    }
}

/// One JSON query: its files from the lookup, narrowed by their indexes, answered by the workers
/// -> the answer with its `stats`.
async fn answer_json(
    ctx: &Ctx,
    tenant: &str,
    query: &Query,
    max_workers: Option<usize>,
) -> Result<Value, QueryError> {
    let t0 = Instant::now();
    leasyd_query::compile(query)?;
    let found = lookup(ctx, tenant, query)
        .await
        .map_err(|e| QueryError::Engine(e.to_string()))?;
    let t_lookup = t0.elapsed();
    let t_index = Instant::now();
    let (files, pruned) = if leasyd_index::useful_for(query) {
        let indexes = leasyd_index::load(
            ctx.workers.results.0.as_ref(),
            &index_prefix(tenant),
            &found,
            &ctx.indexes,
        )
        .await;
        leasyd_index::prune(query, found.clone(), &indexes)
    } else {
        (found.clone(), leasyd_index::PruneStats::default())
    };
    let t_index = t_index.elapsed();
    let t1 = Instant::now();
    let max = max_workers.unwrap_or(ctx.max_workers).clamp(1, ctx.max_workers);
    let workers = leasyd_coordinator::plan(query, &files, max, ctx.target_bytes).map_or(0, |c| c.len());
    let answer = answer(tenant, query, &files, max, ctx.target_bytes, &ctx.workers).await?;
    let (hits, misses) = (answer.cache_hits, answer.cache_misses);
    let mut out = serde_json::to_value(answer).map_err(|e| QueryError::Engine(e.to_string()))?;
    out["stats"] = json!({
        "files": files.len(), "bytes": files.iter().map(FileRef::bytes).sum::<u64>(), "workers": workers,
        "files_found": found.len(), "bytes_found": found.iter().map(|f| f.size_bytes).sum::<u64>(),
        "files_indexed": pruned.indexed, "files_skipped": pruned.files_skipped,
        "row_groups_skipped": pruned.row_groups_skipped, "index_ms": t_index.as_millis(),
        "lookup_ms": t_lookup.as_millis(), "query_ms": t1.elapsed().as_millis(),
        "total_ms": t0.elapsed().as_millis(), "engine": "rust-datafusion",
        "cache_hits": hits, "cache_misses": misses,
    });
    Ok(out)
}

#[derive(Deserialize)]
struct PromqlEvent {
    tenant: String,
    promql: String,
    #[serde(default)]
    time: Option<f64>,
    #[serde(default)]
    start: Option<f64>,
    #[serde(default)]
    end: Option<f64>,
    #[serde(default)]
    step: Option<f64>,
}

/// `PromQL`'s engine queries, answered as JSON queries of the event's tenant.
struct LambdaEngine<'a> {
    ctx: &'a Ctx,
    tenant: String,
}

impl leasyd_promql::Engine for LambdaEngine<'_> {
    async fn run(&self, q: Value) -> Result<Value, QueryError> {
        let q: Query = serde_json::from_value(q).map_err(|e| QueryError::Bad(e.to_string()))?;
        answer_json(self.ctx, &self.tenant, &q, None).await
    }
}

/// `{"tenant", "promql", "time"}` (instant) or `{"tenant", "promql", "start", "end", "step"}` (range)
/// -> the Prometheus API's result.
#[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
async fn handle_promql(ctx: &Ctx, event: PromqlEvent) -> Result<Value, Error> {
    if !valid_tenant(&event.tenant) {
        return Ok(json!({"error": "bad tenant"}));
    }
    let engine = LambdaEngine {
        ctx,
        tenant: event.tenant.clone(),
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64());
    let out = match (event.start, event.end) {
        (Some(start), Some(end)) => {
            let step = event.step.unwrap_or(60.0) as i64;
            leasyd_promql::query_range(
                &engine,
                &event.tenant,
                &event.promql,
                start as i64,
                end as i64,
                step,
            )
            .await
        }
        _ => {
            leasyd_promql::query_instant(
                &engine,
                &event.tenant,
                &event.promql,
                event.time.unwrap_or(now) as i64,
            )
            .await
        }
    };
    match out {
        Ok(v) => Ok(v),
        Err(QueryError::Bad(msg)) => Ok(json!({"error": msg})),
        Err(e) => Err(e.into()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let config = aws_config::load_from_env().await;
    let ctx = std::sync::Arc::new(Ctx {
        workers: LambdaWorkers {
            client: aws_sdk_lambda::Client::new(&config),
            function: env("WORKER_FUNCTION")?,
            results: results_store()?,
        },
        lookup: env("LOOKUP_FUNCTION")?,
        max_workers: env("MAX_WORKERS").ok().and_then(|v| v.parse().ok()).unwrap_or(64),
        target_bytes: env("BYTES_PER_WORKER")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(TARGET_BYTES_PER_WORKER),
        indexes: IndexCache::default(),
    });
    lambda_runtime::run(service_fn(move |e| {
        let ctx = std::sync::Arc::clone(&ctx);
        async move { handle(&ctx, e).await }
    }))
    .await
}
