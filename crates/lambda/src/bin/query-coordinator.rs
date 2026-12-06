//! The query coordinator Lambda (`obs-query`), with the current one's event formats:
//!
//! - `{"answer_job": {...}}`: a job from the HTTP API (`leasyd_service::jobs::answer_job`) -> its
//!   HTTP answer (stored for the API when it finishes near or past its deadline);
//! - direct calls from other functions (alerts, the AI SRE, the investigator): a JSON query with its
//!   `tenant`, `{"tenant", "promql", "time" | "start", "end", "step"}` or
//!   `{"tenant", "sql", "start", "end", "services"}` -> the answer, or `{"error"}` (with
//!   `"retryable": true` when the engine is unavailable); `"bill": true` checks and charges the
//!   tenant's daily search allowance as the API does;
//! - `{"warm": ...}` from the warm-up schedule.
//!
//! Files come from the index lookup function (`LOOKUP_FUNCTION`); each file's own index leaves out
//! files and row groups that can't match; workers run as `WORKER_FUNCTION` invocations.

use std::time::Instant;

use aws_sdk_lambda::primitives::Blob;
use lambda_runtime::{Error, LambdaEvent, service_fn};
use leasyd_coordinator::answer;
use leasyd_index::IndexCache;
use leasyd_lambda::jobstore::S3Jobs;
use leasyd_lambda::tenants::DynamoTenants;
use leasyd_lambda::{LambdaWorkers, env, index_prefix, results_store, valid_tenant};
use leasyd_query::plan::TARGET_BYTES_PER_WORKER;
use leasyd_query::{FileRef, Query, QueryError};
use leasyd_service::jobs::{self, EngineError, Job};
use leasyd_service::limits::{Limits, UNAVAILABLE};
use leasyd_service::retention::kept_from;
use leasyd_service::{Clock, system_clock};
use leasyd_worker::sql::SqlRequest;
use serde::Deserialize;
use serde_json::{Value, json};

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
    limits: Limits<DynamoTenants>,
    jobs: S3Jobs,
    retention_days: i64,
    clock: Clock,
}

fn engine_error(e: impl std::fmt::Display) -> QueryError {
    QueryError::Engine(e.to_string())
}

async fn lookup_files(ctx: &Ctx, body: &Value) -> Result<Vec<FileRef>, QueryError> {
    let out = ctx
        .workers
        .client
        .invoke()
        .function_name(&ctx.lookup)
        .payload(Blob::new(serde_json::to_vec(&body).map_err(engine_error)?))
        .send()
        .await
        .map_err(|e| engine_error(format!("{e:?}")))?;
    let bytes = out.payload().map(Blob::as_ref).unwrap_or_default();
    if let Some(err) = out.function_error() {
        // The lookup refuses a bad tenant or time range with an error of its own.
        return Err(QueryError::Bad(format!(
            "the index lookup failed ({err}): {}",
            String::from_utf8_lossy(bytes)
        )));
    }
    Ok(serde_json::from_slice::<Lookup>(bytes)
        .map_err(engine_error)?
        .files)
}

/// One JSON query: its files from the lookup, narrowed by their indexes, answered by the workers
/// -> the answer with its `stats`. The workers used count as the tenant's search units.
async fn answer_json(
    ctx: &Ctx,
    tenant: &str,
    query: &Query,
    max_workers: Option<usize>,
) -> Result<Value, QueryError> {
    let t0 = Instant::now();
    leasyd_query::compile(query)?;
    let body = json!({"tenant": tenant, "start": query.start, "end": query.end, "signal": query.signal,
                      "services": query.services, "match": query.id_match});
    let found = lookup_files(ctx, &body).await?;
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
    ctx.limits
        .used_units(tenant, i64::try_from(workers).unwrap_or(i64::MAX));
    let answer = answer(tenant, query, &files, max, ctx.target_bytes, &ctx.workers).await?;
    let (hits, misses) = (answer.cache_hits, answer.cache_misses);
    let mut out = serde_json::to_value(answer).map_err(engine_error)?;
    out["stats"] = json!({
        "files": files.len(), "bytes": files.iter().map(FileRef::bytes).sum::<u64>(), "workers": workers.max(1),
        "files_found": found.len(), "bytes_found": found.iter().map(|f| f.size_bytes).sum::<u64>(),
        "files_indexed": pruned.indexed, "files_skipped": pruned.files_skipped,
        "row_groups_skipped": pruned.row_groups_skipped, "index_ms": t_index.as_millis(),
        "lookup_ms": t_lookup.as_millis(), "query_ms": t1.elapsed().as_millis(),
        "total_ms": t0.elapsed().as_millis(), "engine": "rust-datafusion",
        "cache_hits": hits, "cache_misses": misses,
    });
    Ok(out)
}

/// Read-only SQL over `[start, end)`: each table's files from the lookup (only `services`' when
/// given), one worker -> `{columns, rows, truncated, stats}`.
async fn answer_sql(
    ctx: &Ctx,
    tenant: &str,
    sql: &str,
    start: &str,
    end: &str,
    services: Option<&Value>,
) -> Result<Value, QueryError> {
    let t0 = Instant::now();
    let tables = leasyd_worker::sql::check(sql)?;
    let services: Option<Vec<String>> = services
        .and_then(Value::as_array)
        .map(|s| s.iter().filter_map(|x| x.as_str().map(str::to_owned)).collect())
        .filter(|s: &Vec<String>| !s.is_empty() && s.len() <= 50);
    let mut files = std::collections::BTreeMap::new();
    for t in tables {
        let body = json!({"tenant": tenant, "start": start, "end": end, "signal": t.path_name, "services": services});
        files.insert(t.name.to_owned(), lookup_files(ctx, &body).await?);
    }
    let count: usize = files.values().map(Vec::len).sum();
    let bytes: u64 = files.values().flatten().map(|f: &FileRef| f.size_bytes).sum();
    if count > 0 {
        let units = bytes.div_ceil(ctx.target_bytes.max(1)).max(1);
        ctx.limits
            .used_units(tenant, i64::try_from(units).unwrap_or(i64::MAX));
    }
    let req = SqlRequest {
        tenant: tenant.to_owned(),
        sql: sql.to_owned(),
        start: start.to_owned(),
        end: end.to_owned(),
        tables: files,
    };
    let answer = leasyd_coordinator::answer_sql(req, &ctx.workers).await?;
    let mut out = serde_json::to_value(answer).map_err(engine_error)?;
    out["stats"] = json!({"files": count, "bytes": bytes, "total_ms": t0.elapsed().as_millis(), "engine": "rust-datafusion"});
    Ok(out)
}

/// `PromQL`'s engine queries, answered as JSON queries of one tenant.
struct PromEngine<'a> {
    ctx: &'a Ctx,
    tenant: String,
}

impl leasyd_promql::Engine for PromEngine<'_> {
    async fn run(&self, q: Value) -> Result<Value, QueryError> {
        let q: Query = serde_json::from_value(q).map_err(|e| QueryError::Bad(e.to_string()))?;
        answer_json(self.ctx, &self.tenant, &q, None).await
    }
}

/// Lambda refusing to run more (throttled, out of capacity): retry later.
fn unavailable_text(e: &str) -> bool {
    [
        "TooManyRequests",
        "Throttl",
        "ResourceNotReady",
        "EC2ThrottledException",
    ]
    .iter()
    .any(|k| e.contains(k))
}

const BUSY: &str = "the query engine is busy right now; try again in a minute";

fn to_engine_error(e: QueryError) -> EngineError {
    match e {
        QueryError::Bad(msg) => EngineError::Bad(msg),
        QueryError::Engine(msg) if unavailable_text(&msg) => EngineError::Unavailable(BUSY.into()),
        QueryError::Engine(msg) => EngineError::Failed(msg),
    }
}

/// The engine as the jobs see it.
struct JobEngine<'a>(&'a Ctx);

impl jobs::Engine for JobEngine<'_> {
    async fn json(&self, tenant: &str, q: Value) -> Result<Value, EngineError> {
        let q: Query = serde_json::from_value(q).map_err(|e| EngineError::Bad(format!("bad query: {e}")))?;
        answer_json(self.0, tenant, &q, None)
            .await
            .map_err(to_engine_error)
    }

    async fn sql(
        &self,
        tenant: &str,
        sql: &str,
        start: &str,
        end: &str,
        services: Option<Value>,
    ) -> Result<Value, EngineError> {
        answer_sql(self.0, tenant, sql, start, end, services.as_ref())
            .await
            .map_err(to_engine_error)
    }

    async fn promql_range(
        &self,
        tenant: &str,
        text: &str,
        start: i64,
        end: i64,
        step: i64,
    ) -> Result<Value, EngineError> {
        let e = PromEngine {
            ctx: self.0,
            tenant: tenant.to_owned(),
        };
        leasyd_promql::query_range(&e, tenant, text, start, end, step)
            .await
            .map_err(to_engine_error)
    }

    async fn promql_instant(&self, tenant: &str, text: &str, at: i64) -> Result<Value, EngineError> {
        let e = PromEngine {
            ctx: self.0,
            tenant: tenant.to_owned(),
        };
        leasyd_promql::query_instant(&e, tenant, text, at)
            .await
            .map_err(to_engine_error)
    }
}

/// Keeps containers warm: `{"warm": {"coordinators": c, "workers": w}}` calls `c - 1` other
/// coordinators and `w` workers at once (each holds its call, so they land on separate
/// containers); `{"warm": n}` calls `n` workers; anything else holds this container a moment.
async fn warm(ctx: &Ctx, spec: &Value) -> Value {
    let t0 = Instant::now();
    let (coordinators, workers) = match spec {
        Value::Object(m) => (
            m.get("coordinators").and_then(Value::as_u64).unwrap_or(0),
            m.get("workers").and_then(Value::as_u64).unwrap_or(0),
        ),
        Value::Number(n) => (0, n.as_u64().unwrap_or(0)),
        _ => (0, 0),
    };
    let me = std::env::var("AWS_LAMBDA_FUNCTION_NAME").unwrap_or_default();
    let mut targets: Vec<&str> = Vec::new();
    for _ in 1..coordinators {
        targets.push(&me);
    }
    for _ in 0..workers.min(256) {
        targets.push(&ctx.workers.function);
    }
    let calls = targets.iter().map(|f| {
        ctx.workers
            .client
            .invoke()
            .function_name(*f)
            .payload(Blob::new(br#"{"warm": {}}"#.to_vec()))
            .send()
    });
    let (results, ()) = futures::join!(
        futures::future::join_all(calls),
        tokio::time::sleep(std::time::Duration::from_millis(500))
    );
    let held = results.iter().filter(|r| r.is_ok()).count();
    json!({"warm": true, "warmed": held + 1, "ms": t0.elapsed().as_millis()})
}

fn kept(ctx: &Ctx) -> i64 {
    kept_from((ctx.clock)(), ctx.retention_days)
}

fn iso(epoch: i64) -> String {
    chrono::DateTime::from_timestamp(epoch, 0)
        .map_or_else(String::new, |t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

/// A direct call (JSON, `PromQL` or SQL) -> the answer.
async fn direct(ctx: &Ctx, event: &Value, tenant: &str) -> Result<Value, QueryError> {
    if let Some(text) = event.get("promql").and_then(Value::as_str) {
        let e = PromEngine {
            ctx,
            tenant: tenant.to_owned(),
        };
        if event.get("start").is_some_and(|s| !s.is_null()) {
            let start = jobs::epoch_of(event.get("start"), "start").map_err(QueryError::Bad)?;
            let end = jobs::epoch_of(event.get("end"), "end").map_err(QueryError::Bad)?;
            #[allow(clippy::cast_possible_truncation, reason = "seconds")]
            let step = event
                .get("step")
                .and_then(|s| s.as_f64().or_else(|| s.as_str().and_then(|t| t.parse().ok())))
                .unwrap_or(60.0) as i64;
            return leasyd_promql::query_range(
                &e,
                tenant,
                text,
                start.max(kept(ctx)),
                end.max(kept(ctx)),
                step,
            )
            .await;
        }
        #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
        let now = (ctx.clock)() as i64;
        let at = match event.get("time").filter(|t| !t.is_null()) {
            Some(t) => jobs::epoch_of(Some(t), "time").map_err(QueryError::Bad)?,
            None => now,
        };
        return leasyd_promql::query_instant(&e, tenant, text, at).await;
    }
    if let Some(sql) = event.get("sql").and_then(Value::as_str) {
        let start = jobs::epoch_of(event.get("start"), "start")
            .map_err(QueryError::Bad)?
            .max(kept(ctx));
        let end = jobs::epoch_of(event.get("end"), "end")
            .map_err(QueryError::Bad)?
            .max(kept(ctx));
        return answer_sql(ctx, tenant, sql, &iso(start), &iso(end), event.get("services")).await;
    }
    // A JSON query: the event itself (the benchmark's {"tenant", "query", "max_workers"} too).
    let (query, max_workers) = match event.get("query") {
        Some(q) if q.is_object() => (q.clone(), event.get("max_workers").and_then(Value::as_u64)),
        _ => (event.clone(), event.get("workers").and_then(Value::as_u64)),
    };
    let query: Query =
        serde_json::from_value(query).map_err(|e| QueryError::Bad(format!("bad query: {e}")))?;
    answer_json(
        ctx,
        tenant,
        &query,
        max_workers.and_then(|n| usize::try_from(n).ok()),
    )
    .await
}

async fn handle_job(ctx: &Ctx, job: &Value) -> Result<Value, Error> {
    let job: Job = serde_json::from_value(job.clone())?;
    if !valid_tenant(&job.tenant) {
        return Err("bad tenant".into());
    }
    let now = || (ctx.clock)();
    let deps = jobs::Deps {
        engine: &JobEngine(ctx),
        store: &ctx.jobs,
        limits: &ctx.limits,
        now: &now,
        retention_days: ctx.retention_days,
    };
    let t0 = Instant::now();
    let out = jobs::answer_job(&job, &deps).await;
    let path = if job.query.get("promql").is_some() {
        "promql"
    } else if job.query.get("sql").is_some() {
        "sql"
    } else {
        "json"
    };
    println!(
        "{}",
        json!({"question": {"path": path, "tenant": job.tenant, "ms": t0.elapsed().as_millis(), "engine": "rust-datafusion"}})
    );
    out.map_err(Into::into)
}

async fn handle(ctx: &Ctx, event: LambdaEvent<Value>) -> Result<Value, Error> {
    let event = event.payload;
    if let Some(spec) = event.get("warm") {
        return Ok(warm(ctx, spec).await);
    }
    if let Some(job) = event.get("answer_job") {
        return handle_job(ctx, job).await;
    }
    let tenant = event
        .get("tenant")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    if !valid_tenant(&tenant) {
        return Ok(json!({"error": format!("invalid tenant id {tenant:?}")}));
    }
    let bill = event.get("bill").and_then(Value::as_bool).unwrap_or(false);
    if bill && let Some(refused) = ctx.limits.over_daily(&tenant).await {
        let retry = refused == UNAVAILABLE;
        return Ok(if retry {
            json!({"error": refused, "retryable": true})
        } else {
            json!({"error": refused})
        });
    }
    let out = direct(ctx, &event, &tenant).await;
    if bill {
        ctx.limits.charge_units(&tenant).await;
    } else {
        ctx.limits.forget_units(&tenant); // not this tenant's to pay for (alert evaluation)
    }
    match out {
        Ok(v) => Ok(v),
        Err(QueryError::Bad(msg)) => Ok(json!({"error": msg})),
        Err(QueryError::Engine(msg)) if unavailable_text(&msg) => {
            Ok(json!({"error": BUSY, "retryable": true}))
        }
        Err(e) => Err(e.into()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let config = aws_config::load_from_env().await;
    let results = results_store()?;
    let ctx = std::sync::Arc::new(Ctx {
        workers: LambdaWorkers {
            client: aws_sdk_lambda::Client::new(&config),
            function: env("WORKER_FUNCTION")?,
            results: (std::sync::Arc::clone(&results.0), results.1.clone()),
        },
        lookup: env("LOOKUP_FUNCTION")?,
        max_workers: env("MAX_WORKERS").ok().and_then(|v| v.parse().ok()).unwrap_or(64),
        target_bytes: env("BYTES_PER_WORKER")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(TARGET_BYTES_PER_WORKER),
        indexes: IndexCache::default(),
        limits: Limits::new(
            DynamoTenants {
                client: aws_sdk_dynamodb::Client::new(&config),
                table: env("TENANTS_TABLE").unwrap_or_else(|_| "obs-tenants".into()),
            },
            system_clock(),
        ),
        jobs: S3Jobs { store: results.0 },
        retention_days: env("RETENTION_DAYS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(30),
        clock: system_clock(),
    });
    lambda_runtime::run(service_fn(move |e| {
        let ctx = std::sync::Arc::clone(&ctx);
        async move { handle(&ctx, e).await }
    }))
    .await
}
