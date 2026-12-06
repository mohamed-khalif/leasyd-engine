//! Query jobs, as the current query service runs them. The API starts every query as a job (an id,
//! state `running` in `_results/jobs/<tenant>/<job>.json`) and waits for its answer up to
//! `SYNC_DEADLINE_S`; past that, or for `async` queries, it answers 202 and the coordinator, which
//! carries on, stores the answer there (kept a day) for `GET .../query/{job}`. `DELETE` leaves a
//! cancel marker next to it, which the coordinator watches.

use std::future::Future;

use serde_json::{Value, json};

use crate::http;
use crate::limits::{Limits, Table};
use crate::retention::kept_from;

/// How long the API waits for an answer before answering 202 (API Gateway gives up at 29 s).
pub const SYNC_DEADLINE_S: f64 = 20.0;
/// The coordinator stores an answer it finishes this close to the API's deadline, or later.
pub const STORE_MARGIN_S: f64 = 5.0;
/// A job started later than this after the API made it is not run (it couldn't finish in time).
pub const LATE_START_S: f64 = 60.0;
/// A job not done by then has failed (polls answer 504).
pub const JOB_TIMEOUT_S: f64 = 330.0;
/// Longest answer (Lambda's response limit is 6 MB).
pub const MAX_RESPONSE_BYTES: usize = 5_500_000;
/// A query running longer is stopped.
pub const QUERY_TIMEOUT_S: u64 = 240;
/// How often a job checks for its cancel marker.
pub const CANCEL_POLL_S: u64 = 5;
/// The JSON query fields the API takes.
pub const API_FIELDS: [&str; 12] = [
    "signal", "start", "end", "services", "where", "match", "group_by", "aggs", "search", "order", "limit",
    "collapse",
];

/// Whether a job id is one the API made (32 lowercase hex digits).
#[must_use]
pub fn valid_job(id: &str) -> bool {
    id.len() == 32 && id.chars().all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
}

/// 504: the query took too long.
#[must_use]
pub fn too_slow() -> Value {
    http::error(
        504,
        "the query took longer than 5 minutes; try a shorter time range or aggregate more",
        None,
    )
}

/// 410: the query was cancelled.
#[must_use]
pub fn cancelled() -> Value {
    http::error(410, "the query was cancelled", None)
}

/// 503 when the engine can't run queries right now.
#[must_use]
pub fn unavailable(msg: &str) -> Value {
    http::error(503, msg, Some(30))
}

/// The timeout message.
#[must_use]
pub fn timed_out_message() -> String {
    format!(
        "the query ran longer than {QUERY_TIMEOUT_S} s and was stopped; try a shorter time range or a simpler query"
    )
}

/// Where job states and cancel markers are kept.
pub trait JobStore: Sync {
    /// Writes a job's state.
    fn put(&self, tenant: &str, job: &str, state: &Value) -> impl Future<Output = Result<(), String>> + Send;
    /// A job's state (None: no such job).
    fn get(&self, tenant: &str, job: &str) -> impl Future<Output = Result<Option<Value>, String>> + Send;
    /// Leaves the job's cancel marker.
    fn cancel(&self, tenant: &str, job: &str) -> impl Future<Output = Result<(), String>> + Send;
    /// Whether the job's cancel marker is there.
    fn is_cancelled(&self, tenant: &str, job: &str) -> impl Future<Output = Result<bool, String>> + Send;
}

/// Why the engine didn't answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineError {
    /// A bad query (400, the message shown).
    Bad(String),
    /// It can't run queries right now (503, retry).
    Unavailable(String),
    /// It failed (500).
    Failed(String),
}

/// What answers queries for a tenant (the engine, through the coordinator).
pub trait Engine: Sync {
    /// A JSON query -> its answer with `stats`.
    fn json(&self, tenant: &str, q: Value) -> impl Future<Output = Result<Value, EngineError>> + Send;
    /// Read-only SQL over `[start, end)` (ISO times) -> `{columns, rows, truncated, stats}`.
    fn sql(
        &self,
        tenant: &str,
        sql: &str,
        start: &str,
        end: &str,
        services: Option<Value>,
    ) -> impl Future<Output = Result<Value, EngineError>> + Send;
    /// A `PromQL` range query (epoch seconds) -> the Prometheus API's answer.
    fn promql_range(
        &self,
        tenant: &str,
        text: &str,
        start: i64,
        end: i64,
        step: i64,
    ) -> impl Future<Output = Result<Value, EngineError>> + Send;
    /// A `PromQL` instant query -> the Prometheus API's answer.
    fn promql_instant(
        &self,
        tenant: &str,
        text: &str,
        at: i64,
    ) -> impl Future<Output = Result<Value, EngineError>> + Send;
}

/// ISO-8601 or epoch seconds -> epoch seconds.
///
/// # Errors
/// Missing, unreadable, or not a time before the year 10000.
pub fn epoch_of(v: Option<&Value>, name: &str) -> Result<i64, String> {
    let missing = || format!("{name} is required (ISO-8601 or epoch seconds)");
    #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
    let t = match v {
        Some(Value::Number(n)) => n.as_f64().map(|x| x as i64),
        Some(Value::String(s)) if !s.is_empty() => s.parse::<f64>().map(|x| x as i64).ok().or_else(|| {
            chrono::DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|t| t.timestamp())
                .or_else(|| {
                    chrono::NaiveDateTime::parse_from_str(s.trim_end_matches('Z'), "%Y-%m-%dT%H:%M:%S%.f")
                        .ok()
                        .map(|t| t.and_utc().timestamp())
                })
        }),
        _ => None,
    };
    t.filter(|t| (0..253_402_300_800).contains(t)).ok_or_else(missing)
}

fn iso(epoch: i64) -> String {
    chrono::DateTime::from_timestamp(epoch, 0)
        .map_or_else(String::new, |t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

fn sized(body: &Value, too_big: Value) -> Value {
    let text = body.to_string();
    if text.len() > MAX_RESPONSE_BYTES {
        return too_big;
    }
    http::answer_text(200, &text, None)
}

#[allow(
    clippy::unnecessary_wraps,
    clippy::needless_pass_by_value,
    reason = "a branch's whole answer, from a message built in place"
)]
fn bad(msg: String) -> Result<Value, EngineError> {
    Ok(http::error(400, &msg, None))
}

async fn answer_promql<E: Engine>(
    engine: &E,
    tenant: &str,
    q: &Value,
    text: &Value,
    kept: i64,
) -> Result<Value, EngineError> {
    let bad_data = |msg: String| {
        Ok(http::answer(
            400,
            &json!({"status": "error", "errorType": "bad_data", "error": msg}),
            None,
        ))
    };
    let Some(text) = text.as_str().filter(|t| !t.trim().is_empty()) else {
        return bad_data("promql must be a query".into());
    };
    let out = if q.get("time").is_some_and(|t| !t.is_null()) && q.get("start").is_none_or(Value::is_null) {
        match epoch_of(q.get("time"), "time") {
            Ok(at) => engine.promql_instant(tenant, text, at.max(kept)).await,
            Err(e) => return bad_data(e),
        }
    } else {
        let (start, end) = match (epoch_of(q.get("start"), "start"), epoch_of(q.get("end"), "end")) {
            (Ok(s), Ok(e)) => (s, e),
            (Err(e), _) | (_, Err(e)) => return bad_data(e),
        };
        #[allow(clippy::cast_possible_truncation, reason = "seconds")]
        let step = q
            .get("step")
            .and_then(|s| s.as_f64().or_else(|| s.as_str().and_then(|t| t.parse().ok())))
            .unwrap_or(60.0) as i64;
        engine
            .promql_range(tenant, text, start.max(kept), end.max(kept), step)
            .await
    };
    match out {
        Ok(v) => Ok(sized(
            &v,
            http::answer(
                413,
                &json!({"status": "error", "errorType": "too_large",
            "error": "result too large; aggregate or use a larger step"}),
                None,
            ),
        )),
        Err(EngineError::Bad(msg)) => bad_data(msg),
        Err(e) => Err(e),
    }
}

async fn answer_sql<E: Engine>(
    engine: &E,
    tenant: &str,
    q: &Value,
    sql: &Value,
    kept: i64,
) -> Result<Value, EngineError> {
    let (start, end) = match (epoch_of(q.get("start"), "start"), epoch_of(q.get("end"), "end")) {
        (Ok(s), Ok(e)) => (iso(s.max(kept)), iso(e.max(kept))),
        _ => return bad("start and end are required (ISO-8601 or epoch seconds)".into()),
    };
    return match engine
        .sql(
            tenant,
            sql.as_str().unwrap_or_default(),
            &start,
            &end,
            q.get("services").cloned(),
        )
        .await
    {
        Ok(v) if v.get("error").is_some() => bad(v["error"].as_str().unwrap_or("bad query").to_owned()),
        Ok(v) => Ok(sized(
            &v,
            http::error(413, "result too large; select fewer columns or add LIMIT", None),
        )),
        Err(EngineError::Bad(msg)) => bad(msg),
        Err(e) => Err(e),
    };
}

async fn answer_json<E: Engine>(
    engine: &E,
    tenant: &str,
    q: &Value,
    kept: i64,
) -> Result<Value, EngineError> {
    let mut query = serde_json::Map::new();
    for k in API_FIELDS {
        if let Some(v) = q.get(k) {
            query.insert(k.to_owned(), v.clone());
        }
    }
    if query
        .get("start")
        .is_none_or(|v| v.as_str().is_none_or(str::is_empty))
        || query
            .get("end")
            .is_none_or(|v| v.as_str().is_none_or(str::is_empty))
    {
        return bad("start and end are required (ISO-8601, e.g. 2026-09-28T00:00:00Z)".into());
    }
    let (start, end) = match (
        epoch_of(query.get("start"), "start"),
        epoch_of(query.get("end"), "end"),
    ) {
        (Ok(s), Ok(e)) => (s, e),
        (Err(e), _) | (_, Err(e)) => return bad(format!("bad query: {e}")),
    };
    if start < kept {
        query.insert("start".into(), json!(iso(kept)));
        if end < kept {
            query.insert("end".into(), json!(iso(kept))); // all before what is kept: an empty answer
        }
    }
    match engine.json(tenant, Value::Object(query)).await {
        Ok(v) => Ok(sized(
            &v,
            http::error(
                413,
                "result too large; ask for fewer rows (search.limit / limit)",
                None,
            ),
        )),
        Err(EngineError::Bad(msg)) => bad(msg),
        Err(e) => Err(e),
    }
}

/// A query (JSON, `PromQL` or SQL) for one tenant -> its HTTP answer; times before what is kept
/// (`retention_days`) are moved to it.
///
/// # Errors
/// The engine unavailable or failing (the caller answers 503 / 500).
pub async fn answer<E: Engine>(
    engine: &E,
    tenant: &str,
    q: &Value,
    now: f64,
    retention_days: i64,
) -> Result<Value, EngineError> {
    let kept = kept_from(now, retention_days);
    if let Some(text) = q.get("promql") {
        return answer_promql(engine, tenant, q, text, kept).await;
    }
    if let Some(sql) = q.get("sql") {
        return answer_sql(engine, tenant, q, sql, kept).await;
    }
    answer_json(engine, tenant, q, kept).await
}

/// A job's state as the API's `GET .../query/{job}` answers it.
pub async fn job_status<S: JobStore>(store: &S, tenant: &str, job: &str, now: f64) -> Value {
    if !valid_job(job) {
        return http::error(404, "no such query job", None);
    }
    let state = match store.get(tenant, job).await {
        Ok(Some(s)) => s,
        Ok(None) => return http::error(404, "no such query job (answers are kept a day)", None),
        Err(e) => return http::error(500, &e, None),
    };
    if state["status"] == "done" {
        return state["answer"].clone();
    }
    if store.is_cancelled(tenant, job).await.unwrap_or(false) {
        return cancelled();
    }
    let started = epoch_of(state.get("started"), "started").unwrap_or(0);
    #[allow(clippy::cast_precision_loss, reason = "epoch seconds")]
    if now - started as f64 > JOB_TIMEOUT_S {
        return too_slow();
    }
    http::answer(
        202,
        &json!({"job": job, "status": "running", "started": state["started"]}),
        None,
    )
}

/// `DELETE .../query/{job}` -> 202 cancelling, 409 if done, 404 if unknown.
pub async fn cancel_job<S: JobStore>(store: &S, tenant: &str, job: &str) -> Value {
    if !valid_job(job) {
        return http::error(404, "no such query job", None);
    }
    match store.get(tenant, job).await {
        Ok(Some(s)) if s["status"] == "done" => {
            http::answer(409, &json!({"job": job, "status": "done"}), None)
        }
        Ok(Some(_)) => match store.cancel(tenant, job).await {
            Ok(()) => http::answer(202, &json!({"job": job, "status": "cancelling"}), None),
            Err(e) => http::error(500, &e, None),
        },
        Ok(None) => http::error(404, "no such query job (answers are kept a day)", None),
        Err(e) => http::error(500, &e, None),
    }
}

/// A job from the API: id, tenant, query, when the API answers 202 (`store_after`), when it started.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct Job {
    /// The job id.
    pub id: String,
    /// The tenant.
    pub tenant: String,
    /// The query.
    pub query: Value,
    /// From then on the answer is stored (the API has answered 202 or is about to).
    #[serde(default)]
    pub store_after: f64,
    /// When the API started it.
    #[serde(default)]
    pub started: Option<f64>,
}

/// Everything a job needs.
pub struct Deps<'a, E: Engine, S: JobStore, T: Table> {
    /// The engine.
    pub engine: &'a E,
    /// Job states.
    pub store: &'a S,
    /// Limits (units charged, the slot given back).
    pub limits: &'a Limits<T>,
    /// Now (epoch seconds).
    pub now: &'a (dyn Fn() -> f64 + Sync),
    /// Days of data kept.
    pub retention_days: i64,
}

/// Runs one job from the API -> its HTTP answer; stores it when it finishes near or past the API's
/// deadline. The tenant's units are charged and its slot given back whatever happens.
///
/// # Errors
/// A malformed job, or the query failing (its 500 answer stored first when in time).
pub async fn answer_job<E: Engine, S: JobStore, T: Table>(
    job: &Job,
    d: &Deps<'_, E, S, T>,
) -> Result<Value, String> {
    if !valid_job(&job.id) {
        return Err("bad job id".into());
    }
    let now = || (d.now)();
    if job.started.is_some_and(|s| now() > s + LATE_START_S) {
        println!("{}", json!({"job_started_late": job.id, "tenant": job.tenant}));
        d.limits.give_back_slot(&job.tenant, &job.id).await;
        let out = too_slow();
        let _ = d
            .store
            .put(&job.tenant, &job.id, &json!({"status": "done", "answer": out}))
            .await;
        return Ok(out);
    }
    let in_time = || job.started.is_none_or(|s| now() < s + JOB_TIMEOUT_S);
    let run = answer(d.engine, &job.tenant, &job.query, now(), d.retention_days);
    // Cancel markers are watched once the API has handed out the job id.
    let watch = async {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(CANCEL_POLL_S)).await;
            if now() >= job.store_after && d.store.is_cancelled(&job.tenant, &job.id).await.unwrap_or(false) {
                return;
            }
        }
    };
    let result = tokio::select! {
        r = tokio::time::timeout(std::time::Duration::from_secs(QUERY_TIMEOUT_S), run) => match r {
            Ok(r) => r,
            Err(_) => Ok(http::error(400, &timed_out_message(), None)),
        },
        () = watch => Ok(cancelled()),
    };
    d.limits.charge_units(&job.tenant).await;
    d.limits.give_back_slot(&job.tenant, &job.id).await;
    let out = match result {
        Ok(out) => out,
        Err(EngineError::Unavailable(msg)) => unavailable(&msg),
        Err(EngineError::Bad(msg)) => http::error(400, &msg, None),
        Err(EngineError::Failed(msg)) => {
            if in_time() {
                let failed = http::error(500, "the query failed; try a shorter time range", None);
                let _ = d
                    .store
                    .put(&job.tenant, &job.id, &json!({"status": "done", "answer": failed}))
                    .await;
            }
            return Err(msg);
        }
    };
    if now() >= job.store_after && in_time() {
        let _ = d
            .store
            .put(&job.tenant, &job.id, &json!({"status": "done", "answer": out}))
            .await;
    }
    Ok(out)
}
