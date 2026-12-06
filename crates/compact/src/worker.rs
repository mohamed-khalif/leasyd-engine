//! The compaction Lambdas' logic (`handler.dispatcher`, `handler.worker`), with the same keys in S3 and
//! the same catalog items:
//!
//! - **dispatcher**: for each signal (one dispatcher at a time, by a lease), every closed raw hour
//!   (an hour ago plus `grace`) of every tenant: its raw files not in a plan yet are split into chunks
//!   (at most `max_input_files` files and `max_input_bytes`), each a plan
//!   (`<T>#_plan#<signal>#<D>#<H>`, sort key the hash of its keys), and a worker is started for every
//!   plan of the hour, new or left over;
//! - **worker** (one per plan, by a lease): 1. Parquet, summaries and ID digests to S3; 2. the hours
//!   and days it adds to marked dirty, its catalog entries, the services registry, the usage record;
//!   3. the plan committed; 4. the fast lane's entries for its raw files retired; 5. the raw files
//!   deleted; 6. the plan deleted. Same inputs give the same keys, so a crashed worker is run again.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use futures::TryStreamExt as _;
use leasyd_schema::Signal;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};
use serde_json::{Value, json};
use sha2::Digest as _;

use crate::catalog::{Attr, Catalog, Item, PutIf, n, s};
use crate::{Options, compact};

/// Settings (the current Lambdas' environment).
#[derive(Debug, Clone)]
pub struct Settings {
    /// The data bucket's name (`BUCKET`), for `file_path`.
    pub bucket: String,
    /// Signals the dispatcher plans (`COMPACT_SIGNALS`).
    pub signals: Vec<String>,
    /// Minutes after an hour ends before it is compacted (`GRACE_MINUTES`).
    pub grace_minutes: i64,
    /// Raw files per chunk (`MAX_INPUT_FILES`).
    pub max_input_files: usize,
    /// Raw bytes per chunk (`MAX_INPUT_BYTES`).
    pub max_input_bytes: u64,
    /// Rows per Parquet file (`MAX_ROWS_PER_FILE`).
    pub max_rows: usize,
    /// Attributes in the filters (`BLOOM_ATTRIBUTES`).
    pub bloom_attributes: Vec<String>,
    /// Filters up to this many bytes go in the catalog entry, bigger ones to S3.
    pub bloom_inline_max: usize,
    /// Write usage records (`USAGE_TABLE` set).
    pub usage: bool,
    /// Honour `crash_after` in worker events (`ALLOW_CRASH_INJECTION=true`; tests only).
    pub allow_crash: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            bucket: String::new(),
            signals: vec!["logs".into()],
            grace_minutes: 10,
            max_input_files: 2000,
            max_input_bytes: 200 * 1024 * 1024,
            max_rows: crate::DEFAULT_MAX_ROWS_PER_FILE,
            bloom_attributes: crate::bloom::DEFAULT_BLOOM_ATTRIBUTES
                .iter()
                .map(|a| (*a).to_owned())
                .collect(),
            bloom_inline_max: 1024,
            usage: true,
            allow_crash: false,
        }
    }
}

/// Seconds a worker's lease lasts (longer than its 15-minute timeout).
pub const WORKER_LEASE_S: i64 = 16 * 60;
/// Seconds the dispatcher's lease lasts (longer than its 5-minute timeout).
pub const DISPATCHER_LEASE_S: i64 = 6 * 60;

// ------------------------------------------------------------------ layout (layout.py)

/// `_incoming/tenant=<T>/<signal>/[dt=<D>/[hour=<H>/]]`.
#[must_use]
pub fn incoming_prefix(tenant: &str, signal: &str, dt: Option<&str>, hour: Option<&str>) -> String {
    let mut p = format!("_incoming/tenant={tenant}/{signal}/");
    if let Some(d) = dt {
        let _ = write!(p, "dt={d}/");
        if let Some(h) = hour {
            let _ = write!(p, "hour={h}/");
        }
    }
    p
}

/// `data/tenant=<T>/<signal>/`.
#[must_use]
pub fn data_prefix(tenant: &str, signal: &str) -> String {
    format!("data/tenant={tenant}/{signal}/")
}

fn plan_pk(tenant: &str, signal: &str, dt: &str, hour: &str) -> String {
    format!("{tenant}#_plan#{signal}#{dt}#{hour}")
}

fn raw_files_pk(tenant: &str, signal: &str, dt: &str, hour: &str) -> String {
    format!("{tenant}#_raw#{signal}#{dt}#{hour}")
}

fn ids_key(tenant: &str, signal: &str, dt: &str, hour: &str, group: u8, batch: &str) -> String {
    format!(
        "{}_ids/dt={dt}/hour={hour}/g={group:02}/{batch}.bin",
        data_prefix(tenant, signal)
    )
}

/// A valid tenant id: 3-40 of a-z, 0-9 and `-`, not starting or ending with `-`.
#[must_use]
pub fn tenant_ok(t: &str) -> bool {
    let b = t.as_bytes();
    (3..=40).contains(&b.len())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && b[0] != b'-'
        && b[b.len() - 1] != b'-'
}

/// The fields a signal's (or summary's) filters hold, as the catalog lists them.
#[must_use]
pub fn bloom_fields(signal: &str, attributes: &[String]) -> Vec<String> {
    let ids: &[&str] = match signal {
        "metrics" | "profiles" => return vec![],
        "traces" => &["trace_id", "session_id"],
        _ => &["trace_id"],
    };
    ids.iter()
        .map(|s| (*s).to_owned())
        .chain(attributes.iter().cloned())
        .collect()
}

fn signal_of(name: &str) -> Result<Signal, String> {
    match name {
        "logs" | "traces" | "metrics" | "profiles" => {
            Signal::from_name(name).ok_or_else(|| format!("no signal {name}"))
        }
        other => Err(format!("no compactor for signal {other:?}")),
    }
}

fn err<E: std::fmt::Display>(e: E) -> String {
    e.to_string()
}

fn iso_now(now: f64) -> String {
    #[allow(clippy::cast_possible_truncation, reason = "epoch microseconds")]
    let us = (now * 1e6) as i64;
    chrono::DateTime::from_timestamp_micros(us)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%S%.6f+00:00")
        .to_string()
}

// ------------------------------------------------------------------ leases

async fn acquire_lease(
    cat: &dyn Catalog,
    pk: &str,
    owner: &str,
    now: i64,
    seconds: i64,
) -> Result<bool, String> {
    let item = Item::from([
        ("pk".to_owned(), s(pk)),
        ("sk".to_owned(), s("lease")),
        ("owner".to_owned(), s(owner)),
        ("expires_at".to_owned(), n(now + seconds)),
    ]);
    cat.put(item, PutIf::AbsentOrExpired(now)).await
}

async fn release_lease(cat: &dyn Catalog, pk: &str, owner: &str) {
    let _ = cat.delete(pk, "lease", Some(owner)).await;
}

// ------------------------------------------------------------------ S3 helpers

async fn common_prefixes(store: &dyn ObjectStore, prefix: &str) -> Result<Vec<String>, String> {
    let l = store
        .list_with_delimiter(Some(&Path::from(prefix)))
        .await
        .map_err(err)?;
    let mut out: Vec<String> = l.common_prefixes.iter().map(|p| format!("{p}/")).collect();
    out.sort();
    Ok(out)
}

async fn list(store: &dyn ObjectStore, prefix: &str) -> Result<Vec<(String, u64)>, String> {
    let metas: Vec<_> = store
        .list(Some(&Path::from(prefix)))
        .try_collect()
        .await
        .map_err(err)?;
    let mut out: Vec<(String, u64)> = metas
        .into_iter()
        .map(|m| (m.location.to_string(), m.size))
        .collect();
    out.sort();
    Ok(out)
}

async fn put(store: &dyn ObjectStore, key: &str, body: Vec<u8>) -> Result<(), String> {
    store
        .put(&Path::from(key), PutPayload::from(body))
        .await
        .map(|_| ())
        .map_err(err)
}

async fn delete_keys(store: &dyn ObjectStore, keys: &[String]) -> Result<(), String> {
    for k in keys {
        match store.delete(&Path::from(k.as_str())).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(format!("delete failed: {e}")),
        }
    }
    Ok(())
}

// ------------------------------------------------------------------ dispatcher

/// (tenant, dt, hour, the hour's start in epoch seconds) of every raw hour of every tenant.
pub async fn incoming_partitions(
    store: &dyn ObjectStore,
    signal: &str,
) -> Result<Vec<(String, String, String, i64)>, String> {
    let mut out = Vec::new();
    for tp in common_prefixes(store, "_incoming/").await? {
        let tenant = tp
            .trim_end_matches('/')
            .rsplit("tenant=")
            .next()
            .unwrap_or_default()
            .to_owned();
        if !tenant_ok(&tenant) {
            println!("{}", json!({"skipped_prefix": tp}));
            continue;
        }
        for dp in common_prefixes(store, &incoming_prefix(&tenant, signal, None, None)).await? {
            let dt = dp
                .trim_end_matches('/')
                .rsplit("dt=")
                .next()
                .unwrap_or_default()
                .to_owned();
            for hp in common_prefixes(store, &dp).await? {
                let hour = hp
                    .trim_end_matches('/')
                    .rsplit("hour=")
                    .next()
                    .unwrap_or_default()
                    .to_owned();
                let Ok(start) =
                    chrono::NaiveDateTime::parse_from_str(&format!("{dt} {hour}:00:00"), "%Y-%m-%d %H:%M:%S")
                else {
                    continue;
                };
                out.push((tenant.clone(), dt.clone(), hour, start.and_utc().timestamp()));
            }
        }
    }
    Ok(out)
}

/// Plans the hour's raw files not in a plan yet -> every plan of the hour (new and left over).
pub async fn plan_hour(
    store: &dyn ObjectStore,
    cat: &dyn Catalog,
    cfg: &Settings,
    (tenant, signal, dt, hour): (&str, &str, &str, &str),
    now: f64,
) -> Result<Vec<String>, String> {
    let pk = plan_pk(tenant, signal, dt, hour);
    let existing = cat.query(&pk).await?;
    let planned: BTreeSet<String> = existing
        .iter()
        .flat_map(|it| match it.get("inputs") {
            Some(Attr::L(l)) => l.iter().filter_map(|a| a.s().map(str::to_owned)).collect(),
            _ => vec![],
        })
        .collect();
    let mut batches: Vec<String> = existing
        .iter()
        .filter_map(|it| it.get("sk").and_then(Attr::s).map(str::to_owned))
        .collect();
    let fresh: Vec<(String, u64)> = list(store, &incoming_prefix(tenant, signal, Some(dt), Some(hour)))
        .await?
        .into_iter()
        .filter(|(k, _)| !planned.contains(k))
        .collect();
    let mut chunks: Vec<Vec<(String, u64)>> = Vec::new();
    let mut size = 0;
    for o in fresh {
        let full = chunks.last().is_some_and(|c| {
            !c.is_empty() && (c.len() >= cfg.max_input_files || size + o.1 > cfg.max_input_bytes)
        });
        if chunks.is_empty() || full {
            chunks.push(Vec::new());
            size = 0;
        }
        size += o.1;
        if let Some(c) = chunks.last_mut() {
            c.push(o);
        }
    }
    for chunk in chunks {
        let keys: Vec<&str> = chunk.iter().map(|(k, _)| k.as_str()).collect();
        let batch = crate::pb_hex(&sha2::Sha256::digest(keys.join("\n").as_bytes())[..8]);
        let item = Item::from([
            ("pk".to_owned(), s(&pk)),
            ("sk".to_owned(), s(&batch)),
            ("status".to_owned(), s("planned")),
            ("inputs".to_owned(), Attr::L(keys.iter().map(|k| s(*k)).collect())),
            (
                "input_bytes".to_owned(),
                n(chunk.iter().map(|(_, sz)| sz).sum::<u64>()),
            ),
            ("planned_at".to_owned(), s(iso_now(now))),
        ]);
        cat.put(item, PutIf::Absent).await?; // an identical chunk may be planned already
        batches.push(batch);
    }
    Ok(batches)
}

/// The scheduled run: plans every closed hour and starts a worker per plan (`invoke`).
pub async fn dispatch(
    store: &dyn ObjectStore,
    cat: &dyn Catalog,
    cfg: &Settings,
    owner: &str,
    now: f64,
    invoke: &(dyn Fn(Value) -> futures::future::BoxFuture<'static, Result<(), String>> + Sync),
) -> Result<Value, String> {
    let mut planned = Vec::new();
    let mut invoked = Vec::new();
    let mut skipped = Vec::new();
    #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
    let now_s = now.floor() as i64;
    for signal in &cfg.signals {
        let lease = format!("_lease#dispatcher#{signal}");
        if !acquire_lease(cat, &lease, owner, now_s, DISPATCHER_LEASE_S).await? {
            skipped.push(signal.clone());
            continue;
        }
        let run = async {
            let partitions = incoming_partitions(store, signal).await?;
            let oldest = partitions.iter().map(|p| p.3).min();
            // The same metric as today (namespace obs, OldestIncomingAgeMinutes), as an embedded-metric log line.
            #[allow(clippy::cast_precision_loss, reason = "minutes")]
            let age = oldest.map_or(0.0, |o| (now - o as f64) / 60.0);
            println!(
                "{}",
                json!({"_aws": {"Timestamp": (now * 1000.0) as i64, "CloudWatchMetrics": [{"Namespace": "obs",
                    "Dimensions": [["signal"]], "Metrics": [{"Name": "OldestIncomingAgeMinutes", "Unit": "None"}]}]},
                    "signal": signal, "OldestIncomingAgeMinutes": age})
            );
            for (tenant, dt, hour, start) in partitions {
                if now_s < start + 3600 + cfg.grace_minutes * 60 {
                    continue;
                }
                for b in plan_hour(store, cat, cfg, (&tenant, signal, &dt, &hour), now).await? {
                    let payload =
                        json!({"tenant": tenant, "signal": signal, "dt": dt, "hour": hour, "batch_id": b});
                    invoke(payload).await?;
                    planned.push(b.clone());
                    invoked.push(b);
                }
            }
            Ok::<(), String>(())
        };
        let r = run.await;
        release_lease(cat, &lease, owner).await;
        r?;
    }
    let mut out = json!({"planned": planned, "invoked": invoked});
    if !skipped.is_empty() {
        out["skipped"] = json!(skipped);
    }
    println!("{out}");
    Ok(out)
}

// ------------------------------------------------------------------ worker

/// Compacts one plan (`{"tenant", "signal", "dt", "hour", "batch_id"}`).
pub async fn work(
    store: &dyn ObjectStore,
    cat: &dyn Catalog,
    cfg: &Settings,
    event: &Value,
    owner: &str,
    now: f64,
) -> Result<Value, String> {
    let tenant = event["tenant"].as_str().unwrap_or_default();
    if !tenant_ok(tenant) {
        return Err(format!("invalid tenant id {tenant:?}"));
    }
    let get = |k: &str| event[k].as_str().unwrap_or_default().to_owned();
    let (signal, dt, hour, batch) = (get("signal"), get("dt"), get("hour"), get("batch_id"));
    signal_of(&signal)?;
    let lease = format!("_lease#{tenant}#{signal}#{dt}#{hour}#{batch}");
    #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
    let now_s = now.floor() as i64;
    if !acquire_lease(cat, &lease, owner, now_s, WORKER_LEASE_S).await? {
        return Ok(done(
            &batch,
            json!({"skipped": "another worker holds this chunk"}),
        ));
    }
    let crash = event["crash_after"]
        .as_str()
        .filter(|_| cfg.allow_crash)
        .map(str::to_owned);
    let r = compact_chunk(
        store,
        cat,
        cfg,
        (tenant, &signal, &dt, &hour, &batch),
        now,
        crash.as_deref(),
    )
    .await;
    release_lease(cat, &lease, owner).await;
    r
}

fn done(batch: &str, mut fields: Value) -> Value {
    fields["batch_id"] = json!(batch);
    println!("{fields}");
    fields
}

/// One written file, named.
struct Named<'a> {
    table: &'a str,
    w: &'a crate::Written,
    key: String,
    bloom_key: Option<String>,
}

#[allow(clippy::too_many_lines, reason = "the worker's steps, in order")]
async fn compact_chunk(
    store: &dyn ObjectStore,
    cat: &dyn Catalog,
    cfg: &Settings,
    (tenant, signal, dt, hour, batch): (&str, &str, &str, &str, &str),
    now: f64,
    crash: Option<&str>,
) -> Result<Value, String> {
    let crash_at = |step: &str| -> Result<(), String> {
        if crash == Some(step) {
            Err(format!("injected crash after step '{step}'"))
        } else {
            Ok(())
        }
    };
    let ppk = plan_pk(tenant, signal, dt, hour);
    let Some(plan) = cat.get(&ppk, batch).await? else {
        return Ok(done(batch, json!({"skipped": "no such plan (already finished)"})));
    };
    let keys: Vec<String> = match plan.get("inputs") {
        Some(Attr::L(l)) => l.iter().filter_map(|a| a.s().map(str::to_owned)).collect(),
        _ => vec![],
    };
    let resumed = plan.get("status").and_then(Attr::s) == Some("committed");
    let mut outputs = Vec::new();
    if !resumed {
        // 1. Parquet, summaries, ID digests.
        let mut raws = Vec::with_capacity(keys.len());
        for k in &keys {
            let body = store
                .get(&Path::from(k.as_str()))
                .await
                .map_err(err)?
                .bytes()
                .await
                .map_err(err)?;
            raws.push(body.to_vec());
        }
        let opts = Options {
            max_rows: cfg.max_rows,
            bloom_attributes: cfg.bloom_attributes.clone(),
            ..Options::default()
        };
        let c = compact(signal_of(signal)?, &raws, batch, dt, hour, &opts)?;
        let prefix = data_prefix(tenant, signal);
        let mut named: Vec<Named> = c
            .written
            .iter()
            .map(|w| Named {
                table: signal,
                w,
                key: format!("{prefix}{}", w.relpath),
                bloom_key: (w.bloom.bits.len() > cfg.bloom_inline_max)
                    .then(|| format!("{prefix}_bloom/{}.bloom", w.relpath.trim_end_matches(".parquet"))),
            })
            .collect();
        let summaries: Vec<Named> = c
            .summaries
            .iter()
            .map(|x| Named {
                table: x.table,
                w: &x.written,
                key: format!("{}{}", data_prefix(tenant, x.table), x.written.relpath),
                bloom_key: None,
            })
            .collect();
        for f in &named {
            put(store, &f.key, f.w.bytes.clone()).await?;
        }
        for f in &named {
            if let Some(bk) = &f.bloom_key {
                put(store, bk, f.w.bloom.bits.clone()).await?;
            }
        }
        for f in &summaries {
            put(store, &f.key, f.w.bytes.clone()).await?;
        }
        for ((day, ev_hour), groups) in &c.digests {
            for (g, bytes) in groups {
                put(
                    store,
                    &ids_key(tenant, signal, day, ev_hour, *g, batch),
                    bytes.clone(),
                )
                .await?;
            }
        }
        crash_at("write")?;
        // 2. Catalog: the hours and days it adds to are dirty, then its entries.
        let fields = bloom_fields(signal, &cfg.bloom_attributes);
        let mut periods: BTreeSet<(String, String)> = BTreeSet::new();
        for (day, ev_hour) in c.digests.keys() {
            periods.insert((format!("{tenant}#_day#{signal}"), day.clone()));
            periods.insert((format!("{tenant}#_hour#{signal}"), format!("{day}T{ev_hour}")));
        }
        for (pk, sk) in periods {
            cat.add(
                &pk,
                &sk,
                vec![
                    ("dirty".into(), n(1)),
                    ("fieldsets".into(), Attr::SS(BTreeSet::from([fields.join(",")]))),
                ],
            )
            .await?;
        }
        let stamp = iso_now(now);
        named.extend(summaries);
        let items: Vec<Item> = named
            .iter()
            .map(|f| index_item(cfg, tenant, batch, f, &stamp, &ppk))
            .collect();
        cat.batch_put(items).await?;
        let tables: BTreeSet<&str> = named
            .iter()
            .filter(|f| f.table != signal)
            .map(|f| f.table)
            .collect();
        for t in tables {
            cat.add(
                &format!("{tenant}#_services#{t}"),
                "all",
                vec![("services".into(), Attr::SS(BTreeSet::from(["all".to_owned()])))],
            )
            .await?;
        }
        if !c.written.is_empty() {
            let services: BTreeSet<String> = c.written.iter().map(|w| w.service.clone()).collect();
            cat.add(
                &format!("{tenant}#_services#{signal}"),
                "all",
                vec![("services".into(), Attr::SS(services))],
            )
            .await?;
        }
        if cfg.usage {
            cat.put_usage(Item::from([
                ("tenant".to_owned(), s(tenant)),
                ("sk".to_owned(), s(format!("{dt}#{signal}#{batch}"))),
                ("dt".to_owned(), s(dt)),
                ("hour".to_owned(), s(hour)),
                ("signal".to_owned(), s(signal)),
                (
                    "records".to_owned(),
                    n(c.written.iter().map(|w| w.rows).sum::<usize>()),
                ),
                (
                    "raw_bytes".to_owned(),
                    n(plan.get("input_bytes").and_then(Attr::n).unwrap_or(0)),
                ),
                (
                    "stored_bytes".to_owned(),
                    n(c.written.iter().map(|w| w.bytes.len()).sum::<usize>()),
                ),
                ("files".to_owned(), n(c.written.len())),
                ("inputs".to_owned(), n(keys.len())),
                ("compacted_at".to_owned(), s(&stamp)),
            ]))
            .await?;
        }
        outputs = named
            .iter()
            .filter(|f| f.table == signal)
            .map(|f| json!({"key": f.key, "rows": f.w.rows, "size_bytes": f.w.bytes.len(), "min_ts": f.w.min_ts, "max_ts": f.w.max_ts}))
            .collect();
        crash_at("index")?;
        // 3. Commit.
        cat.set(&ppk, batch, "status", s("committed")).await?;
        crash_at("commit")?;
    }
    // 4. Retire the fast lane's entries for these raw files.
    retire_raw_entries(store, cat, &raw_files_pk(tenant, signal, dt, hour), keys.clone()).await?;
    crash_at("retire")?;
    // 5-6. Clean up.
    if crash == Some("partial_delete") {
        delete_keys(store, &keys[..keys.len() / 2]).await?;
        crash_at("partial_delete")?;
    }
    delete_keys(store, &keys).await?;
    cat.delete(&ppk, batch, None).await?;
    Ok(done(
        batch,
        json!({"tenant": tenant, "signal": signal, "dt": dt, "hour": hour, "inputs": keys.len(), "resumed": resumed, "outputs": outputs}),
    ))
}

fn index_item(cfg: &Settings, tenant: &str, batch: &str, f: &Named, now: &str, plan_pk: &str) -> Item {
    index_item_of(cfg, tenant, batch, f, now, plan_pk, None)
}

/// A fast-lane entry's raw file and the times it went through (delivered, received).
struct RawInfo<'a> {
    key: &'a str,
    timing: &'a [(&'a str, Option<String>)],
}

fn index_item_of(
    cfg: &Settings,
    tenant: &str,
    batch: &str,
    f: &Named,
    now: &str,
    plan_pk: &str,
    raw: Option<&RawInfo>,
) -> Item {
    let w = f.w;
    let b = &w.bloom;
    let mut item = Item::from([
        ("pk".to_owned(), s(format!("{tenant}#{}#{}", f.table, w.service))),
        ("sk".to_owned(), s(format!("{}#{batch}-{:03}", w.min_ts, w.part))),
        (
            "kind".to_owned(),
            s(if raw.is_some() { "raw" } else { "parquet" }),
        ),
        ("plan_pk".to_owned(), s(plan_pk)),
        ("min_ts".to_owned(), s(&w.min_ts)),
        ("max_ts".to_owned(), s(&w.max_ts)),
        (
            "file_path".to_owned(),
            s(format!("s3://{}/{}", cfg.bucket, f.key)),
        ),
        ("row_count".to_owned(), n(w.rows)),
        ("size_bytes".to_owned(), n(w.bytes.len())),
        ("storage_class".to_owned(), s("STANDARD")),
        ("bloom_m".to_owned(), n(b.m)),
        ("bloom_k".to_owned(), n(b.k)),
        ("bloom_n".to_owned(), n(b.n)),
        (
            "bloom_fields".to_owned(),
            Attr::L(
                bloom_fields(f.table, &cfg.bloom_attributes)
                    .into_iter()
                    .map(s)
                    .collect(),
            ),
        ),
    ]);
    if let Some(r) = raw {
        item.insert("raw_key".to_owned(), s(r.key));
        item.insert("indexed_at".to_owned(), s(now));
        for (k, v) in r.timing {
            if let Some(v) = v.as_ref().filter(|v| !v.is_empty()) {
                item.insert((*k).to_owned(), s(v));
            }
        }
    } else {
        item.insert("batch_id".to_owned(), s(batch));
        item.insert("compacted_at".to_owned(), s(now));
    }
    match &f.bloom_key {
        Some(k) => item.insert("bloom_s3_key".to_owned(), s(k)),
        None => item.insert("bloom".to_owned(), Attr::B(b.bits.clone())),
    };
    item
}

/// Deletes the fast lane's entries, their S3 objects and the raw-file records of these raw files.
fn retire_raw_entries<'a>(
    store: &'a dyn ObjectStore,
    cat: &'a dyn Catalog,
    pk: &'a str,
    keys: Vec<String>,
) -> futures::future::BoxFuture<'a, Result<(), String>> {
    Box::pin(async move {
        for part in keys.chunks(100) {
            let recs = cat
                .batch_get(part.iter().map(|k| (pk.to_owned(), k.clone())).collect())
                .await?;
            for rec in recs {
                let sk = rec.get("sk").and_then(Attr::s).unwrap_or_default().to_owned();
                let parts = rec.get("parts").and_then(Attr::n).unwrap_or(0);
                if parts > 0 {
                    retire_raw_entries(
                        store,
                        cat,
                        pk,
                        (1..=parts).map(|i| format!("{sk}#part{i}")).collect(),
                    )
                    .await?;
                }
                let entries: Vec<(String, String)> = match rec.get("entries") {
                    Some(Attr::L(l)) => l
                        .iter()
                        .filter_map(|e| match e {
                            Attr::M(m) => Some((
                                m.get("pk").and_then(Attr::s).unwrap_or_default().to_owned(),
                                m.get("sk").and_then(Attr::s).unwrap_or_default().to_owned(),
                            )),
                            _ => None,
                        })
                        .collect(),
                    _ => vec![],
                };
                cat.batch_delete(entries).await?;
                let objects = rec.get("objects").or_else(|| rec.get("blooms"));
                let objects: Vec<String> = match objects {
                    Some(Attr::L(l)) => l.iter().filter_map(|a| a.s().map(str::to_owned)).collect(),
                    _ => vec![],
                };
                delete_keys(store, &objects).await?;
                cat.delete(pk, &sk, None).await?;
            }
        }
        Ok(())
    })
}

// ------------------------------------------------------------------ shared with the sealer

/// Common prefixes under `prefix` (each ending in `/`), sorted.
pub async fn common_prefixes_pub(store: &dyn ObjectStore, prefix: &str) -> Result<Vec<String>, String> {
    common_prefixes(store, prefix).await
}

/// (key, size) of every object under `prefix`, sorted by key.
pub async fn list_pub(store: &dyn ObjectStore, prefix: &str) -> Result<Vec<(String, u64)>, String> {
    list(store, prefix).await
}

/// An object's bytes.
pub async fn get_pub(store: &dyn ObjectStore, key: &str) -> Result<Vec<u8>, String> {
    Ok(store
        .get(&Path::from(key))
        .await
        .map_err(err)?
        .bytes()
        .await
        .map_err(err)?
        .to_vec())
}

/// Puts an object.
pub async fn put_pub(store: &dyn ObjectStore, key: &str, body: Vec<u8>) -> Result<(), String> {
    put(store, key, body).await
}

/// Deletes objects (missing ones are fine).
pub async fn delete_keys_pub(store: &dyn ObjectStore, keys: &[String]) -> Result<(), String> {
    delete_keys(store, keys).await
}

/// Takes a lease -> false when someone holds it.
pub async fn acquire_lease_pub(
    cat: &dyn Catalog,
    pk: &str,
    owner: &str,
    now: i64,
    seconds: i64,
) -> Result<bool, String> {
    acquire_lease(cat, pk, owner, now, seconds).await
}

/// Gives a lease back.
pub async fn release_lease_pub(cat: &dyn Catalog, pk: &str, owner: &str) {
    release_lease(cat, pk, owner).await;
}

// ------------------------------------------------------------------ fast lane

/// Entries (and objects) per raw-file record item: a file with thousands of services needs more
/// than one 400 KB item.
pub const RAW_RECORD_PART: usize = 300;

/// `layout.parse_incoming_key`: (tenant, signal, dt, hour) of a raw file key.
#[must_use]
pub fn parse_incoming_key(key: &str) -> Option<(String, String, String, String)> {
    let rest = key.strip_prefix("_incoming/tenant=")?;
    let parts: Vec<&str> = rest.split('/').collect();
    let [tenant, signal, dt, hour, file] = parts.as_slice() else {
        return None;
    };
    let dt = dt.strip_prefix("dt=")?;
    let hour = hour.strip_prefix("hour=")?;
    let ok = tenant_ok(tenant)
        && !signal.is_empty()
        && signal.bytes().all(|c| c.is_ascii_lowercase())
        && dt.len() == 10
        && dt.bytes().enumerate().all(|(i, c)| {
            if i == 4 || i == 7 {
                c == b'-'
            } else {
                c.is_ascii_digit()
            }
        })
        && hour.len() == 2
        && hour.bytes().all(|c| c.is_ascii_digit())
        && !file.is_empty();
    ok.then(|| {
        (
            (*tenant).to_owned(),
            (*signal).to_owned(),
            dt.to_owned(),
            hour.to_owned(),
        )
    })
}

/// `urllib.parse.unquote_plus`.
#[must_use]
pub fn unquote_plus(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < b.len() => {
                match u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz"), 16) {
                    Ok(v) => {
                        out.push(v);
                        i += 2;
                    }
                    Err(_) => out.push(b'%'),
                }
            }
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The fast lane (`handler.recent_indexer`): a new raw file (an S3 "Object Created" event) compacted
/// on its own into fast-lane Parquet (`data/tenant=<T>/<signal>/_fast/`, one filter for the whole
/// file) and indexed as `kind=raw` entries, visible until its compaction plan commits. The raw-file
/// record (its entries and objects, for the worker to retire) is written before anything else, and
/// the same file always gives the same keys.
pub async fn fast_lane(
    store: &dyn ObjectStore,
    cat: &dyn Catalog,
    cfg: &Settings,
    event: &Value,
    now: f64,
) -> Result<Value, String> {
    let received_at = iso_now(now);
    let key = unquote_plus(event["detail"]["object"]["key"].as_str().unwrap_or_default());
    let Some((tenant, signal, dt, hour)) = parse_incoming_key(&key) else {
        return Ok(fast_done(json!({"skipped": format!("not a raw file: {key}")})));
    };
    let Ok(sig) = signal_of(&signal) else {
        return Ok(fast_done(
            json!({"skipped": format!("unknown signal {}: {key}", crate::json_repr(&signal))}),
        ));
    };
    let fid = format!(
        "fast-{}",
        &crate::pb_hex(&sha2::Sha256::digest(key.as_bytes()))[..16]
    );
    let raw = match store.get(&Path::from(key.as_str())).await {
        Ok(r) => r.bytes().await.map_err(err)?.to_vec(),
        Err(object_store::Error::NotFound { .. }) => {
            return Ok(fast_done(json!({"skipped": format!("already compacted: {key}")})));
        }
        Err(e) => return Err(err(e)),
    };
    let opts = Options {
        max_rows: cfg.max_rows,
        bloom_attributes: cfg.bloom_attributes.clone(),
        one_bloom: true,
        ..Options::default()
    };
    let c = compact(sig, &[raw], &fid, &dt, &hour, &opts)?;
    let prefix = format!("{}_fast/", data_prefix(&tenant, &signal));
    let named: Vec<Named> = c
        .written
        .iter()
        .map(|w| Named {
            table: &signal,
            w,
            key: format!("{prefix}{}", w.relpath),
            bloom_key: (w.bloom.bits.len() > cfg.bloom_inline_max)
                .then(|| format!("{prefix}_bloom/{fid}.bloom")),
        })
        .collect();
    let summaries: Vec<Named> = c
        .summaries
        .iter()
        .map(|x| Named {
            table: x.table,
            w: &x.written,
            key: format!("{}_fast/{}", data_prefix(&tenant, x.table), x.written.relpath),
            bloom_key: None,
        })
        .collect();
    let stamp = iso_now(now);
    let plan = plan_pk(&tenant, &signal, &dt, &hour);
    let delivered = event["time"].as_str().map(str::to_owned);
    let timing = [("delivered_at", delivered), ("received_at", Some(received_at))];
    let info = RawInfo {
        key: &key,
        timing: &timing,
    };
    let items: Vec<Item> = named
        .iter()
        .chain(&summaries)
        .map(|f| index_item_of(cfg, &tenant, &fid, f, &stamp, &plan, Some(&info)))
        .collect();
    // The raw-file record first, so compaction can always find and retire what follows.
    let entries: Vec<Attr> = items
        .iter()
        .map(|it| {
            let (pk, sk) = crate::catalog::key_of(it);
            Attr::M(Item::from([("pk".to_owned(), s(pk)), ("sk".to_owned(), s(sk))]))
        })
        .collect();
    let mut objects: Vec<String> = Vec::new();
    for f in named.iter().chain(&summaries) {
        for k in std::iter::once(&f.key).chain(f.bloom_key.as_ref()) {
            if !objects.contains(k) {
                objects.push(k.clone());
            }
        }
    }
    put_raw_record(
        cat,
        &raw_files_pk(&tenant, &signal, &dt, &hour),
        &key,
        &entries,
        &objects,
    )
    .await?;
    for f in named.iter().chain(&summaries) {
        put(store, &f.key, f.w.bytes.clone()).await?;
    }
    let mut blooms: Vec<&str> = Vec::new();
    for f in &named {
        if let Some(bk) = &f.bloom_key
            && !blooms.contains(&bk.as_str())
        {
            blooms.push(bk);
            put(store, bk, f.w.bloom.bits.clone()).await?;
        }
    }
    cat.batch_put(items.clone()).await?;
    let tables: BTreeSet<&str> = summaries.iter().map(|f| f.table).collect();
    for t in tables {
        cat.add(
            &format!("{tenant}#_services#{t}"),
            "all",
            vec![("services".into(), Attr::SS(BTreeSet::from(["all".to_owned()])))],
        )
        .await?;
    }
    if !items.is_empty() {
        let services: BTreeSet<String> = c.written.iter().map(|w| w.service.clone()).collect();
        cat.add(
            &format!("{tenant}#_services#{signal}"),
            "all",
            vec![("services".into(), Attr::SS(services))],
        )
        .await?;
    }
    Ok(fast_done(
        json!({"tenant": tenant, "key": key, "entries": items.len(), "rows": c.written.iter().map(|w| w.rows).sum::<usize>()}),
    ))
}

fn fast_done(mut fields: Value) -> Value {
    fields["batch_id"] = Value::Null;
    println!("{fields}");
    fields
}

/// The raw-file record: entries and objects in parts of `RAW_RECORD_PART`, the first in the record
/// itself (with `parts`: how many more), the rest in `<key>#part<i>` items, written last to first.
async fn put_raw_record(
    cat: &dyn Catalog,
    pk: &str,
    key: &str,
    entries: &[Attr],
    objects: &[String],
) -> Result<(), String> {
    let total = entries.len().max(objects.len());
    let mut chunks: Vec<(Vec<Attr>, Vec<Attr>)> = (0..total)
        .step_by(RAW_RECORD_PART)
        .map(|i| {
            (
                entries.iter().skip(i).take(RAW_RECORD_PART).cloned().collect(),
                objects.iter().skip(i).take(RAW_RECORD_PART).map(s).collect(),
            )
        })
        .collect();
    if chunks.is_empty() {
        chunks.push((Vec::new(), Vec::new()));
    }
    let count = chunks.len();
    for (i, (e, o)) in chunks.into_iter().enumerate().rev() {
        let sk = if i == 0 {
            key.to_owned()
        } else {
            format!("{key}#part{i}")
        };
        let mut item = Item::from([
            ("pk".to_owned(), s(pk)),
            ("sk".to_owned(), s(sk)),
            ("entries".to_owned(), Attr::L(e)),
            ("objects".to_owned(), Attr::L(o)),
        ]);
        if i == 0 && count > 1 {
            item.insert("parts".to_owned(), n(count - 1));
        }
        cat.put(item, PutIf::Always).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::MemCatalog;

    /// A raw file with 650 entries: the record holds 300 and says 2 more parts; parts 1 and 2 hold 300 and 50.
    #[tokio::test]
    async fn raw_record_in_parts() {
        let cat = MemCatalog::default();
        let entries: Vec<Attr> = (0..650)
            .map(|i| Attr::M(Item::from([("pk".to_owned(), s(format!("p{i}")))])))
            .collect();
        let objects: Vec<String> = (0..3).map(|i| format!("o{i}")).collect();
        put_raw_record(&cat, "pk", "k", &entries, &objects).await.unwrap();
        let items = cat.query("pk").await.unwrap();
        let summary: Vec<(String, usize, usize, Option<i128>)> = items
            .iter()
            .map(|it| {
                let len = |k: &str| match it.get(k) {
                    Some(Attr::L(l)) => l.len(),
                    _ => 0,
                };
                (
                    it["sk"].s().unwrap().to_owned(),
                    len("entries"),
                    len("objects"),
                    it.get("parts").and_then(Attr::n),
                )
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                ("k".into(), 300, 3, Some(2)),
                ("k#part1".into(), 300, 0, None),
                ("k#part2".into(), 50, 0, None)
            ]
        );
    }
}
