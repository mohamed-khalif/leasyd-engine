//! The day sealer (`handler.sealer`, run every 15 minutes): the filter of every closed day, and of
//! every closed hour of days not closed yet, built from the ID digests compaction wrote, when it is
//! missing or out of date; digests of days sealed long enough ago are deleted.
//!
//! Consistency, as today: a worker writes its digests, then adds to the `dirty` counter of each day
//! and hour, then writes its catalog entries. The sealer reads `dirty`, merges the digests, and
//! records `sealed = dirty` only if `dirty` is unchanged; lookups trust a filter while
//! `sealed == dirty`.

use std::collections::BTreeMap;

use object_store::ObjectStore;
use serde_json::{Value, json};

use crate::bloom::{GROUPS, build_group};
use crate::catalog::{Attr, Catalog, n, s};
use crate::worker::{data_prefix, tenant_ok};

/// When to seal and when to let digests go (`SEAL_AFTER_HOURS`, `SEAL_HOUR_AFTER_MINUTES`,
/// `KEEP_IDS_DAYS`).
#[derive(Debug, Clone)]
pub struct SealSettings {
    /// Hours after a day ends.
    pub seal_after_hours: i64,
    /// Minutes after an hour ends.
    pub seal_hour_after_minutes: i64,
    /// Days digests are kept for re-sealing.
    pub keep_ids_days: i64,
}

impl Default for SealSettings {
    fn default() -> Self {
        Self {
            seal_after_hours: 2,
            seal_hour_after_minutes: 20,
            keep_ids_days: 3,
        }
    }
}

/// Seconds a seal's lease lasts.
pub const SEAL_LEASE_S: i64 = 16 * 60;
const SIGNALS: [&str; 4] = ["logs", "traces", "metrics", "profiles"];

fn day_start(day: &str) -> Option<i64> {
    chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d")
        .ok()?
        .and_hms_opt(0, 0, 0)
        .map(|t| t.and_utc().timestamp())
}

fn iso_now(now: f64) -> String {
    #[allow(clippy::cast_possible_truncation, reason = "epoch microseconds")]
    let us = (now * 1e6) as i64;
    chrono::DateTime::from_timestamp_micros(us)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%S%.6f+00:00")
        .to_string()
}

fn ids_prefix(tenant: &str, signal: &str, day: &str) -> String {
    format!("{}_ids/dt={day}/", data_prefix(tenant, signal))
}

/// What to seal: a day, or an hour of a day.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Period {
    /// Tenant.
    pub tenant: String,
    /// Signal.
    pub signal: String,
    /// Day.
    pub day: String,
    /// Hour (an hour's filter), or None (the day's).
    pub hour: Option<String>,
}

impl Period {
    fn name(&self) -> String {
        format!(
            "{}/{}/{}{}",
            self.tenant,
            self.signal,
            self.day,
            self.hour.as_ref().map_or(String::new(), |h| format!("T{h}"))
        )
    }

    fn key(&self) -> (String, String) {
        match &self.hour {
            None => (format!("{}#_day#{}", self.tenant, self.signal), self.day.clone()),
            Some(h) => (
                format!("{}#_hour#{}", self.tenant, self.signal),
                format!("{}T{h}", self.day),
            ),
        }
    }
}

/// The scheduled run (or, with `only`, that one day or hour now). `out_of_time`: stop starting seals.
pub async fn seal_run(
    store: &dyn ObjectStore,
    cat: &dyn Catalog,
    cfg: &SealSettings,
    now: f64,
    owner: &str,
    only: Option<Period>,
    out_of_time: &(dyn Fn() -> bool + Sync),
) -> Result<Value, String> {
    #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
    let now_s = now.floor() as i64;
    let force = only.is_some();
    let todo = if let Some(p) = only {
        vec![p]
    } else {
        let mut todo = Vec::new();
        for (tenant, signal, day) in days_with_ids(store).await? {
            let Some(start) = day_start(&day) else { continue };
            if now_s >= start + 86_400 + cfg.seal_after_hours * 3600 {
                todo.push(Period {
                    tenant,
                    signal,
                    day,
                    hour: None,
                });
                continue;
            }
            for p in crate::worker::common_prefixes_pub(store, &ids_prefix(&tenant, &signal, &day)).await? {
                let Some(hour) = p
                    .trim_end_matches('/')
                    .rsplit_once("hour=")
                    .map(|(_, h)| h.to_owned())
                else {
                    continue;
                };
                let end = start + hour.parse::<i64>().unwrap_or(0) * 3600 + 3600;
                if now_s >= end + cfg.seal_hour_after_minutes * 60 {
                    todo.push(Period {
                        tenant: tenant.clone(),
                        signal: signal.clone(),
                        day: day.clone(),
                        hour: Some(hour),
                    });
                }
            }
        }
        todo
    };
    let (mut sealed, mut deleted, mut skipped, mut up_to_date) = (Vec::new(), Vec::new(), Vec::new(), 0);
    for p in todo {
        if out_of_time() {
            skipped.push(p.name());
            continue;
        }
        match seal(store, cat, cfg, &p, now, owner, force).await?.as_str() {
            "sealed" => sealed.push(p.name()),
            "ids_deleted" => deleted.push(p.name()),
            _ => up_to_date += 1,
        }
    }
    let out = json!({"sealed": sealed, "up_to_date": up_to_date, "ids_deleted": deleted, "skipped": skipped});
    println!("{out}");
    Ok(out)
}

/// (tenant, signal, day) of every day that still has digests.
async fn days_with_ids(store: &dyn ObjectStore) -> Result<Vec<(String, String, String)>, String> {
    let mut out = Vec::new();
    for tp in crate::worker::common_prefixes_pub(store, "data/").await? {
        let tenant = tp
            .trim_end_matches('/')
            .rsplit("tenant=")
            .next()
            .unwrap_or_default()
            .to_owned();
        if !tenant_ok(&tenant) {
            continue;
        }
        for signal in SIGNALS {
            for p in
                crate::worker::common_prefixes_pub(store, &format!("{}_ids/", data_prefix(&tenant, signal)))
                    .await?
            {
                if let Some((_, day)) = p.trim_end_matches('/').rsplit_once("dt=") {
                    out.push((tenant.clone(), signal.to_owned(), day.to_owned()));
                }
            }
        }
    }
    Ok(out)
}

/// Seals one day or hour -> what happened (`sealed`, `ids_deleted`, `up to date`, ...).
pub async fn seal(
    store: &dyn ObjectStore,
    cat: &dyn Catalog,
    cfg: &SealSettings,
    p: &Period,
    now: f64,
    owner: &str,
    force: bool,
) -> Result<String, String> {
    #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
    let now_s = now.floor() as i64;
    let (pk, sk) = p.key();
    let item = cat.get(&pk, &sk).await?.unwrap_or_default();
    let dirty = item.get("dirty").and_then(Attr::n).unwrap_or(0);
    let sealed = item.get("sealed").and_then(Attr::n).unwrap_or(-1);
    if dirty == 0 || item.contains_key("ids_deleted") {
        return Ok("nothing to seal".into());
    }
    // An hour's digests go with its day's: rebuilt from what is left (a late chunk), its filter would
    // rule out every earlier ID.
    if p.hour.is_some()
        && cat
            .get(&format!("{}#_day#{}", p.tenant, p.signal), &p.day)
            .await?
            .is_some_and(|d| d.contains_key("ids_deleted"))
    {
        return Ok("nothing to seal".into());
    }
    let prefix = data_prefix(&p.tenant, &p.signal);
    if sealed == dirty {
        let day_end = day_start(&p.day).unwrap_or(0) + 86_400;
        if p.hour.is_none() && now_s >= day_end + cfg.keep_ids_days * 86_400 && !force {
            // Re-sealing needs every digest, so from here a late chunk leaves the day on per-file filters.
            cat.set(&pk, &sk, "ids_deleted", Attr::Bool(true)).await?;
            let keys: Vec<String> = crate::worker::list_pub(store, &ids_prefix(&p.tenant, &p.signal, &p.day))
                .await?
                .into_iter()
                .map(|(k, _)| k)
                .collect();
            crate::worker::delete_keys_pub(store, &keys).await?;
            return Ok("ids_deleted".into());
        }
        return Ok("up to date".into());
    }
    let name = match &p.hour {
        Some(h) => format!("{}T{h}", p.day),
        None => p.day.clone(),
    };
    let lease = format!("_lease#seal#{}#{}#{name}", p.tenant, p.signal);
    if !crate::worker::acquire_lease_pub(cat, &lease, owner, now_s, SEAL_LEASE_S).await? {
        return Ok("another sealer is on it".into());
    }
    let r = async {
        let (ids, filter_prefix) = match &p.hour {
            None => (
                ids_prefix(&p.tenant, &p.signal, &p.day),
                format!("{prefix}_bloom/day/dt={}/", p.day),
            ),
            Some(h) => (
                format!("{}hour={h}/", ids_prefix(&p.tenant, &p.signal, &p.day)),
                format!("{prefix}_bloom/hour/dt={}/hour={h}/", p.day),
            ),
        };
        let mut by_group: BTreeMap<u8, Vec<String>> = BTreeMap::new();
        for (k, _) in crate::worker::list_pub(store, &ids).await? {
            let g = k
                .rsplit_once("/g=")
                .and_then(|(_, rest)| rest.split('/').next())
                .and_then(|g| g.parse::<u8>().ok());
            if let Some(g) = g {
                by_group.entry(g).or_default().push(k);
            }
        }
        let mut groups = crate::catalog::Item::new();
        let mut total = 0u64;
        for g in 0..GROUPS {
            let mut buf = Vec::new();
            for k in by_group.get(&g).into_iter().flatten() {
                buf.extend(crate::worker::get_pub(store, k).await?);
            }
            let (subshards, m, count, bits) = build_group(&buf);
            crate::worker::put_pub(store, &format!("{filter_prefix}v={dirty}/g={g:02}.bloom"), bits).await?;
            groups.insert(
                g.to_string(),
                Attr::M(crate::catalog::Item::from([
                    ("s".to_owned(), n(subshards)),
                    ("m".to_owned(), n(m)),
                ])),
            );
            total += count;
        }
        let ok = cat
            .set_if(
                &pk,
                &sk,
                vec![
                    ("sealed".into(), n(dirty)),
                    ("groups".into(), Attr::M(groups)),
                    ("ids".into(), n(total)),
                    ("sealed_at".into(), s(iso_now(now))),
                ],
                ("dirty".into(), n(dirty)),
            )
            .await?;
        if !ok {
            return Ok("changed while sealing; next run".to_owned());
        }
        // Older versions of this filter are no longer referenced.
        let old: Vec<String> = crate::worker::list_pub(store, &filter_prefix)
            .await?
            .into_iter()
            .map(|(k, _)| k)
            .filter(|k| !k.contains(&format!("/v={dirty}/")))
            .collect();
        crate::worker::delete_keys_pub(store, &old).await?;
        Ok::<String, String>("sealed".to_owned())
    }
    .await;
    crate::worker::release_lease_pub(cat, &lease, owner).await;
    r
}
