//! Limits per tenant, by plan, so one customer can't use up the account's Lambda capacity (shared
//! with everyone's ingest) or run up the bill, as the current query service applies them:
//!
//! - per minute: queries (a burst guard: a page of charts runs 20-40 at once) and background jobs;
//! - per day (UTC): search units, one per worker a query used, charged after the query (the last
//!   one of the day may go over); a tenant's own `search_units_per_day` overrides its plan's
//!   (0: no daily limit);
//! - queries running at once, held as leases that expire (a run that died frees its slot).
//!
//! The counts live in `obs-tenants` (`Table`). When it can't be read or written, decisions come from
//! what this container last read (and has counted itself since) while that is fresh (`LIMITS_FRESH_S`,
//! units `UNITS_FRESH_S`), then are refused (503): fail closed, but a blip stops nothing.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Mutex;

use serde_json::{Value, json};

use crate::{Clock, http};

/// Queries a minute, by plan.
pub const QUERIES_PER_MINUTE: [(&str, i64); 2] = [("free", 300), ("standard", 600)];
/// Background jobs a minute, by plan.
pub const JOBS_PER_MINUTE: [(&str, i64); 2] = [("free", 5), ("standard", 10)];
/// Queries running at once, by plan.
pub const INFLIGHT: [(&str, usize); 2] = [("free", 25), ("standard", 25)];
/// Search units a day, by plan.
pub const DAILY_SEARCH_UNITS: [(&str, i64); 2] = [("free", 2_000), ("standard", 20_000)];
/// A slot whose run died is free again after this (the coordinator's timeout is 300 s).
pub const LEASE_S: i64 = 330;
/// How long counts last read stay usable when the table can't be reached.
pub const LIMITS_FRESH_S: f64 = 60.0;
/// The same for daily units and plans, which change slowly.
pub const UNITS_FRESH_S: f64 = 600.0;
/// How long a plan read is kept.
pub const PLAN_TTL_S: f64 = 300.0;
/// The answer when limits can't be checked.
pub const UNAVAILABLE: &str = "query limits can't be checked right now; try again in a few seconds";

fn by_plan<T: Copy>(table: &[(&str, T)], plan: &str) -> T {
    table
        .iter()
        .find(|(p, _)| *p == plan)
        .or_else(|| table.iter().find(|(p, _)| *p == "standard"))
        .map_or_else(|| table[0].1, |(_, v)| *v)
}

/// A tenant's limits row: its plan and its own daily units, if set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TenantRow {
    /// `free`, `standard` ...
    pub plan: Option<String>,
    /// Its own daily search units (0: none).
    pub search_units_per_day: Option<i64>,
}

/// A counted increment: the new count, or refused because it would pass the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Counted {
    /// Counted; the count now.
    Ok(i64),
    /// At the limit already: not counted.
    Over,
}

/// The `obs-tenants` operations limits need (errors: the table can't be reached).
pub trait Table: Sync {
    /// `tenant#<tenant>`: plan and own daily units.
    fn tenant(&self, tenant: &str) -> impl Future<Output = Result<Option<TenantRow>, String>> + Send;
    /// `usage#search#<tenant>#<day>`: units used that day.
    fn usage(&self, tenant: &str, day: &str) -> impl Future<Output = Result<i64, String>> + Send;
    /// `rate#<kind>#<tenant>#<minute>`: add one unless at `limit` (expiring at `expires`).
    fn count_rate(
        &self,
        kind: &str,
        tenant: &str,
        minute: i64,
        limit: i64,
        expires: i64,
    ) -> impl Future<Output = Result<Counted, String>> + Send;
    /// Add `n` to `usage#search#<tenant>#<day>`.
    fn add_usage(
        &self,
        tenant: &str,
        day: &str,
        n: i64,
        expires: i64,
    ) -> impl Future<Output = Result<(), String>> + Send;
    /// `inflight#<tenant>`: drop expired leases, then add `job` (until `now + lease_s`) unless
    /// `limit` are held -> the leases now held.
    fn take_lease(
        &self,
        tenant: &str,
        job: &str,
        now: i64,
        lease_s: i64,
        limit: usize,
    ) -> impl Future<Output = Result<Counted, String>> + Send;
    /// Drop `job`'s lease.
    fn give_back(&self, tenant: &str, job: &str) -> impl Future<Output = Result<(), String>> + Send;
}

/// Values last read, and what was counted here since, usable while fresh.
struct LastKnownGood {
    ttl_s: f64,
    seen: Mutex<HashMap<String, (i64, f64, i64)>>,
}

impl LastKnownGood {
    fn new(ttl_s: f64) -> Self {
        Self {
            ttl_s,
            seen: Mutex::new(HashMap::new()),
        }
    }

    fn remember(&self, key: &str, value: i64, now: f64) {
        if let Ok(mut s) = self.seen.lock() {
            s.insert(key.to_owned(), (value, now, 0));
        }
    }

    fn recall(&self, key: &str, now: f64) -> Option<(i64, i64)> {
        let s = self.seen.lock().ok()?;
        let (v, at, here) = *s.get(key)?;
        (now - at <= self.ttl_s).then_some((v, here))
    }

    fn count(&self, key: &str) {
        if let Ok(mut s) = self.seen.lock()
            && let Some(e) = s.get_mut(key)
        {
            e.2 += 1;
        }
    }
}

fn log_fallback(kind: &str, tenant: &str, allowed: bool, error: &str) {
    println!(
        "{}",
        json!({"limits_fallback": kind, "tenant": tenant, "decision": if allowed { "allow" } else { "refuse" },
               "error": error.chars().take(200).collect::<String>()})
    );
}

fn unavailable() -> Value {
    http::error(503, UNAVAILABLE, Some(5))
}

fn allowance_text(daily: i64) -> String {
    format!(
        "today's search allowance is used up ({} search units); it resets at 00:00 UTC. Shorter time ranges use less of it.",
        thousands(daily)
    )
}

fn thousands(n: i64) -> String {
    let s = n.abs().to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    if n < 0 { format!("-{out}") } else { out }
}

fn too_many(kind: &str, limit: i64) -> Value {
    let what = if kind == "query" {
        "queries"
    } else {
        "long-running queries"
    };
    http::error(
        429,
        &format!("too many {what}: at most {limit} a minute on this plan; try again in a minute"),
        None,
    )
}

fn too_many_running(limit: usize) -> Value {
    http::error(
        429,
        &format!(
            "too many queries running at once: at most {limit} on this plan; try again when some have finished"
        ),
        Some(2),
    )
}

/// A plan read: (plan, daily units), and when it was read.
type CachedPlan = ((String, i64), f64);

/// The limits of every tenant this container serves.
pub struct Limits<T: Table> {
    table: T,
    clock: Clock,
    plans: Mutex<HashMap<String, CachedPlan>>,
    units: Mutex<HashMap<String, i64>>,
    rates: LastKnownGood,
    daily: LastKnownGood,
    local_slots: Mutex<HashMap<String, HashMap<String, f64>>>,
}

impl<T: Table> Limits<T> {
    /// Limits kept in `table`.
    pub fn new(table: T, clock: Clock) -> Self {
        Self {
            table,
            clock,
            plans: Mutex::new(HashMap::new()),
            units: Mutex::new(HashMap::new()),
            rates: LastKnownGood::new(LIMITS_FRESH_S),
            daily: LastKnownGood::new(UNITS_FRESH_S),
            local_slots: Mutex::new(HashMap::new()),
        }
    }

    fn now(&self) -> f64 {
        (self.clock)()
    }

    fn day(&self) -> String {
        #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
        chrono::DateTime::from_timestamp(self.now() as i64, 0)
            .map_or_else(String::new, |t| t.format("%Y-%m-%d").to_string())
    }

    fn cached_plan(&self, tenant: &str) -> Option<CachedPlan> {
        self.plans.lock().ok()?.get(tenant).cloned()
    }

    /// (plan, daily units; 0 = no daily limit), re-read every `PLAN_TTL_S`.
    async fn plan(&self, tenant: &str) -> Result<(String, i64), String> {
        if let Some((got, at)) = self.cached_plan(tenant)
            && self.now() - at <= PLAN_TTL_S
        {
            return Ok(got);
        }
        let row = self.table.tenant(tenant).await?.unwrap_or_default();
        let plan = row
            .plan
            .filter(|p| !p.is_empty())
            .unwrap_or_else(|| "standard".into());
        let daily = row
            .search_units_per_day
            .unwrap_or_else(|| by_plan(&DAILY_SEARCH_UNITS, &plan));
        if let Ok(mut p) = self.plans.lock() {
            p.insert(tenant.to_owned(), ((plan.clone(), daily), self.now()));
        }
        Ok((plan, daily))
    }

    /// The plan, or (when the table can't be read) the one read within `UNITS_FRESH_S`.
    async fn plan_or_cached(&self, tenant: &str, what: &str) -> Result<(String, i64), ()> {
        match self.plan(tenant).await {
            Ok(p) => Ok(p),
            Err(e) => match self.cached_plan(tenant) {
                Some((got, at)) if self.now() - at <= UNITS_FRESH_S => Ok(got),
                _ => {
                    log_fallback(what, tenant, false, &e);
                    Err(())
                }
            },
        }
    }

    /// None, or the answer refusing a query (`kind` "query") or a background job (`kind` "job"):
    /// over this minute's limit or (queries) today's allowance (429), or limits unavailable (503).
    pub async fn over_limit(&self, tenant: &str, kind: &str) -> Option<Value> {
        let Ok((plan, daily)) = self.plan_or_cached(tenant, "plan").await else {
            return Some(unavailable());
        };
        let table = if kind == "query" {
            &QUERIES_PER_MINUTE
        } else {
            &JOBS_PER_MINUTE
        };
        let limit = by_plan(table, &plan);
        let now = self.now();
        #[allow(clippy::cast_possible_truncation, reason = "minutes since 1970")]
        let minute = (now / 60.0).floor() as i64;
        let day = self.day();
        if kind == "query" && daily != 0 {
            match self.table.usage(tenant, &day).await {
                Ok(used) => {
                    self.daily.remember(&format!("{tenant}#{day}"), used, now);
                    if used >= daily {
                        return Some(http::error(429, &allowance_text(daily), None));
                    }
                }
                Err(e) => return self.over_limit_from_memory(tenant, kind, daily, limit, minute, &e),
            }
        }
        match self
            .table
            .count_rate(kind, tenant, minute, limit, minute * 60 + 3600)
            .await
        {
            Ok(Counted::Ok(n)) => {
                self.rates
                    .remember(&format!("rate#{kind}#{tenant}#{minute}"), n, now);
                self.rates.remember(&format!("contact#{tenant}"), 1, now);
                None
            }
            Ok(Counted::Over) => Some(too_many(kind, limit)),
            Err(e) => self.over_limit_from_memory(tenant, kind, daily, limit, minute, &e),
        }
    }

    fn over_limit_from_memory(
        &self,
        tenant: &str,
        kind: &str,
        daily: i64,
        limit: i64,
        minute: i64,
        error: &str,
    ) -> Option<Value> {
        let now = self.now();
        if self.rates.recall(&format!("contact#{tenant}"), now).is_none() {
            log_fallback(kind, tenant, false, error);
            return Some(unavailable());
        }
        if kind == "query"
            && daily != 0
            && self
                .daily
                .recall(&format!("{tenant}#{}", self.day()), now)
                .is_some_and(|(used, _)| used >= daily)
        {
            return Some(http::error(429, &allowance_text(daily), None));
        }
        let key = format!("rate#{kind}#{tenant}#{minute}");
        let (n, here) = self.rates.recall(&key, now).unwrap_or_else(|| {
            self.rates.remember(&key, 0, now); // a new minute since the last read
            (0, 0)
        });
        if n + here >= limit {
            return Some(too_many(kind, limit));
        }
        self.rates.count(&key);
        log_fallback(kind, tenant, true, error);
        None
    }

    /// None, or why the tenant can't query now: today's allowance used up, or it can't be checked.
    pub async fn over_daily(&self, tenant: &str) -> Option<String> {
        let Ok((_, daily)) = self.plan_or_cached(tenant, "plan").await else {
            return Some(UNAVAILABLE.into());
        };
        if daily == 0 {
            return None;
        }
        let (now, day) = (self.now(), self.day());
        let used = match self.table.usage(tenant, &day).await {
            Ok(used) => {
                self.daily.remember(&format!("{tenant}#{day}"), used, now);
                used
            }
            Err(e) => {
                let Some((used, _)) = self.daily.recall(&format!("{tenant}#{day}"), now) else {
                    log_fallback("units", tenant, false, &e);
                    return Some(UNAVAILABLE.into());
                };
                log_fallback("units", tenant, true, &e);
                used
            }
        };
        (used >= daily).then(|| allowance_text(daily))
    }

    /// None, or the 429 answer when the tenant already has its plan's queries running (503 when
    /// that can't be checked).
    pub async fn take_slot(&self, tenant: &str, job: &str) -> Option<Value> {
        let mut limit = by_plan(&INFLIGHT, "standard");
        let result = match self.plan(tenant).await {
            Ok((plan, _)) => {
                limit = by_plan(&INFLIGHT, &plan);
                #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
                let now = self.now() as i64;
                self.table
                    .take_lease(tenant, job, now, LEASE_S, limit)
                    .await
                    .map(|c| (plan, c))
            }
            Err(e) => Err(e),
        };
        match result {
            Ok((plan, Counted::Ok(n))) => {
                println!(
                    "{}",
                    json!({"inflight": n, "tenant": tenant, "plan": plan, "limit": limit})
                );
                None
            }
            Ok((_, Counted::Over)) => Some(too_many_running(limit)),
            Err(e) => self.take_slot_from_memory(tenant, job, &e),
        }
    }

    #[allow(clippy::cast_precision_loss, reason = "seconds")]
    fn take_slot_from_memory(&self, tenant: &str, job: &str, error: &str) -> Option<Value> {
        let now = self.now();
        let cached = self.cached_plan(tenant);
        if self.rates.recall(&format!("contact#{tenant}"), now).is_none() || cached.is_none() {
            log_fallback("inflight", tenant, false, error);
            return Some(unavailable());
        }
        let limit = by_plan(&INFLIGHT, &cached.map(|c| c.0.0).unwrap_or_default());
        let Ok(mut slots) = self.local_slots.lock() else {
            return Some(unavailable());
        };
        let mine = slots.entry(tenant.to_owned()).or_default();
        mine.retain(|_, t| *t > now);
        if mine.len() >= limit {
            return Some(too_many_running(limit));
        }
        mine.insert(job.to_owned(), now + LEASE_S as f64);
        log_fallback("inflight", tenant, true, error);
        None
    }

    /// Frees the job's slot (never fails: a slot not given back expires after `LEASE_S`).
    pub async fn give_back_slot(&self, tenant: &str, job: &str) {
        if let Err(e) = self.table.give_back(tenant, job).await {
            println!(
                "{}",
                json!({"inflight_not_released": job, "error": e.chars().take(300).collect::<String>()})
            );
        }
    }

    /// Notes `n` search units used by a query of the tenant (charged by `charge_units`).
    pub fn used_units(&self, tenant: &str, n: i64) {
        if n > 0
            && let Ok(mut u) = self.units.lock()
        {
            *u.entry(tenant.to_owned()).or_insert(0) += n;
        }
    }

    /// Adds the tenant's uncharged units to today's count (never fails: logged).
    pub async fn charge_units(&self, tenant: &str) {
        let n = self
            .units
            .lock()
            .ok()
            .and_then(|mut u| u.remove(tenant))
            .unwrap_or(0);
        if n == 0 {
            return;
        }
        #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
        let expires = self.now() as i64 + 3 * 86_400;
        if let Err(e) = self.table.add_usage(tenant, &self.day(), n, expires).await {
            println!(
                "{}",
                json!({"search_units_not_counted": n, "tenant": tenant, "error": e.chars().take(300).collect::<String>()})
            );
        }
    }

    /// Forgets the tenant's uncharged units (a query not billed to it).
    pub fn forget_units(&self, tenant: &str) {
        if let Ok(mut u) = self.units.lock() {
            u.remove(tenant);
        }
    }
}

/// A shared table is a table.
impl<T: Table + Send + Sync> Table for std::sync::Arc<T> {
    fn tenant(&self, tenant: &str) -> impl Future<Output = Result<Option<TenantRow>, String>> + Send {
        self.as_ref().tenant(tenant)
    }
    fn usage(&self, tenant: &str, day: &str) -> impl Future<Output = Result<i64, String>> + Send {
        self.as_ref().usage(tenant, day)
    }
    fn count_rate(
        &self,
        kind: &str,
        tenant: &str,
        minute: i64,
        limit: i64,
        expires: i64,
    ) -> impl Future<Output = Result<Counted, String>> + Send {
        self.as_ref().count_rate(kind, tenant, minute, limit, expires)
    }
    fn add_usage(
        &self,
        tenant: &str,
        day: &str,
        n: i64,
        expires: i64,
    ) -> impl Future<Output = Result<(), String>> + Send {
        self.as_ref().add_usage(tenant, day, n, expires)
    }
    fn take_lease(
        &self,
        tenant: &str,
        job: &str,
        now: i64,
        lease_s: i64,
        limit: usize,
    ) -> impl Future<Output = Result<Counted, String>> + Send {
        self.as_ref().take_lease(tenant, job, now, lease_s, limit)
    }
    fn give_back(&self, tenant: &str, job: &str) -> impl Future<Output = Result<(), String>> + Send {
        self.as_ref().give_back(tenant, job)
    }
}

/// `Table` in memory, for tests: `fail` makes every call fail (the table unreachable).
#[derive(Default)]
pub struct MemoryTable {
    /// Every call fails while set.
    pub fail: std::sync::atomic::AtomicBool,
    /// Tenant rows.
    pub tenants: Mutex<HashMap<String, TenantRow>>,
    /// Counters by key.
    pub counts: Mutex<HashMap<String, i64>>,
    /// Leases by tenant: job -> expiry.
    pub leases: Mutex<HashMap<String, HashMap<String, i64>>>,
}

impl MemoryTable {
    fn check(&self) -> Result<(), String> {
        if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
            Err("the table can't be reached".into())
        } else {
            Ok(())
        }
    }
}

fn lock<V>(m: &Mutex<V>) -> Result<std::sync::MutexGuard<'_, V>, String> {
    m.lock().map_err(|e| e.to_string())
}

impl Table for MemoryTable {
    async fn tenant(&self, tenant: &str) -> Result<Option<TenantRow>, String> {
        self.check()?;
        Ok(lock(&self.tenants)?.get(tenant).cloned())
    }

    async fn usage(&self, tenant: &str, day: &str) -> Result<i64, String> {
        self.check()?;
        Ok(*lock(&self.counts)?
            .get(&format!("usage#search#{tenant}#{day}"))
            .unwrap_or(&0))
    }

    async fn count_rate(
        &self,
        kind: &str,
        tenant: &str,
        minute: i64,
        limit: i64,
        _expires: i64,
    ) -> Result<Counted, String> {
        self.check()?;
        let mut c = lock(&self.counts)?;
        let n = c.entry(format!("rate#{kind}#{tenant}#{minute}")).or_insert(0);
        if *n >= limit {
            return Ok(Counted::Over);
        }
        *n += 1;
        Ok(Counted::Ok(*n))
    }

    async fn add_usage(&self, tenant: &str, day: &str, n: i64, _expires: i64) -> Result<(), String> {
        self.check()?;
        *lock(&self.counts)?
            .entry(format!("usage#search#{tenant}#{day}"))
            .or_insert(0) += n;
        Ok(())
    }

    async fn take_lease(
        &self,
        tenant: &str,
        job: &str,
        now: i64,
        lease_s: i64,
        limit: usize,
    ) -> Result<Counted, String> {
        self.check()?;
        let mut l = lock(&self.leases)?;
        let held = l.entry(tenant.to_owned()).or_default();
        held.retain(|_, t| *t > now);
        if held.len() >= limit {
            return Ok(Counted::Over);
        }
        held.insert(job.to_owned(), now + lease_s);
        Ok(Counted::Ok(i64::try_from(held.len()).unwrap_or(i64::MAX)))
    }

    async fn give_back(&self, tenant: &str, job: &str) -> Result<(), String> {
        self.check()?;
        if let Some(held) = lock(&self.leases)?.get_mut(tenant) {
            held.remove(job);
        }
        Ok(())
    }
}
