//! Metering, daily caps, closed accounts and drop rules (`Meter` in `services/ingest/ingest.py`):
//! per container, what was accepted per (tenant, UTC day), added to `obs-tenants`'
//! `meter#<tenant>#<day>`; each tenant's cap, usage, trial, billing and drop rules re-read every
//! `CAP_CHECK_S`. Metering never fails a request.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;

use crate::json::{self, J};

/// How long a container trusts what it read of a tenant.
pub const CAP_CHECK_S: f64 = 30.0;
/// Subscription statuses whose data is refused.
pub const ENDED_BILLING: [&str; 2] = ["canceled", "unpaid"];

/// What a tenant's record says about accepting data.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TenantLimits {
    /// `daily_cap_bytes`.
    pub cap: Option<i64>,
    /// `trial_ends_at` (ISO time).
    pub trial_end: Option<String>,
    /// `billing_status`.
    pub billing: Option<String>,
}

/// A public browser key's record (`key#<sha256>`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BrowserKey {
    /// Its tenant.
    pub tenant: String,
    /// `browser` for a browser key.
    pub scope: String,
    /// `active` while usable.
    pub status: String,
    /// Origins allowed to use it.
    pub origins: Vec<String>,
}

/// The `obs-tenants` table, as ingest uses it.
#[async_trait]
pub trait Tenants: Send + Sync {
    /// `tenant#<tenant>`'s cap, trial end and billing status.
    async fn limits(&self, tenant: &str) -> Result<TenantLimits, String>;
    /// `meter#<tenant>#<day>`'s bytes.
    async fn meter_bytes(&self, tenant: &str, day: &str) -> Result<i64, String>;
    /// `drop#<tenant>`'s `rules_json`.
    async fn drop_rules(&self, tenant: &str) -> Result<Option<String>, String>;
    /// Adds counts to `meter#<tenant>#<day>` (and sets its tenant and day).
    async fn add_meter(&self, tenant: &str, day: &str, counts: &[(String, i64)]) -> Result<(), String>;
    /// `key#<sha256>`.
    async fn browser_key(&self, sha256: &str) -> Result<Option<BrowserKey>, String>;
}

#[derive(Clone)]
struct Cap {
    read_at: f64,
    day: String,
    limit: Option<i64>,
    used: i64,
    trial_end: Option<String>,
    billing: Option<String>,
}

#[derive(Default)]
struct State {
    pending: Vec<((String, String), Vec<(String, i64)>)>,
    caps: HashMap<String, Cap>,
    rules: HashMap<String, (f64, Vec<J>)>,
    flushed_at: f64,
}

/// One container's meter.
pub struct Meter {
    state: Mutex<State>,
    /// None: no table, so no metering, caps or rules (as an empty `TENANTS_TABLE`).
    pub table: Option<Box<dyn Tenants>>,
    /// How often counts are added to the table (0: every request).
    pub flush_s: f64,
    /// Where an ended trial is told to write.
    pub contact: String,
}

/// The UTC day of an epoch time.
#[must_use]
pub fn day_of(now: f64) -> String {
    #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
    chrono::DateTime::from_timestamp(now.floor() as i64, 0)
        .map_or_else(String::new, |t| t.format("%Y-%m-%d").to_string())
}

fn iso(now: f64) -> String {
    #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
    chrono::DateTime::from_timestamp(now.floor() as i64, 0)
        .map_or_else(String::new, |t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

fn log(v: &serde_json::Value) {
    println!("{v}");
}

fn short(e: &str) -> String {
    e.chars().take(200).collect()
}

impl Meter {
    /// A meter over `table`.
    #[must_use]
    pub fn new(table: Option<Box<dyn Tenants>>, flush_s: f64, contact: &str, now: f64) -> Self {
        Self {
            state: Mutex::new(State {
                flushed_at: now,
                ..State::default()
            }),
            table,
            flush_s,
            contact: contact.to_owned(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The tenant's drop rules, re-read every `CAP_CHECK_S`; none if unreadable.
    pub async fn drop_rules(&self, tenant: &str, now: f64) -> Vec<J> {
        let Some(table) = &self.table else {
            return Vec::new();
        };
        let cached = self.lock().rules.get(tenant).cloned();
        if let Some((at, rules)) = &cached
            && now - at <= CAP_CHECK_S
        {
            return rules.clone();
        }
        let rules = match table.drop_rules(tenant).await {
            Ok(text) => match json::parse(text.as_deref().unwrap_or("[]").as_bytes()) {
                Ok(J::Arr(a)) => a,
                Ok(_) => Vec::new(),
                Err(e) => {
                    log(&serde_json::json!({"drop_rules": "read failed", "error": short(&e.0)}));
                    cached.map(|c| c.1).unwrap_or_default()
                }
            },
            Err(e) => {
                log(&serde_json::json!({"drop_rules": "read failed", "error": short(&e)}));
                cached.map(|c| c.1).unwrap_or_default()
            }
        };
        self.lock().rules.insert(tenant.to_owned(), (now, rules.clone()));
        rules
    }

    /// Why the tenant's data is refused (trial or subscription ended), else None.
    pub async fn closed(&self, tenant: &str, now: f64) -> Option<String> {
        self.over_cap(tenant, now).await;
        let c = self.lock().caps.get(tenant).cloned()?;
        if let Some(b) = c.billing.as_deref().filter(|b| ENDED_BILLING.contains(b)) {
            return Some(format!(
                "this Leasyd subscription has ended ({b}); data is no longer accepted. To keep sending, add payment details in Leasyd (Settings > Billing) or contact {}",
                self.contact
            ));
        }
        if let Some(end) = c.trial_end.as_deref().filter(|e| !e.is_empty())
            && end <= iso(now).as_str()
        {
            let day: String = end.chars().take(10).collect();
            return Some(format!(
                "this Leasyd free trial ended on {day}; data is no longer accepted. To keep sending, add payment details in Leasyd (Settings > Billing) or contact {}",
                self.contact
            ));
        }
        None
    }

    /// The tenant's daily cap in bytes if today's usage has reached it, else None.
    pub async fn over_cap(&self, tenant: &str, now: f64) -> Option<i64> {
        let table = self.table.as_ref()?;
        let day = day_of(now);
        let cached = self.lock().caps.get(tenant).cloned();
        let c = match cached {
            Some(c) if c.day == day && now - c.read_at <= CAP_CHECK_S => c,
            _ => {
                let read = async {
                    let l = table.limits(tenant).await?;
                    let used = if l.cap.is_some_and(|c| c != 0) {
                        table.meter_bytes(tenant, &day).await?
                    } else {
                        0
                    };
                    Ok::<_, String>((l, used))
                };
                match read.await {
                    Ok((l, used)) => {
                        let c = Cap {
                            read_at: now,
                            day: day.clone(),
                            limit: l.cap,
                            used,
                            trial_end: l.trial_end,
                            billing: l.billing,
                        };
                        self.lock().caps.insert(tenant.to_owned(), c.clone());
                        c
                    }
                    Err(e) => {
                        log(&serde_json::json!({"meter": "cap check failed", "error": short(&e)}));
                        return None;
                    }
                }
            }
        };
        let pending = self.pending_count(tenant, &day, "bytes");
        c.limit.filter(|cap| c.used + pending >= *cap)
    }

    fn pending_count(&self, tenant: &str, day: &str, name: &str) -> i64 {
        let st = self.lock();
        st.pending
            .iter()
            .find(|((t, d), _)| t == tenant && d == day)
            .and_then(|(_, c)| c.iter().find(|(n, _)| n == name))
            .map_or(0, |(_, v)| *v)
    }

    /// Counts what was accepted (and refused), then flushes when due.
    #[allow(clippy::too_many_arguments)]
    pub async fn add(
        &self,
        tenant: &str,
        nbytes: i64,
        records: i64,
        refused: i64,
        signal: Option<&str>,
        dropped: i64,
        rejected: i64,
        now: f64,
    ) {
        if self.table.is_none() {
            return;
        }
        let day = day_of(now);
        let mut counts: Vec<(String, i64)> = vec![
            ("bytes".into(), nbytes),
            ("records".into(), records),
            ("refused_bytes".into(), refused),
        ];
        if let Some(s) = signal {
            counts.push((format!("in_{s}"), records));
            counts.push((format!("dropped_{s}"), dropped));
            if rejected != 0 {
                counts.push((format!("rejected_{s}"), rejected));
            }
        }
        let due = {
            let mut st = self.lock();
            let key = (tenant.to_owned(), day);
            let idx = if let Some(i) = st.pending.iter().position(|(k, _)| *k == key) {
                i
            } else {
                st.pending.push((key, Vec::new()));
                st.pending.len() - 1
            };
            let p = &mut st.pending[idx].1;
            for (k, v) in counts {
                match p.iter_mut().find(|(n, _)| *n == k) {
                    Some(slot) => slot.1 += v,
                    None => p.push((k, v)),
                }
            }
            now - st.flushed_at >= self.flush_s
        };
        if due {
            self.flush(now).await;
        }
    }

    /// Adds the pending counts to the table; failed ones are kept for the next flush.
    pub async fn flush(&self, now: f64) {
        let Some(table) = &self.table else { return };
        let pending = {
            let mut st = self.lock();
            st.flushed_at = now;
            st.pending.clone()
        };
        for ((tenant, day), counts) in pending {
            let mut sorted = counts.clone();
            sorted.sort_by(|a, b| a.0.cmp(&b.0));
            if let Err(e) = table.add_meter(&tenant, &day, &sorted).await {
                log(&serde_json::json!({"meter": "flush failed", "error": short(&e)}));
                continue;
            }
            let mut st = self.lock();
            // Remove what was flushed (more may have been added meanwhile: keep the difference).
            if let Some(i) = st
                .pending
                .iter()
                .position(|((t, d), _)| *t == tenant && *d == day)
            {
                let left: Vec<(String, i64)> = st.pending[i]
                    .1
                    .iter()
                    .map(|(n, v)| {
                        (
                            n.clone(),
                            v - counts.iter().find(|(m, _)| m == n).map_or(0, |(_, x)| *x),
                        )
                    })
                    .filter(|(_, v)| *v != 0)
                    .collect();
                if left.is_empty() {
                    st.pending.remove(i);
                } else {
                    st.pending[i].1 = left;
                }
            }
            let flushed_bytes = counts.iter().find(|(n, _)| n == "bytes").map_or(0, |(_, v)| *v);
            if let Some(c) = st.caps.get_mut(&tenant)
                && c.day == day
            {
                c.used += flushed_bytes;
            }
        }
    }
}
