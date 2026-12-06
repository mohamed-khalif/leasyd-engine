//! The limits behave as the current query service's: per-minute queries and jobs by plan, the daily
//! search allowance, queries running at once, and a short memory when the table can't be reached.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use leasyd_service::limits::{Limits, MemoryTable, TenantRow, UNAVAILABLE};
use serde_json::Value;

const T0: f64 = 1_796_571_000.0; // 2026-12-06T15:30:00Z

struct Fixture {
    now: Arc<AtomicU64>,
    limits: Limits<Arc<MemoryTable>>,
    table: Arc<MemoryTable>,
}

fn fixture(plan: &str, units: Option<i64>) -> Fixture {
    let now = Arc::new(AtomicU64::new(T0.to_bits()));
    let table = Arc::new(MemoryTable::default());
    table.tenants.lock().unwrap().insert(
        "acme".into(),
        TenantRow {
            plan: Some(plan.into()),
            search_units_per_day: units,
        },
    );
    let clock = {
        let now = Arc::clone(&now);
        Arc::new(move || f64::from_bits(now.load(Ordering::SeqCst)))
    };
    Fixture {
        limits: Limits::new(Arc::clone(&table), clock),
        now,
        table,
    }
}

impl Fixture {
    fn advance(&self, s: f64) {
        let t = f64::from_bits(self.now.load(Ordering::SeqCst)) + s;
        self.now.store(t.to_bits(), Ordering::SeqCst);
    }
    fn fail(&self, on: bool) {
        self.table.fail.store(on, Ordering::SeqCst);
    }
}

fn status(v: Option<&Value>) -> Option<u64> {
    v.map(|a| a["statusCode"].as_u64().unwrap())
}

#[tokio::test]
async fn queries_and_jobs_a_minute_by_plan() {
    let f = fixture("free", Some(0));
    for _ in 0..300 {
        assert_eq!(status(f.limits.over_limit("acme", "query").await.as_ref()), None);
    }
    let refused = f.limits.over_limit("acme", "query").await;
    assert_eq!(status(refused.as_ref()), Some(429));
    assert!(
        refused.unwrap()["body"]
            .as_str()
            .unwrap()
            .contains("at most 300 a minute")
    );
    for _ in 0..5 {
        assert_eq!(status(f.limits.over_limit("acme", "job").await.as_ref()), None);
    }
    assert_eq!(
        status(f.limits.over_limit("acme", "job").await.as_ref()),
        Some(429)
    );
    f.advance(60.0);
    assert_eq!(
        status(f.limits.over_limit("acme", "query").await.as_ref()),
        None,
        "a new minute"
    );
}

#[tokio::test]
async fn the_daily_allowance_is_charged_after_queries_and_refuses_once_used() {
    let f = fixture("standard", Some(3));
    f.limits.used_units("acme", 2);
    f.limits.charge_units("acme").await;
    assert_eq!(status(f.limits.over_limit("acme", "query").await.as_ref()), None);
    assert_eq!(f.limits.over_daily("acme").await, None);
    f.limits.used_units("acme", 1);
    f.limits.charge_units("acme").await;
    let refused = f.limits.over_limit("acme", "query").await;
    assert_eq!(status(refused.as_ref()), Some(429));
    assert!(
        refused.unwrap()["body"]
            .as_str()
            .unwrap()
            .contains("allowance is used up (3 search units)")
    );
    assert!(
        f.limits
            .over_daily("acme")
            .await
            .unwrap()
            .contains("resets at 00:00 UTC")
    );
    // Its own 0: no daily limit.
    let g = fixture("standard", Some(0));
    g.limits.used_units("acme", 1_000_000);
    g.limits.charge_units("acme").await;
    assert_eq!(status(g.limits.over_limit("acme", "query").await.as_ref()), None);
}

#[tokio::test]
async fn a_table_blip_uses_what_was_last_read_then_fails_closed() {
    let f = fixture("free", Some(0));
    f.fail(true);
    assert_eq!(
        status(f.limits.over_limit("acme", "query").await.as_ref()),
        Some(503),
        "never read: refuse"
    );
    f.fail(false);
    assert_eq!(status(f.limits.over_limit("acme", "query").await.as_ref()), None);
    f.fail(true);
    assert_eq!(
        status(f.limits.over_limit("acme", "query").await.as_ref()),
        None,
        "fresh: allowed"
    );
    f.advance(61.0);
    let refused = f.limits.over_limit("acme", "query").await;
    assert_eq!(status(refused.as_ref()), Some(503), "stale: refused");
    assert!(refused.unwrap()["body"].as_str().unwrap().contains(UNAVAILABLE));
}

#[tokio::test]
async fn queries_running_at_once_are_leases_that_expire() {
    let f = fixture("standard", None);
    f.limits.over_limit("acme", "query").await; // contact
    for i in 0..25 {
        assert_eq!(
            status(f.limits.take_slot("acme", &format!("j{i}")).await.as_ref()),
            None
        );
    }
    assert_eq!(
        status(f.limits.take_slot("acme", "j25").await.as_ref()),
        Some(429)
    );
    f.limits.give_back_slot("acme", "j0").await;
    assert_eq!(
        status(f.limits.take_slot("acme", "j25").await.as_ref()),
        None,
        "a slot given back"
    );
    assert_eq!(
        status(f.limits.take_slot("acme", "j26").await.as_ref()),
        Some(429)
    );
    f.advance(331.0);
    assert_eq!(
        status(f.limits.take_slot("acme", "j27").await.as_ref()),
        None,
        "leases of dead runs expire"
    );
    // Unreachable table: this container's own slots, while fresh.
    let g = fixture("standard", None);
    g.limits.over_limit("acme", "query").await;
    g.limits.take_slot("acme", "a").await;
    g.fail(true);
    assert_eq!(status(g.limits.take_slot("acme", "b").await.as_ref()), None);
    g.advance(61.0);
    assert_eq!(status(g.limits.take_slot("acme", "c").await.as_ref()), Some(503));
}
