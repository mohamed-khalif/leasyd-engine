//! Jobs and the HTTP API behave as the current query service's: the tenant from the authorizer,
//! limits before any work, answers within the deadline or 202 and the stored answer, cancelling,
//! late starts, retention, and the engine's errors as HTTP answers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use leasyd_service::api::{self, Coordinator, CoordinatorError};
use leasyd_service::jobs::{self, Deps, Engine, EngineError, Job, JobStore};
use leasyd_service::limits::{Limits, MemoryTable, TenantRow};
use serde_json::{Value, json};

const NOW: f64 = 1_796_571_000.0; // 2026-12-06T15:30:00Z

#[derive(Default)]
struct Store {
    states: Mutex<HashMap<String, Value>>,
    cancels: Mutex<Vec<String>>,
}

impl JobStore for Store {
    async fn put(&self, t: &str, j: &str, s: &Value) -> Result<(), String> {
        self.states.lock().unwrap().insert(format!("{t}/{j}"), s.clone());
        Ok(())
    }
    async fn get(&self, t: &str, j: &str) -> Result<Option<Value>, String> {
        Ok(self.states.lock().unwrap().get(&format!("{t}/{j}")).cloned())
    }
    async fn cancel(&self, t: &str, j: &str) -> Result<(), String> {
        self.cancels.lock().unwrap().push(format!("{t}/{j}"));
        Ok(())
    }
    async fn is_cancelled(&self, t: &str, j: &str) -> Result<bool, String> {
        Ok(self.cancels.lock().unwrap().contains(&format!("{t}/{j}")))
    }
}

/// Answers every query with what it was asked (so retention and fields can be checked).
#[derive(Default)]
struct Echo {
    fail: Option<EngineError>,
    asked: Mutex<Vec<Value>>,
}

impl Engine for Echo {
    async fn json(&self, _t: &str, q: Value) -> Result<Value, EngineError> {
        self.asked.lock().unwrap().push(q.clone());
        match &self.fail {
            Some(e) => Err(e.clone()),
            None => Ok(json!({"columns": ["count"], "rows": [[1]], "asked": q})),
        }
    }
    async fn sql(
        &self,
        _t: &str,
        sql: &str,
        start: &str,
        end: &str,
        _s: Option<Value>,
    ) -> Result<Value, EngineError> {
        Ok(json!({"columns": ["sql", "start", "end"], "rows": [[sql, start, end]]}))
    }
    async fn promql_range(
        &self,
        _t: &str,
        _q: &str,
        s: i64,
        e: i64,
        step: i64,
    ) -> Result<Value, EngineError> {
        Ok(json!({"status": "success", "data": {"range": [s, e, step]}}))
    }
    async fn promql_instant(&self, _t: &str, _q: &str, at: i64) -> Result<Value, EngineError> {
        Ok(json!({"status": "success", "data": {"at": at}}))
    }
}

fn limits() -> Limits<MemoryTable> {
    let table = MemoryTable::default();
    table.tenants.lock().unwrap().insert(
        "acme".into(),
        TenantRow {
            plan: Some("standard".into()),
            search_units_per_day: Some(0),
        },
    );
    Limits::new(table, Arc::new(|| NOW))
}

fn body(v: &Value) -> Value {
    serde_json::from_str(v["body"].as_str().unwrap()).unwrap()
}

#[tokio::test]
async fn answers_keep_to_retention_and_the_api_fields() {
    let e = Echo::default();
    let q = json!({"start": "2020-01-01T00:00:00Z", "end": "2026-12-06T15:00:00Z", "tenant": "evil", "workers": 999});
    let out = jobs::answer(&e, "acme", &q, NOW, 30).await.unwrap();
    assert_eq!(out["statusCode"], 200);
    let asked = e.asked.lock().unwrap()[0].clone();
    assert_eq!(asked["start"], "2026-11-06T00:00:00Z", "moved to what is kept");
    assert!(
        asked.get("tenant").is_none() && asked.get("workers").is_none(),
        "only API fields"
    );
    let missing = jobs::answer(&e, "acme", &json!({"start": "2026-12-06T00:00:00Z"}), NOW, 30)
        .await
        .unwrap();
    assert_eq!(missing["statusCode"], 400);
    let sql = jobs::answer(
        &e,
        "acme",
        &json!({"sql": "SELECT 1", "start": 0, "end": "2026-12-06T15:00:00Z"}),
        NOW,
        30,
    )
    .await
    .unwrap();
    assert_eq!(body(&sql)["rows"][0][1], "2026-11-06T00:00:00Z");
    let prom = jobs::answer(&e, "acme", &json!({"promql": "up", "time": 5}), NOW, 30)
        .await
        .unwrap();
    assert_eq!(body(&prom)["data"]["at"], 1_793_923_200);
    let bad = jobs::answer(&e, "acme", &json!({"promql": " "}), NOW, 30)
        .await
        .unwrap();
    assert_eq!(
        (bad["statusCode"].as_u64(), body(&bad)["errorType"].as_str()),
        (Some(400), Some("bad_data"))
    );
    let refused = Echo {
        fail: Some(EngineError::Bad("unknown op".into())),
        ..Echo::default()
    };
    let out = jobs::answer(
        &refused,
        "acme",
        &json!({"start": "2026-12-06T00:00:00Z", "end": "2026-12-06T01:00:00Z"}),
        NOW,
        30,
    )
    .await
    .unwrap();
    assert_eq!(
        (out["statusCode"].as_u64(), body(&out)["error"].as_str()),
        (Some(400), Some("unknown op"))
    );
}

/// A coordinator that runs the job here, answering in time or not.
struct Here<'a> {
    engine: &'a Echo,
    store: &'a Store,
    limits: &'a Limits<MemoryTable>,
    in_time: bool,
    refuse: bool,
}

impl Coordinator for Here<'_> {
    async fn run(&self, payload: Value, wait_s: f64) -> Result<Option<Value>, CoordinatorError> {
        if self.refuse {
            return Err(CoordinatorError::Unavailable("Lambda is out of capacity".into()));
        }
        let job: Job = serde_json::from_value(payload["answer_job"].clone()).unwrap();
        let later = !self.in_time || wait_s == 0.0;
        let now = move || if later { NOW + 30.0 } else { NOW + 1.0 };
        let d = Deps {
            engine: self.engine,
            store: self.store,
            limits: self.limits,
            now: &now,
            retention_days: 30,
        };
        let out = jobs::answer_job(&job, &d).await.unwrap();
        Ok(if later { None } else { Some(out) })
    }
}

fn post(body: &Value, tenant: Option<&str>) -> Value {
    let mut auth = json!({});
    if let Some(t) = tenant {
        auth["tenant"] = json!(t);
    }
    json!({"httpMethod": "POST", "resource": "/v1/query", "body": body.to_string(), "requestContext": {"authorizer": auth}})
}

#[tokio::test]
async fn the_api_answers_in_time_or_202_then_the_stored_answer() {
    let (e, store, l) = (Echo::default(), Store::default(), limits());
    let q = json!({"start": "2026-12-06T14:00:00Z", "end": "2026-12-06T15:00:00Z"});
    let job = "0123456789abcdef0123456789abcdef".to_owned();
    let here = Here {
        engine: &e,
        store: &store,
        limits: &l,
        in_time: true,
        refuse: false,
    };
    let out = api::handle(&post(&q, Some("acme")), &l, &store, &here, NOW, || job.clone()).await;
    assert_eq!(out["statusCode"], 200);
    assert_eq!(body(&out)["rows"], json!([[1]]));
    assert!(
        l.take_slot("acme", "x").await.is_none(),
        "its slot was given back"
    );

    let slow = Here {
        in_time: false,
        ..here
    };
    let job2 = "1123456789abcdef0123456789abcdef".to_owned();
    let out = api::handle(&post(&q, Some("acme")), &l, &store, &slow, NOW, || job2.clone()).await;
    assert_eq!(
        (out["statusCode"].as_u64(), body(&out)["status"].as_str()),
        (Some(202), Some("running"))
    );
    let get = json!({"httpMethod": "GET", "pathParameters": {"job": job2}, "requestContext": {"authorizer": {"tenant": "acme"}}});
    let done = api::handle(&get, &l, &store, &slow, NOW + 40.0, String::new).await;
    assert_eq!(done["statusCode"], 200, "the stored answer");
    let other = json!({"httpMethod": "GET", "pathParameters": {"job": job2}, "requestContext": {"authorizer": {"tenant": "other"}}});
    assert_eq!(
        api::handle(&other, &l, &store, &slow, NOW, String::new).await["statusCode"],
        404,
        "another tenant's job"
    );
}

#[tokio::test]
async fn no_tenant_bad_bodies_refusals_and_cancelling() {
    let (e, store, l) = (Echo::default(), Store::default(), limits());
    let here = Here {
        engine: &e,
        store: &store,
        limits: &l,
        in_time: true,
        refuse: false,
    };
    let q = json!({"start": "2026-12-06T14:00:00Z", "end": "2026-12-06T15:00:00Z"});
    assert_eq!(
        api::handle(&post(&q, None), &l, &store, &here, NOW, String::new).await["statusCode"],
        401
    );
    let mut bad = post(&q, Some("acme"));
    bad["body"] = json!("not json");
    assert_eq!(
        api::handle(&bad, &l, &store, &here, NOW, String::new).await["statusCode"],
        400
    );
    // The coordinator refused: 503, and the slot is free again.
    let refusing = Here { refuse: true, ..here };
    let job = "2123456789abcdef0123456789abcdef".to_owned();
    let out = api::handle(&post(&q, Some("acme")), &l, &store, &refusing, NOW, || {
        job.clone()
    })
    .await;
    assert_eq!(out["statusCode"], 503);
    // Cancelling: a running job -> 202, then its polls say 410; a done job -> 409.
    store
        .put(
            "acme",
            "3123456789abcdef0123456789abcdef",
            &json!({"status": "running", "started": "2026-12-06T15:30:00Z"}),
        )
        .await
        .unwrap();
    let del = json!({"httpMethod": "DELETE", "pathParameters": {"job": "3123456789abcdef0123456789abcdef"}, "requestContext": {"authorizer": {"tenant": "acme"}}});
    assert_eq!(
        api::handle(&del, &l, &store, &here, NOW, String::new).await["statusCode"],
        202
    );
    let get = json!({"httpMethod": "GET", "pathParameters": {"job": "3123456789abcdef0123456789abcdef"}, "requestContext": {"authorizer": {"tenant": "acme"}}});
    assert_eq!(
        api::handle(&get, &l, &store, &here, NOW, String::new).await["statusCode"],
        410
    );
    assert_eq!(
        api::handle(&del, &l, &store, &here, NOW, String::new).await["statusCode"],
        202
    );
    store
        .put(
            "acme",
            "4123456789abcdef0123456789abcdef",
            &json!({"status": "done", "answer": {}}),
        )
        .await
        .unwrap();
    let del2 = json!({"httpMethod": "DELETE", "pathParameters": {"job": "4123456789abcdef0123456789abcdef"}, "requestContext": {"authorizer": {"tenant": "acme"}}});
    assert_eq!(
        api::handle(&del2, &l, &store, &here, NOW, String::new).await["statusCode"],
        409
    );
    let me = json!({"resource": "/v1/app/me", "requestContext": {"authorizer": {"claims": {"custom:tenant": "acme", "email": "a@b.c"}}}});
    assert_eq!(
        body(&api::handle(&me, &l, &store, &here, NOW, String::new).await)["tenant"],
        "acme"
    );
}

/// An engine that never answers.
struct Never;
impl Engine for Never {
    async fn json(&self, _: &str, _: Value) -> Result<Value, EngineError> {
        std::future::pending().await
    }
    async fn sql(&self, _: &str, _: &str, _: &str, _: &str, _: Option<Value>) -> Result<Value, EngineError> {
        std::future::pending().await
    }
    async fn promql_range(&self, _: &str, _: &str, _: i64, _: i64, _: i64) -> Result<Value, EngineError> {
        std::future::pending().await
    }
    async fn promql_instant(&self, _: &str, _: &str, _: i64) -> Result<Value, EngineError> {
        std::future::pending().await
    }
}

#[tokio::test]
async fn a_late_job_is_not_run_and_a_running_job_stops_when_cancelled() {
    let (e, store, l) = (Echo::default(), Store::default(), limits());
    let late = Job {
        id: "5123456789abcdef0123456789abcdef".into(),
        tenant: "acme".into(),
        query: json!({"start": "2026-12-06T14:00:00Z", "end": "2026-12-06T15:00:00Z"}),
        store_after: NOW,
        started: Some(NOW - 61.0),
    };
    let now = || NOW;
    let d = Deps {
        engine: &e,
        store: &store,
        limits: &l,
        now: &now,
        retention_days: 30,
    };
    assert_eq!(jobs::answer_job(&late, &d).await.unwrap()["statusCode"], 504);
    assert!(e.asked.lock().unwrap().is_empty(), "not run");

    let job = Job {
        id: "6123456789abcdef0123456789abcdef".into(),
        started: Some(NOW),
        ..late
    };
    store.cancel("acme", &job.id).await.unwrap();
    let d = Deps {
        engine: &Never,
        store: &store,
        limits: &l,
        now: &now,
        retention_days: 30,
    };
    tokio::time::pause();
    let out = jobs::answer_job(&job, &d).await.unwrap();
    assert_eq!(out["statusCode"], 410);
}
