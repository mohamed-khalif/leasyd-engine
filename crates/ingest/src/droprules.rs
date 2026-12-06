//! Drop rules (`services/ingest/droprules.py`): a tenant's rules for data to discard as it arrives.
//! A record matches a rule when every condition holds; the first enabled matching rule of its signal
//! keeps `keep_percent` of the matching records, sampled by trace id when there is one.

use blake2::Digest as _;

use crate::json::{self, J, Obj};
use crate::otlp::Signal;

const OPS: [&str; 8] = ["=", "!=", "<", "<=", ">", ">=", "in", "contains"];
const METRIC_KINDS: [&str; 5] = ["gauge", "sum", "histogram", "exponentialHistogram", "summary"];

/// A value as a rule reads it: Python's `_any_value` result.
#[derive(Debug, Clone)]
enum V {
    None,
    J(J),
    Text(String),
}

fn any_value(v: Option<&J>) -> V {
    let Some(J::Obj(o)) = v else { return V::None };
    for k in ["stringValue", "intValue", "doubleValue"] {
        if let Some(x) = o.get(k) {
            return V::J(x.clone());
        }
    }
    if let Some(b) = o.get("boolValue") {
        return V::Text(if b.truthy() { "true" } else { "false" }.into());
    }
    match o.0.first() {
        Some((_, first)) => V::Text(first.dumps()),
        None => V::None,
    }
}

fn attrs(list: &[J]) -> Vec<(String, V)> {
    // A dict: a repeated key keeps its first place and its last value.
    let mut out: Vec<(String, V)> = Vec::new();
    for a in list {
        let Some(o) = a.as_obj() else { continue };
        let key = o.get("key").map_or_else(|| "None".to_owned(), J::py_str);
        let v = any_value(o.get("value"));
        match out.iter_mut().find(|(k, _)| *k == key) {
            Some(slot) => slot.1 = v,
            None => out.push((key, v)),
        }
    }
    out
}

fn lookup(list: &[(String, V)], key: &str) -> V {
    list.iter()
        .find(|(k, _)| k == key)
        .map_or(V::None, |(_, v)| v.clone())
}

fn num(v: &V) -> Option<f64> {
    match v {
        V::None => None,
        V::J(j) => json::py_float(j),
        V::Text(t) => json::py_float(&J::Str(t.clone())),
    }
}

fn text(v: &V) -> Option<String> {
    match v {
        V::None | V::J(J::Null) => None,
        V::J(j) => Some(j.py_str()),
        V::Text(t) => Some(t.clone()),
    }
}

fn holds(cond: &Obj, value: &V) -> bool {
    let op = cond.get("op").and_then(J::as_str).unwrap_or_default();
    let want = cond.get("value").cloned().unwrap_or(J::Null);
    if matches!(op, "<" | "<=" | ">" | ">=") {
        let (Some(a), Some(b)) = (num(value), json::py_float(&want)) else {
            return false;
        };
        return match op {
            "<" => a < b,
            "<=" => a <= b,
            ">" => a > b,
            _ => a >= b,
        };
    }
    let Some(t) = text(value) else {
        return op == "!=";
    };
    match op {
        "=" => t == want.py_str(),
        "!=" => t != want.py_str(),
        "in" => match &want {
            J::Arr(ws) => ws.iter().any(|w| w.py_str() == t),
            w => w.py_str() == t,
        },
        _ => t.to_lowercase().contains(&want.py_str().to_lowercase()),
    }
}

/// Where sampling without a trace id gets its random numbers (0 <= x < 1).
pub trait Random {
    /// The next number.
    fn next(&mut self) -> f64;
}

impl<F: FnMut() -> f64> Random for F {
    fn next(&mut self) -> f64 {
        self()
    }
}

fn keep(rule: &Obj, trace_id: Option<&J>, rng: &mut dyn Random) -> bool {
    let pct = rule
        .get("keep_percent")
        .filter(|v| v.truthy())
        .and_then(json::py_float)
        .unwrap_or(0.0);
    if pct <= 0.0 {
        return false;
    }
    if pct >= 100.0 {
        return true;
    }
    if let Some(J::Str(t)) = trace_id.filter(|t| t.truthy()) {
        // blake2b with a 4-byte digest (Python's hashlib.blake2b(digest_size=4)).
        let d = blake2::Blake2b::<blake2::digest::consts::U4>::digest(t.as_bytes());
        let x = f64::from(u32::from_be_bytes([d[0], d[1], d[2], d[3]]) % 10_000);
        return x < pct * 100.0;
    }
    rng.next() * 100.0 < pct
}

/// A record's fields, as a rule reads them.
struct Rec<'a> {
    field: &'a dyn Fn(&str) -> V,
    attrs: &'a dyn Fn() -> Vec<(String, V)>,
    resource: &'a [(String, V)],
}

impl Rec<'_> {
    fn get(&self, field: &str) -> V {
        if let Some(k) = field.strip_prefix("attributes.") {
            return lookup(&(self.attrs)(), k);
        }
        if let Some(k) = field.strip_prefix("resource.") {
            return lookup(self.resource, k);
        }
        if field == "service" {
            return lookup(self.resource, "service.name");
        }
        (self.field)(field)
    }
}

fn decide(rules: &[&Obj], rec: &Rec, trace_id: Option<&J>, rng: &mut dyn Random) -> bool {
    for rule in rules {
        let conds = rule
            .get("conditions")
            .map_or(&[][..], |c| c.as_arr().map_or(&[][..], Vec::as_slice));
        if conds.iter().all(|c| {
            let c = c.as_obj().unwrap_or_else(|| unreachable!("checked by usable"));
            holds(
                c,
                &rec.get(c.get("field").and_then(J::as_str).unwrap_or_default()),
            )
        }) {
            return keep(rule, trace_id, rng);
        }
    }
    true
}

/// The enabled, well-formed rules of a signal.
fn usable(rules: &[J], signal: Signal) -> Vec<&Obj> {
    rules
        .iter()
        .filter_map(J::as_obj)
        .filter(|r| {
            r.get("signal").and_then(J::as_str) == Some(signal.name())
                && r.get("enabled").is_none_or(J::truthy)
                && r.get("conditions").is_some_and(|c| {
                    c.truthy()
                        && c.as_arr().is_some_and(|cs| {
                            cs.iter().all(|c| {
                                c.as_obj().is_some_and(|c| {
                                    matches!(c.get("field"), Some(J::Str(_)))
                                        && c.get("op").and_then(J::as_str).is_some_and(|o| OPS.contains(&o))
                                        && c.has("value")
                                })
                            })
                        })
                })
        })
        .collect()
}

fn points(m: &J) -> &[J] {
    for k in METRIC_KINDS {
        if let Some(J::Obj(_)) = m.get(k) {
            return m.get(k).map_or(&[][..], |k| k.list("dataPoints"));
        }
    }
    &[]
}

/// Drops what the rules say, in place -> (items received, items dropped).
pub fn apply(signal: Signal, doc: &mut J, rules: &[J], rng: &mut dyn Random) -> (u64, u64) {
    let rules = usable(rules, signal);
    let (top, scope_key, item_key) = signal.keys();
    let (mut received, mut dropped) = (0u64, 0u64);
    let Some(J::Arr(resources)) = doc.as_obj_mut().and_then(|d| d.get_mut(top)) else {
        return (0, 0);
    };
    for res in resources.iter_mut() {
        let resource = attrs(res.get("resource").map_or(&[][..], |r| r.list("attributes")));
        let Some(J::Arr(scopes)) = res.as_obj_mut().and_then(|r| r.get_mut(scope_key)) else {
            continue;
        };
        for scope in scopes {
            let Some(scope) = scope.as_obj_mut() else { continue };
            let mut items = match scope.get(item_key) {
                Some(J::Arr(a)) => a.clone(),
                _ => Vec::new(),
            };
            if signal == Signal::Metrics {
                for m in &mut items {
                    let pts = points(m).to_vec();
                    received += pts.len() as u64;
                    if rules.is_empty() || pts.is_empty() {
                        continue;
                    }
                    let name = m.get("name").cloned();
                    let kind = METRIC_KINDS
                        .into_iter()
                        .find(|k| matches!(m.get(k), Some(J::Obj(_))))
                        .unwrap_or_else(|| unreachable!("pts is not empty"));
                    let field = |f: &str| match (&name, f) {
                        (Some(n), "metric_name") => V::J(n.clone()),
                        _ => V::None,
                    };
                    let kept: Vec<J> = pts
                        .iter()
                        .filter(|p| {
                            let a = || attrs(p.list("attributes"));
                            decide(
                                &rules,
                                &Rec {
                                    field: &field,
                                    attrs: &a,
                                    resource: &resource,
                                },
                                None,
                                rng,
                            )
                        })
                        .cloned()
                        .collect();
                    dropped += (pts.len() - kept.len()) as u64;
                    if let Some(J::Obj(k)) = m.as_obj_mut().and_then(|o| o.get_mut(kind)) {
                        k.set("dataPoints", J::Arr(kept));
                    }
                }
                items.retain(|m| !points(m).is_empty());
                scope.set(item_key, J::Arr(items));
                continue;
            }
            received += items.len() as u64;
            if rules.is_empty() {
                continue;
            }
            let before = items.len();
            let kept: Vec<J> = items
                .into_iter()
                .filter(|it| {
                    let field = |f: &str| item_field(signal, it, f);
                    let a = || attrs(it.list("attributes"));
                    decide(
                        &rules,
                        &Rec {
                            field: &field,
                            attrs: &a,
                            resource: &resource,
                        },
                        it.get("traceId"),
                        rng,
                    )
                })
                .collect();
            dropped += (before - kept.len()) as u64;
            scope.set(item_key, J::Arr(kept));
        }
    }
    if dropped > 0 {
        for res in resources.iter_mut() {
            let Some(r) = res.as_obj_mut() else { continue };
            let kept: Vec<J> = match r.get(scope_key) {
                Some(J::Arr(a)) => a
                    .iter()
                    .filter(|sc| sc.get(item_key).is_some_and(J::truthy))
                    .cloned()
                    .collect(),
                _ => Vec::new(),
            };
            r.set(scope_key, J::Arr(kept));
        }
        resources.retain(|r| r.get(scope_key).is_some_and(J::truthy));
    }
    (received, dropped)
}

fn item_field(signal: Signal, it: &J, f: &str) -> V {
    let get = |k: &str| it.get(k).map_or(V::None, |v| V::J(v.clone()));
    if signal == Signal::Logs {
        return match f {
            "severity_number" => get("severityNumber"),
            "severity_text" => get("severityText"),
            "body" => any_value(it.get("body")),
            _ => V::None,
        };
    }
    match f {
        "name" => get("name"),
        "kind" => get("kind"),
        "status_code" => match it.get("status").filter(|s| s.truthy()) {
            Some(s) => s
                .get("code")
                .map_or(V::J(J::Int("0".into())), |c| V::J(c.clone())),
            None => V::J(J::Int("0".into())),
        },
        "duration_ns" => {
            let (Some(end), Some(start)) = (
                it.get("endTimeUnixNano").and_then(json::py_int),
                it.get("startTimeUnixNano").and_then(json::py_int),
            ) else {
                return V::None;
            };
            V::J(J::Int((end - start).to_string()))
        }
        _ => V::None,
    }
}
