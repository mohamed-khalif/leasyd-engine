//! OTLP profiles (`POST /v1/profiles`) -> the rows Leasyd stores (`services/ingest/profiles.py`):
//! per resource, (time, type, stack root -> leaf, samples, weight), identical stacks of one process,
//! type and minute added together.

use base64::Engine as _;
use serde_json::{Value, json};

use crate::json::{self, J, Obj};
use crate::otlp::HttpError;
use crate::{Deps, pb, schema};

const TOP: &str = "resourceProfileRows";
const MAX_FRAMES: usize = 512;
const MAX_FRAME_CHARS: usize = 1024;
const KEEP_RESOURCE: [&str; 29] = [
    "service.name",
    "service.namespace",
    "service.version",
    "deployment.environment.name",
    "deployment.environment",
    "host.name",
    "host.id",
    "container.id",
    "container.name",
    "process.pid",
    "process.executable.name",
    "process.executable.path",
    "k8s.cluster.name",
    "k8s.namespace.name",
    "k8s.pod.name",
    "k8s.node.name",
    "k8s.container.name",
    "k8s.deployment.name",
    "k8s.statefulset.name",
    "k8s.daemonset.name",
    "k8s.job.name",
    "k8s.cronjob.name",
    "cloud.provider",
    "cloud.region",
    "cloud.account.id",
    "aws.ecs.cluster.arn",
    "aws.ecs.task.family",
    "telemetry.distro.name",
    "telemetry.distro.version",
];
const SERVICE_FROM: [&str; 11] = [
    "service.name",
    "process.environment_variable.OTEL_SERVICE_NAME",
    "k8s.deployment.name",
    "k8s.statefulset.name",
    "k8s.daemonset.name",
    "k8s.cronjob.name",
    "k8s.job.name",
    "k8s.container.name",
    "container.name",
    "aws.ecs.task.family",
    "process.executable.name",
];

/// A sample's GPU device (Leasyd's GPU profiler labels each kernel with the device it ran on):
/// stored as the row's `gpu.device` resource attribute, so a function's GPU time can be split by GPU.
const GPU_DEVICE_FROM: [&str; 3] = [
    "gpu.device.id",
    "process.context.label.cuda_device",
    "cuda_device",
];
/// The resource attribute a GPU sample's device is stored as.
pub const GPU_DEVICE: &str = "gpu.device";

/// The request body -> canonical OTLP JSON of an `ExportProfilesServiceRequest`.
pub fn parse(body: &[u8], ctype: &str) -> Result<J, HttpError> {
    match ctype {
        "application/x-protobuf" => pb::decode(schema::PROFILES_REQUEST, body)
            .map_err(|e| HttpError::new(400, format!("bad protobuf body: {}", e.0))),
        "application/json" => {
            let j = json::parse(body).map_err(|e| HttpError::new(400, format!("bad JSON body: {}", e.0)))?;
            let bytes = pb::encode_json(schema::PROFILES_REQUEST, &j)
                .map_err(|e| HttpError::new(400, format!("bad JSON body: {}", e.0)))?;
            pb::decode(schema::PROFILES_REQUEST, &bytes)
                .map_err(|e| HttpError::new(400, format!("bad JSON body: {}", e.0)))
        }
        other => Err(HttpError::new(
            415,
            format!("unsupported content type {}", crate::otlp::py_repr(other)),
        )),
    }
}

/// An integer field (absent: 0).
fn int(v: &J, key: &str) -> i128 {
    v.get(key).and_then(json::py_int).unwrap_or(0)
}

fn ints(v: &J, key: &str) -> Vec<i128> {
    v.list(key).iter().filter_map(json::py_int).collect()
}

/// An `AnyValue` as a string (`_value`); None when unset.
fn value(v: Option<&J>, strings: &[String]) -> Option<String> {
    let J::Obj(o) = v? else { return None };
    let (kind, x) = o.0.first()?;
    Some(match kind.as_str() {
        "stringValue" => x.as_str().unwrap_or_default().to_owned(),
        "stringValueStrindex" => {
            let i = json::py_int(x).unwrap_or(-1);
            return usize::try_from(i).ok().and_then(|i| strings.get(i)).cloned();
        }
        "intValue" => x.py_str(),
        "doubleValue" => match x {
            J::Float(f) => json::py_float_str(*f),
            J::Str(s) if s == "NaN" => "nan".into(),
            J::Str(s) if s == "Infinity" => "inf".into(),
            J::Str(s) if s == "-Infinity" => "-inf".into(),
            other => other.py_str(),
        },
        "boolValue" => if x.truthy() { "true" } else { "false" }.into(),
        "bytesValue" => {
            let b = base64::engine::general_purpose::STANDARD
                .decode(x.as_str().unwrap_or_default())
                .unwrap_or_default();
            pb::hex(&b)
        }
        _ => J::Obj(o.clone()).dumps(),
    })
}

struct Dictionary<'a> {
    d: &'a J,
    strings: Vec<String>,
    locs: std::collections::HashMap<i128, Vec<String>>,
    stacks: std::collections::HashMap<i128, Vec<String>>,
}

fn at(list: &[J], i: i128) -> Option<&J> {
    usize::try_from(i).ok().and_then(|i| list.get(i))
}

impl Dictionary<'_> {
    fn s(&self, i: i128) -> String {
        usize::try_from(i)
            .ok()
            .and_then(|i| self.strings.get(i))
            .cloned()
            .unwrap_or_default()
    }

    fn location(&mut self, i: i128) -> Vec<String> {
        if let Some(f) = self.locs.get(&i) {
            return f.clone();
        }
        let mut frames = Vec::new();
        if let Some(loc) = at(self.d.list("locationTable"), i) {
            let funcs = self.d.list("functionTable");
            for line in loc.list("lines").iter().rev() {
                let name = match at(funcs, int(line, "functionIndex")) {
                    Some(f) => {
                        let n = self.s(int(f, "nameStrindex"));
                        if n.is_empty() {
                            self.s(int(f, "systemNameStrindex"))
                        } else {
                            n
                        }
                    }
                    None => String::new(),
                };
                if !name.is_empty() {
                    frames.push(name.chars().take(MAX_FRAME_CHARS).collect());
                }
            }
            if frames.is_empty() {
                let maps = self.d.list("mappingTable");
                let mi = int(loc, "mappingIndex");
                let file = if mi > 0 {
                    at(maps, mi).map(|m| {
                        let f = self.s(int(m, "filenameStrindex"));
                        f.rsplit('/').next().unwrap_or_default().to_owned()
                    })
                } else {
                    None
                }
                .unwrap_or_default();
                let addr = loc.get("address").and_then(json::py_int).unwrap_or(0);
                frames.push(if file.is_empty() {
                    format!("0x{addr:x}")
                } else {
                    format!("{file}+0x{addr:x}")
                });
            }
        }
        self.locs.insert(i, frames.clone());
        frames
    }

    /// A sample attribute's value (the first of `keys` it has), from the shared attribute table.
    fn sample_attr(&self, sample: &J, keys: &[&str]) -> Option<String> {
        let table = self.d.list("attributeTable");
        for i in ints(sample, "attributeIndices") {
            let Some(kv) = at(table, i) else { continue };
            let key = self.s(int(kv, "keyStrindex"));
            if keys.contains(&key.as_str())
                && let Some(v) = value(kv.get("value"), &self.strings).filter(|v| !v.is_empty())
            {
                return Some(v);
            }
        }
        None
    }

    fn stack(&mut self, i: i128) -> Vec<String> {
        if let Some(f) = self.stacks.get(&i) {
            return f.clone();
        }
        let mut frames = Vec::new();
        if let Some(st) = at(self.d.list("stackTable"), i) {
            for li in ints(st, "locationIndices").into_iter().rev() {
                frames.extend(self.location(li));
            }
        }
        if frames.len() > MAX_FRAMES {
            let tail = frames.split_off(frames.len() - (MAX_FRAMES - 1));
            frames = std::iter::once("[truncated]".to_owned()).chain(tail).collect();
        }
        self.stacks.insert(i, frames.clone());
        frames
    }
}

/// Samples refused for their time.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Refused {
    /// Older than the retention.
    pub old: i128,
    /// Too far ahead.
    pub future: i128,
}

/// -> (`{resourceProfileRows: [{resource, rows}]}`, samples kept, samples refused, why).
#[must_use]
pub fn to_rows(req: &J, now_ns: i128, oldest_ns: i128, newest_ns: i128) -> (J, i128, i128, Refused) {
    let empty = J::Obj(Obj::default());
    let mut d = Dictionary {
        d: req.get("dictionary").unwrap_or(&empty),
        strings: Vec::new(),
        locs: std::collections::HashMap::new(),
        stacks: std::collections::HashMap::new(),
    };
    d.strings =
        d.d.list("stringTable")
            .iter()
            .map(|s| s.as_str().unwrap_or_default().to_owned())
            .collect();
    let mut out = Vec::new();
    let (mut kept, mut refused, mut why) = (0i128, 0i128, Refused::default());
    for rp in req.list("resourceProfiles") {
        let mut attrs: Vec<(String, Option<String>)> = Vec::new();
        for kv in rp.get("resource").map_or(&[][..], |r| r.list("attributes")) {
            let k = kv.get("key").and_then(J::as_str).unwrap_or_default();
            let key = if k.is_empty() {
                d.s(int(kv, "keyStrindex"))
            } else {
                k.to_owned()
            };
            if key.is_empty() || key.starts_with("obs.") {
                continue;
            }
            let v = value(kv.get("value"), &d.strings);
            match attrs.iter_mut().find(|(n, _)| *n == key) {
                Some(slot) => slot.1 = v,
                None => attrs.push((key, v)),
            }
        }
        let get = |k: &str| attrs.iter().find(|(n, _)| n == k).and_then(|(_, v)| v.clone());
        let service = SERVICE_FROM
            .iter()
            .find_map(|k| get(k).filter(|v| !v.is_empty()))
            .unwrap_or_else(|| "unknown".to_owned());
        let mut resource: Vec<(String, String)> = KEEP_RESOURCE
            .iter()
            .filter_map(|k| get(k).map(|v| ((*k).to_owned(), v)))
            .collect();
        match resource.iter_mut().find(|(k, _)| k == "service.name") {
            Some(slot) => slot.1.clone_from(&service),
            None => resource.push(("service.name".into(), service.clone())),
        }
        // (type, minute, frames, GPU device) -> row, in first-seen order.
        #[allow(clippy::type_complexity, reason = "a local grouping key")]
        let mut rows: Vec<(
            (String, i128, Vec<String>, Option<String>),
            (i128, String, i128, i128),
        )> = Vec::new();
        for sp in rp.list("scopeProfiles") {
            for p in sp.list("profiles") {
                let pt = p.get("periodType").unwrap_or(&empty);
                let st = p.get("sampleType").unwrap_or(&empty);
                let ptype = [d.s(int(pt, "typeStrindex")), d.s(int(st, "typeStrindex"))]
                    .into_iter()
                    .find(|s| !s.is_empty())
                    .unwrap_or_else(|| "cpu".to_owned());
                let unit = if int(pt, "typeStrindex") != 0 {
                    d.s(int(pt, "unitStrindex"))
                } else {
                    d.s(int(st, "unitStrindex"))
                };
                let period = int(p, "period");
                let period = if unit == "nanoseconds" && period > 0 {
                    period
                } else {
                    0
                };
                for s in p.list("samples") {
                    let values = ints(s, "values");
                    let stamps = ints(s, "timestampsUnixNano");
                    let count: i128 = if values.is_empty() {
                        if stamps.is_empty() {
                            1
                        } else {
                            stamps.len() as i128
                        }
                    } else {
                        values.iter().sum()
                    };
                    if count <= 0 {
                        continue;
                    }
                    let mut t = stamps
                        .iter()
                        .min()
                        .copied()
                        .unwrap_or_else(|| int(p, "timeUnixNano"));
                    if t == 0 {
                        t = now_ns;
                    }
                    if t < oldest_ns || t > newest_ns {
                        refused += count;
                        if t < oldest_ns {
                            why.old += count;
                        } else {
                            why.future += count;
                        }
                        continue;
                    }
                    let frames = d.stack(int(s, "stackIndex"));
                    if frames.is_empty() {
                        continue;
                    }
                    let minute = t - t.rem_euclid(60_000_000_000);
                    let device = d.sample_attr(s, &GPU_DEVICE_FROM);
                    let key = (ptype.clone(), minute, frames, device);
                    match rows.iter_mut().find(|(k, _)| *k == key) {
                        Some((_, row)) => {
                            row.0 = row.0.min(t);
                            row.2 += count;
                            row.3 += count * period;
                        }
                        None => rows.push((key, (t, ptype.clone(), count, count * period))),
                    }
                    kept += count;
                }
            }
        }
        // One resource entry per GPU device (none for CPU samples): the device is a resource attribute.
        let mut devices: Vec<Option<String>> = Vec::new();
        for ((_, _, _, dev), _) in &rows {
            if !devices.contains(dev) {
                devices.push(dev.clone());
            }
        }
        for dev in devices {
            let mut attrs = resource.clone();
            if let Some(v) = &dev {
                attrs.push((GPU_DEVICE.to_owned(), v.clone()));
            }
            let attrs_j: Vec<J> = attrs
                .into_iter()
                .map(|(k, v)| {
                    J::Obj(Obj(vec![
                        ("key".into(), J::Str(k)),
                        (
                            "value".into(),
                            J::Obj(Obj(vec![("stringValue".into(), J::Str(v))])),
                        ),
                    ]))
                })
                .collect();
            let rows_j: Vec<J> = rows
                .iter()
                .filter(|((_, _, _, d), _)| *d == dev)
                .map(|((_, _, frames, _), (t, ty, value, weight))| {
                    J::Obj(Obj(vec![
                        ("t".into(), J::Str(t.to_string())),
                        ("type".into(), J::Str(ty.clone())),
                        ("value".into(), J::Int(value.to_string())),
                        ("weight_ns".into(), J::Str(weight.to_string())),
                        (
                            "frames".into(),
                            J::Arr(frames.iter().cloned().map(J::Str).collect()),
                        ),
                    ]))
                })
                .collect();
            out.push(J::Obj(Obj(vec![
                (
                    "resource".into(),
                    J::Obj(Obj(vec![("attributes".into(), J::Arr(attrs_j))])),
                ),
                ("rows".into(), J::Arr(rows_j)),
            ])));
        }
    }
    (J::Obj(Obj(vec![(TOP.into(), J::Arr(out))])), kept, refused, why)
}

fn line(obj: &J) -> Vec<u8> {
    let mut s = obj.dumps();
    s.push('\n');
    s.into_bytes()
}

/// Newline-terminated documents, each at most `max_bytes`: by resource, then batches of rows.
#[must_use]
pub fn to_records(doc: &J, max_bytes: usize) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let wrap = |res: J| J::Obj(Obj(vec![(TOP.into(), J::Arr(vec![res]))]));
    for res in doc.list(TOP) {
        let one = line(&wrap(res.clone()));
        if one.len() <= max_bytes {
            out.push(one);
            continue;
        }
        let resource = res.get("resource").cloned().unwrap_or(J::Null);
        let shell = |rows: Vec<J>| {
            wrap(J::Obj(Obj(vec![
                ("resource".into(), resource.clone()),
                ("rows".into(), J::Arr(rows)),
            ])))
        };
        let base = line(&shell(Vec::new())).len();
        let mut batch = Vec::new();
        let mut size = base;
        for row in res.list("rows") {
            let n = row.dumps().len() + 1;
            if base + n > max_bytes {
                continue;
            }
            if !batch.is_empty() && size + n > max_bytes {
                out.push(line(&shell(std::mem::take(&mut batch))));
                size = base;
            }
            batch.push(row.clone());
            size += n;
        }
        if !batch.is_empty() {
            out.push(line(&shell(batch)));
        }
    }
    out
}

/// `POST /v1/profiles`: rows on the tenant's profiles stream, metered like the other signals.
pub async fn accept(tenant: &str, body: &[u8], ctype: &str, deps: &mut Deps<'_>) -> Result<Value, HttpError> {
    let req = parse(body, ctype)?;
    let now = deps.now;
    let (days, ahead) = (deps.config.retention_days, deps.config.max_future_s);
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        reason = "as Python"
    )]
    let (now_ns, oldest, newest) = (
        (now * 1e9) as i128,
        ((now - (days * 86400) as f64) * 1e9) as i128,
        ((now + ahead as f64) * 1e9) as i128,
    );
    let (doc, kept, rejected, why) = to_rows(&req, now_ns, oldest, newest);
    let records = to_records(&doc, crate::otlp::MAX_RECORD_BYTES);
    let as_u64 = |x: i128| u64::try_from(x).unwrap_or(u64::MAX);
    let out = crate::store(
        tenant,
        "profiles",
        records,
        as_u64(kept),
        0,
        as_u64(rejected),
        deps,
    )
    .await?;
    let mut message = String::new();
    if rejected > 0 {
        let mut parts = Vec::new();
        if why.old > 0 {
            parts.push(format!("{} older than {days} days", why.old));
        }
        if why.future > 0 {
            parts.push(format!(
                "{} more than {} minutes in the future (check the sender's clock)",
                why.future,
                ahead.div_euclid(60)
            ));
        }
        message = format!("{rejected} samples not accepted: {}", parts.join("; "));
    }
    let mut log = json!({"tenant": tenant, "signal": "profiles", "records": out.records, "bytes": out.bytes, "items": kept as i64});
    if rejected > 0 {
        log["rejected"] = json!(rejected as i64);
    }
    println!("{log}");
    let out_type = if ctype == "application/x-protobuf" {
        ctype
    } else {
        "application/json"
    };
    if out_type == "application/x-protobuf" {
        let mut msg = Vec::new();
        if rejected > 0 {
            let mut inner = vec![0x08];
            crate::varint(as_u64(rejected), &mut inner);
            if !message.is_empty() {
                inner.push(0x12);
                crate::varint(message.len() as u64, &mut inner);
                inner.extend_from_slice(message.as_bytes());
            }
            msg.push(0x0a);
            crate::varint(inner.len() as u64, &mut msg);
            msg.extend(inner);
        }
        return Ok(json!({"statusCode": 200, "headers": {"Content-Type": out_type},
                         "body": base64::engine::general_purpose::STANDARD.encode(msg), "isBase64Encoded": true}));
    }
    let body = if rejected > 0 {
        let mut p = Obj::default();
        p.set("rejectedProfiles", J::Str(rejected.to_string()));
        if !message.is_empty() {
            p.set("errorMessage", J::Str(message));
        }
        J::Obj(Obj(vec![("partialSuccess".into(), J::Obj(p))])).dumps_spaced()
    } else {
        "{}".to_owned()
    };
    Ok(json!({"statusCode": 200, "headers": {"Content-Type": out_type}, "body": body}))
}
