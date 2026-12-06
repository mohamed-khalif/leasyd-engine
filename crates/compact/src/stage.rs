//! Compaction with bounded memory. Rows are turned into Arrow columns per (service, event hour) group
//! as they are read (`STAGE_ROWS` at a time), each resource's attributes kept once, and every file is
//! written in row-group slices (122,880 rows), its rows put in order through a sort of row numbers.
//! Filters, digests and summaries are gathered on the way. The same files as `compact.compact()`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, MapArray, RecordBatch, StringArray};
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use leasyd_schema::Signal;
use parquet::arrow::ArrowWriter;

use crate::bloom::{self, Bloom, item_digest};
use crate::rows::{Cols, Map, Row};
use crate::write::{ROW_GROUP_ROWS, Written, batch, field_of, iso_us, maps, safe_service, writer_props};
use crate::{Compacted, Options};

/// Rows turned into columns at a time, per group.
pub const STAGE_ROWS: usize = 8192;

/// One group's rows: column batches (resource attributes left empty) and each row's resource.
#[derive(Default)]
struct Group {
    pending: Vec<Row>,
    batches: Vec<(RecordBatch, Vec<u32>)>,
}

/// A compaction in progress.
pub struct Stager<'a> {
    signal: Signal,
    opts: &'a Options,
    batch_id: &'a str,
    attrs: Vec<String>,
    groups: BTreeMap<(String, String, String), Group>,
    resources: Vec<Arc<Map>>,
    resource_ids: HashMap<Arc<Map>, u32>,
    last_resource: Option<(*const Map, u32)>,
    digests: BTreeMap<(String, String), HashSet<[u8; bloom::DIGEST_BYTES]>>,
    shared: HashSet<[u8; 16]>,
    summary_rows: Vec<Row>,
}

fn day_hour(ts_us: i64) -> (String, String) {
    let t = chrono::DateTime::from_timestamp_micros(ts_us).unwrap_or_default();
    (t.format("%Y-%m-%d").to_string(), t.format("%H").to_string())
}

impl<'a> Stager<'a> {
    /// A new compaction.
    #[must_use]
    pub fn new(signal: Signal, opts: &'a Options, batch_id: &'a str) -> Self {
        let attrs = if matches!(signal, Signal::Metrics | Signal::Profiles) {
            Vec::new()
        } else {
            opts.bloom_attributes.clone()
        };
        Self {
            signal,
            opts,
            batch_id,
            attrs,
            groups: BTreeMap::new(),
            resources: Vec::new(),
            resource_ids: HashMap::new(),
            last_resource: None,
            digests: BTreeMap::new(),
            shared: HashSet::new(),
            summary_rows: Vec::new(),
        }
    }

    fn resource_id(&mut self, res: &Arc<Map>) -> u32 {
        if let Some((p, id)) = self.last_resource
            && std::ptr::eq(p, Arc::as_ptr(res))
        {
            return id;
        }
        let id = *self.resource_ids.entry(Arc::clone(res)).or_insert_with(|| {
            self.resources.push(Arc::clone(res));
            u32::try_from(self.resources.len() - 1).unwrap_or(u32::MAX)
        });
        self.last_resource = Some((Arc::as_ptr(res), id));
        id
    }

    /// Takes rows (in arrival order).
    pub fn add(&mut self, rows: impl IntoIterator<Item = Row>) -> Result<(), String> {
        let attrs: Vec<&str> = self.attrs.iter().map(String::as_str).collect();
        let mut full = Vec::new();
        for row in rows {
            let terms = bloom::terms(&row, &attrs);
            if !terms.is_empty() {
                let e = self.digests.entry(day_hour(row.ts_us())).or_default();
                for t in &terms {
                    e.insert(bloom::digest(t));
                }
                if self.opts.one_bloom {
                    self.shared.extend(terms.iter().map(|t| item_digest(t)));
                }
            }
            match (&row.cols, self.signal) {
                // The summaries need every span (without its attributes, events and links) and the
                // browser script's log records.
                (Cols::Span { .. }, _) => self.summary_rows.push(slim_span(&row)),
                (Cols::Log { .. }, _)
                    if row
                        .resource_attributes
                        .iter()
                        .any(|(k, v)| k == "telemetry.sdk.name" && v.as_deref() == Some("leasyd-rum")) =>
                {
                    self.summary_rows.push(row.clone());
                }
                _ => {}
            }
            let (dt, hour) = day_hour(row.ts_us());
            let key = (row.service.to_string(), dt, hour);
            let g = self.groups.entry(key.clone()).or_default();
            g.pending.push(row);
            if g.pending.len() >= STAGE_ROWS {
                full.push(key);
            }
        }
        for key in full {
            self.stage(&key)?;
        }
        Ok(())
    }

    fn stage(&mut self, key: &(String, String, String)) -> Result<(), String> {
        let pending = match self.groups.get_mut(key) {
            Some(g) if !g.pending.is_empty() => std::mem::take(&mut g.pending),
            _ => return Ok(()),
        };
        let ids: Vec<u32> = pending
            .iter()
            .map(|r| self.resource_id(&r.resource_attributes))
            .collect();
        // The resource column is filled when the file is written; here it stays empty.
        let rows: Vec<Row> = pending
            .into_iter()
            .map(|mut r| {
                r.resource_attributes = Arc::default();
                r
            })
            .collect();
        let b = batch(self.signal, &rows)?;
        if let Some(g) = self.groups.get_mut(key) {
            g.batches.push((b, ids));
        }
        Ok(())
    }

    /// Writes the files -> what the compaction made.
    pub fn finish(mut self) -> Result<Compacted, String> {
        let keys: Vec<_> = self.groups.keys().cloned().collect();
        for k in &keys {
            self.stage(k)?;
        }
        let shared = self
            .opts
            .one_bloom
            .then(|| Bloom::from_digests(&self.shared, self.opts.fpp));
        let mut written = Vec::new();
        let groups = std::mem::take(&mut self.groups);
        for ((service, dt, hour), g) in groups {
            written.extend(self.write_group(&service, &dt, &hour, &g.batches, shared.as_ref())?);
        }
        let summaries = crate::summaries::summarize(self.signal, &self.summary_rows, self.batch_id)?;
        let digests = self
            .digests
            .into_iter()
            .map(|(k, set)| {
                let mut ds: Vec<[u8; bloom::DIGEST_BYTES]> = set.into_iter().collect();
                ds.sort_unstable();
                let mut groups: BTreeMap<u8, Vec<u8>> = BTreeMap::new();
                for d in ds {
                    groups.entry(d[8] >> 4).or_default().extend_from_slice(&d);
                }
                (k, groups)
            })
            .collect();
        Ok(Compacted {
            written,
            summaries,
            digests,
        })
    }

    /// One group's files: its rows in order (stable), `max_rows` per file.
    fn write_group(
        &self,
        service: &str,
        dt: &str,
        hour: &str,
        batches: &[(RecordBatch, Vec<u32>)],
        shared: Option<&Bloom>,
    ) -> Result<Vec<Written>, String> {
        let schema = self.signal.schema();
        let ts_col = schema.index_of("ts_unix_nano").map_err(|e| e.to_string())?;
        let key_col = match self.signal {
            Signal::Metrics => Some(schema.index_of("metric_name").map_err(|e| e.to_string())?),
            Signal::Profiles => Some(schema.index_of("profile_type").map_err(|e| e.to_string())?),
            _ => None,
        };
        // (batch, row) of every row, sorted by (name, time); NULL names last.
        let mut order: Vec<(usize, usize)> = batches
            .iter()
            .enumerate()
            .flat_map(|(b, (rb, _))| (0..rb.num_rows()).map(move |r| (b, r)))
            .collect();
        let tss: Vec<_> = batches
            .iter()
            .map(|(rb, _)| rb.column(ts_col).as_primitive::<Int64Type>().clone())
            .collect();
        let names: Vec<Option<StringArray>> = batches
            .iter()
            .map(|(rb, _)| key_col.map(|c| rb.column(c).as_string::<i32>().clone()))
            .collect();
        order.sort_by(|&(ab, ar), &(bb, br)| {
            let name = |b: usize, r: usize| {
                names[b]
                    .as_ref()
                    .and_then(|a| (!a.is_null(r)).then(|| a.value(r)))
            };
            let k = match (name(ab, ar), name(bb, br)) {
                (Some(x), Some(y)) => x.cmp(y),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };
            k.then(tss[ab].value(ar).cmp(&tss[bb].value(br)))
        });
        let res_col = schema
            .index_of("resource_attributes")
            .map_err(|e| e.to_string())?;
        let res_dt = field_of(schema.fields(), "resource_attributes")
            .data_type()
            .clone();
        let mut out = Vec::new();
        for (part, rows) in order.chunks(self.opts.max_rows.max(1)).enumerate() {
            let relpath = format!(
                "dt={dt}/hour={hour}/service={}/part-{}-{part:03}.parquet",
                safe_service(service),
                self.batch_id
            );
            let mut buf = Vec::new();
            let mut w = ArrowWriter::try_new(&mut buf, schema.clone(), Some(writer_props()?))
                .map_err(|e| e.to_string())?;
            let (mut lo, mut hi) = (i64::MAX, i64::MIN);
            let mut terms: HashSet<[u8; 16]> = HashSet::new();
            for slice in rows.chunks(ROW_GROUP_ROWS) {
                let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
                for c in 0..schema.fields().len() {
                    if c == res_col {
                        let maps_iter = slice
                            .iter()
                            .map(|&(b, r)| self.resources[batches[b].1[r] as usize].as_ref());
                        columns.push(maps(&res_dt, maps_iter));
                        continue;
                    }
                    let arrays: Vec<&dyn Array> =
                        batches.iter().map(|(rb, _)| rb.column(c).as_ref()).collect();
                    columns.push(arrow::compute::interleave(&arrays, slice).map_err(|e| e.to_string())?);
                }
                let rb = RecordBatch::try_new(schema.clone(), columns).map_err(|e| e.to_string())?;
                let ts = rb.column(0).as_primitive::<TimestampMicrosecondType>();
                for v in ts.iter().flatten() {
                    lo = lo.min(v);
                    hi = hi.max(v);
                }
                if shared.is_none() {
                    batch_terms(self.signal, &rb, &self.attrs, &mut terms);
                }
                w.write(&rb).map_err(|e| e.to_string())?;
            }
            w.close().map_err(|e| e.to_string())?;
            let bloom = match shared {
                Some(b) => b.clone(),
                None if self.attrs.is_empty() && !matches!(self.signal, Signal::Logs | Signal::Spans) => {
                    Bloom::for_capacity(0, self.opts.fpp)
                }
                None => Bloom::from_digests(&terms, self.opts.fpp),
            };
            out.push(Written {
                service: service.to_owned(),
                dt: dt.to_owned(),
                hour: hour.to_owned(),
                part,
                relpath,
                rows: rows.len(),
                min_ts: iso_us(lo),
                max_ts: iso_us(hi),
                bytes: buf,
                bloom,
            });
        }
        Ok(out)
    }
}

/// A span without what the summaries don't read (its attributes, events, links).
fn slim_span(row: &Row) -> Row {
    let mut r = row.clone();
    if let Cols::Span {
        attributes,
        events,
        links,
        ..
    } = &mut r.cols
    {
        attributes.clear();
        events.clear();
        links.clear();
    }
    r
}

/// The filter terms of a batch's rows (as `bloom::terms` of each row), as digests.
fn batch_terms(signal: Signal, rb: &RecordBatch, attrs: &[String], out: &mut HashSet<[u8; 16]>) {
    if !matches!(signal, Signal::Logs | Signal::Spans) {
        return;
    }
    let col = |name: &str| rb.column_by_name(name).map(|c| c.as_string::<i32>().clone());
    let mut add = |field: &str, v: &str| {
        out.insert(item_digest(&bloom::term(field, v)));
    };
    if let Some(a) = col("trace_id") {
        for v in a.iter().flatten() {
            add("trace_id", v);
        }
    }
    if signal == Signal::Spans
        && let Some(a) = col("session_id")
    {
        for v in a.iter().flatten() {
            add("session_id", v);
        }
    }
    if attrs.is_empty() {
        return;
    }
    let Some(m) = rb
        .column_by_name("attributes")
        .and_then(|c| c.as_any().downcast_ref::<MapArray>())
    else {
        return;
    };
    let keys = m.keys().as_string::<i32>();
    let values = m.values().as_string::<i32>();
    let offsets = m.value_offsets();
    for i in 0..m.len() {
        let (start, end) = (offsets[i] as usize, offsets[i + 1] as usize);
        for a in attrs {
            if let Some(j) = (start..end).find(|&j| keys.value(j) == a)
                && !values.is_null(j)
            {
                add(a, values.value(j));
            }
        }
    }
}
