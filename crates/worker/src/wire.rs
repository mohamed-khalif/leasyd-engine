//! How a worker's answer travels back to the coordinator (Oodle's design): as Arrow IPC (compact,
//! typed, zstd-compressed), inline in the Lambda response, or, when that would pass Lambda's 6 MB
//! response limit, as an object in S3 whose location the response carries instead.

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::ipc::CompressionType;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use leasyd_query::{Partial, QueryError};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use serde::{Deserialize, Serialize};

/// Largest inline answer (Lambda responses are capped at 6 MB; leave room for the JSON around it).
pub const MAX_INLINE_BYTES: usize = 5_500_000;

/// A worker's answer as Arrow: the main result and the percentile histograms.
#[derive(Debug, Clone)]
pub struct Output {
    /// The main result's columns (also when there are no rows).
    pub schema: SchemaRef,
    /// The main result.
    pub main: Vec<RecordBatch>,
    /// Per percentile aggregate (by index): rows of `g0.., b, n`.
    pub histograms: Vec<(usize, SchemaRef, Vec<RecordBatch>)>,
    /// The worker had more rows than it may return.
    pub truncated: bool,
    /// Counters: each cumulative series' first and last point (see `leasyd_query::counters`).
    pub edges: Option<(SchemaRef, Vec<RecordBatch>)>,
}

/// What a worker Lambda returns.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct Reply {
    /// The main result as base64 Arrow IPC (absent when `location` is set).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main: Option<String>,
    /// Histograms as base64 Arrow IPC, by aggregate index.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub histograms: Vec<(usize, String)>,
    /// Counters' edges as base64 Arrow IPC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edges: Option<String>,
    /// The worker had more rows than it may return.
    #[serde(default)]
    pub truncated: bool,
    /// Files answered from the result cache.
    #[serde(default)]
    pub cache_hits: usize,
    /// Files worked out.
    #[serde(default)]
    pub cache_misses: usize,
    /// Where the whole reply is stored instead (`s3://bucket/key`), when it was too big to return.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
}

fn err(e: impl std::fmt::Display) -> QueryError {
    QueryError::Engine(e.to_string())
}

fn ipc(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<String, QueryError> {
    let opts = IpcWriteOptions::default()
        .try_with_compression(Some(CompressionType::ZSTD))
        .map_err(err)?;
    let mut buf = Vec::new();
    let mut w = StreamWriter::try_new_with_options(&mut buf, schema, opts).map_err(err)?;
    for b in batches {
        w.write(b).map_err(err)?;
    }
    w.finish().map_err(err)?;
    drop(w);
    Ok(STANDARD.encode(buf))
}

fn from_ipc(text: &str) -> Result<(SchemaRef, Vec<RecordBatch>), QueryError> {
    let bytes = STANDARD.decode(text).map_err(err)?;
    let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None).map_err(err)?;
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<_>, _>>().map_err(err)?;
    Ok((schema, batches))
}

impl Output {
    /// The answer as the JSON rows the merge works with.
    #[must_use]
    pub fn to_partial(&self) -> Partial {
        Partial {
            columns: self.schema.fields().iter().map(|f| f.name().clone()).collect(),
            rows: crate::json::rows(&self.main),
            histograms: self
                .histograms
                .iter()
                .map(|(i, _, b)| (*i, crate::json::rows(b)))
                .collect(),
            truncated: self.truncated,
            edges: self.edges.as_ref().map(|(s, b)| {
                (
                    s.fields().iter().map(|f| f.name().clone()).collect(),
                    crate::json::rows(b),
                )
            }),
            ..Partial::default()
        }
    }

    /// The answer as a reply (inline Arrow IPC).
    pub fn to_reply(&self) -> Result<Reply, QueryError> {
        Ok(Reply {
            main: Some(ipc(&self.schema, &self.main)?),
            histograms: self
                .histograms
                .iter()
                .map(|(i, s, b)| Ok((*i, ipc(s, b)?)))
                .collect::<Result<_, QueryError>>()?,
            edges: self.edges.as_ref().map(|(s, b)| ipc(s, b)).transpose()?,
            truncated: self.truncated,
            ..Reply::default()
        })
    }
}

impl Reply {
    /// The reply as Arrow again.
    pub fn to_output(&self) -> Result<Output, QueryError> {
        let (schema, main) = match &self.main {
            Some(text) => from_ipc(text)?,
            None => (Arc::new(arrow::datatypes::Schema::empty()), Vec::new()),
        };
        let histograms = self
            .histograms
            .iter()
            .map(|(i, text)| from_ipc(text).map(|(s, b)| (*i, s, b)))
            .collect::<Result<_, _>>()?;
        let edges = self.edges.as_deref().map(from_ipc).transpose()?;
        Ok(Output {
            schema,
            main,
            histograms,
            truncated: self.truncated,
            edges,
        })
    }

    /// A reply small enough to return: this one, or (when bigger than `MAX_INLINE_BYTES`) one pointing
    /// at a copy of it put in `store` under `key`, at `base` + `/` + `key`.
    pub async fn fit(self, store: &dyn ObjectStore, base: &str, key: &str) -> Result<Reply, QueryError> {
        self.fit_under(MAX_INLINE_BYTES, store, base, key).await
    }

    /// `fit` with another size limit.
    pub async fn fit_under(
        self,
        limit: usize,
        store: &dyn ObjectStore,
        base: &str,
        key: &str,
    ) -> Result<Reply, QueryError> {
        let body = serde_json::to_vec(&self).map_err(err)?;
        if body.len() <= limit {
            return Ok(self);
        }
        store
            .put(&Path::from(key), PutPayload::from(body))
            .await
            .map_err(err)?;
        Ok(Reply {
            location: Some(format!("{base}/{key}")),
            ..Reply::default()
        })
    }

    /// The full reply: this one, or the one stored at its location (then deleted).
    pub async fn resolve(self, store: &dyn ObjectStore, base: &str) -> Result<Reply, QueryError> {
        let Some(loc) = self.location else { return Ok(self) };
        let key = loc
            .strip_prefix(&format!("{base}/"))
            .ok_or_else(|| err(format!("unexpected location {loc}")))?;
        let path = Path::from(key);
        let bytes = store.get(&path).await.map_err(err)?.bytes().await.map_err(err)?;
        let _ = store.delete(&path).await; // the bucket's lifecycle rule removes it otherwise
        serde_json::from_slice(&bytes).map_err(err)
    }
}
