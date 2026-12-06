//! The write-ahead log: each accepted request is one object in an S3 Express One Zone bucket
//! (`wal/<tenant>/<signal>/<ms>-<id>`), and the merger joins a tenant's objects of one signal and
//! hour into one `_incoming/tenant=<T>/<signal>/dt=<day>/hour=<HH>/` file in the data bucket, as
//! Firehose writes them (the records back to back), once the oldest has waited `buffer_s` or they
//! reach `max_bytes`; then deletes them.
//!
//! A crash after a file is written and before its objects are deleted writes them again on the next
//! pass under another name (at least once, as Firehose). The name is a hash of the objects it holds,
//! so a retry of the same set overwrites the same file.

use std::sync::Arc;

use async_trait::async_trait;
use futures::{StreamExt as _, TryStreamExt as _};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};
use sha2::Digest as _;

use crate::Wal;

/// Where WAL objects live in the WAL bucket.
pub const PREFIX: &str = "wal/";
/// Firehose's buffer size: one `_incoming/` file holds at most this much.
pub const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;

/// A WAL object's key -> (tenant, signal, epoch ms, id).
#[must_use]
pub fn parse_key(key: &str) -> Option<(&str, &str, i64, &str)> {
    let rest = key.strip_prefix(PREFIX)?;
    let mut parts = rest.splitn(3, '/');
    let (tenant, signal, name) = (parts.next()?, parts.next()?, parts.next()?);
    let (ms, id) = name.split_once('-')?;
    if tenant.is_empty() || signal.is_empty() || id.is_empty() || name.contains('/') {
        return None;
    }
    Some((tenant, signal, ms.parse().ok()?, id))
}

/// A new WAL object's key.
#[must_use]
pub fn key_for(tenant: &str, signal: &str, now: f64, id: &str) -> String {
    #[allow(clippy::cast_possible_truncation, reason = "epoch milliseconds")]
    let ms = (now * 1000.0).floor() as i64;
    format!("{PREFIX}{tenant}/{signal}/{ms:013}-{id}")
}

/// 16 random hex digits.
#[must_use]
pub fn random_id() -> String {
    use std::io::Read as _;
    let mut b = [0u8; 8];
    if std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut b))
        .is_err()
    {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        b = (n as u64).to_le_bytes();
    }
    crate::pb::hex(&b)
}

/// The WAL in an object store (S3 Express in production).
pub struct StoreWal {
    /// The WAL bucket.
    pub store: Arc<dyn ObjectStore>,
}

#[async_trait]
impl Wal for StoreWal {
    async fn put(&self, tenant: &str, signal: &str, body: Vec<u8>, now: f64) -> Result<(), String> {
        let key = key_for(tenant, signal, now, &random_id());
        self.store
            .put(&Path::from(key), PutPayload::from(body))
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

/// One WAL object waiting to be merged.
#[derive(Debug, Clone)]
pub struct Pending {
    /// Its key.
    pub key: String,
    /// When it was written (epoch ms).
    pub ms: i64,
    /// Its size.
    pub size: u64,
}

/// What a pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Merged {
    /// `_incoming/` files written.
    pub files: usize,
    /// WAL objects merged (and deleted).
    pub objects: usize,
    /// Their bytes.
    pub bytes: u64,
    /// WAL objects still waiting.
    pub waiting: usize,
}

fn hour_of(ms: i64) -> (String, String) {
    let t = chrono::DateTime::from_timestamp_millis(ms).unwrap_or_default();
    (t.format("%Y-%m-%d").to_string(), t.format("%H").to_string())
}

/// The `_incoming/` key for a set of WAL objects (sorted; the first gives the file's time).
#[must_use]
pub fn incoming_key(tenant: &str, signal: &str, objects: &[Pending]) -> String {
    let first = objects.first().map_or(0, |o| o.ms);
    let (day, hour) = hour_of(first);
    let stamp = chrono::DateTime::from_timestamp_millis(first)
        .unwrap_or_default()
        .format("%Y-%m-%d-%H-%M-%S");
    let mut h = sha2::Sha256::new();
    for o in objects {
        h.update(o.key.as_bytes());
        h.update(b"\n");
    }
    let digest = crate::pb::hex(&h.finalize()[..8]);
    format!("_incoming/tenant={tenant}/{signal}/dt={day}/hour={hour}/wal-{stamp}-{digest}.json.gz")
}

/// Lists the WAL, grouped by (tenant, signal, hour), oldest first within each group.
pub async fn pending(wal: &dyn ObjectStore) -> Result<Vec<((String, String, String), Vec<Pending>)>, String> {
    let metas: Vec<_> = wal
        .list(Some(&Path::from(PREFIX)))
        .try_collect()
        .await
        .map_err(|e| e.to_string())?;
    let mut groups: Vec<((String, String, String), Vec<Pending>)> = Vec::new();
    for m in metas {
        let key = m.location.to_string();
        let Some((tenant, signal, ms, _)) = parse_key(&key) else {
            continue;
        };
        let (day, hour) = hour_of(ms);
        let g = (tenant.to_owned(), signal.to_owned(), format!("{day}/{hour}"));
        let p = Pending {
            key: key.clone(),
            ms,
            size: m.size,
        };
        match groups.iter_mut().find(|(k, _)| *k == g) {
            Some((_, v)) => v.push(p),
            None => groups.push((g, vec![p])),
        }
    }
    for (_, v) in &mut groups {
        v.sort_by(|a, b| (a.ms, &a.key).cmp(&(b.ms, &b.key)));
    }
    groups.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(groups)
}

/// Splits a group into files of at most `max_bytes` (an object bigger than that is a file alone).
#[must_use]
pub fn chunks(objects: &[Pending], max_bytes: u64) -> Vec<Vec<Pending>> {
    let mut out: Vec<Vec<Pending>> = Vec::new();
    let mut size = 0;
    for o in objects {
        if out.is_empty() || (size + o.size > max_bytes && !out.last().is_some_and(Vec::is_empty)) {
            out.push(Vec::new());
            size = 0;
        }
        size += o.size;
        if let Some(last) = out.last_mut() {
            last.push(o.clone());
        }
    }
    out
}

/// One merge pass: every group whose oldest object has waited `buffer_s(tenant)` seconds, or
/// that holds `max_bytes`, becomes `_incoming/` files (all groups when `flush_all`).
pub async fn merge_pass(
    wal: &dyn ObjectStore,
    data: &dyn ObjectStore,
    now: f64,
    buffer_s: &(dyn Fn(&str) -> f64 + Sync),
    max_bytes: u64,
    flush_all: bool,
) -> Result<Merged, String> {
    let mut out = Merged::default();
    for ((tenant, signal, _), objects) in pending(wal).await? {
        let oldest = objects.first().map_or(0, |o| o.ms);
        let total: u64 = objects.iter().map(|o| o.size).sum();
        #[allow(clippy::cast_precision_loss, reason = "milliseconds")]
        let waited = now - oldest as f64 / 1000.0;
        if !(flush_all || waited >= buffer_s(&tenant) || total >= max_bytes) {
            out.waiting += objects.len();
            continue;
        }
        for chunk in chunks(&objects, max_bytes) {
            let parts: Vec<bytes::Bytes> = futures::stream::iter(
                chunk
                    .iter()
                    .map(|o| async move { wal.get(&Path::from(o.key.as_str())).await?.bytes().await }),
            )
            .buffered(32)
            .try_collect()
            .await
            .map_err(|e| e.to_string())?;
            let body: Vec<u8> = parts.concat();
            let n = body.len() as u64;
            data.put(
                &Path::from(incoming_key(&tenant, &signal, &chunk)),
                PutPayload::from(body),
            )
            .await
            .map_err(|e| e.to_string())?;
            let paths: Vec<object_store::Result<Path>> =
                chunk.iter().map(|o| Ok(Path::from(o.key.clone()))).collect();
            let keys = futures::stream::iter(paths).boxed();
            let deleted: Vec<_> = wal.delete_stream(keys).collect().await;
            if deleted.iter().any(Result::is_err) {
                // Bulk delete refused (or partly): one at a time. What still fails is merged again
                // on the next pass (at least once); say so.
                for o in &chunk {
                    if let Err(e) = wal.delete(&Path::from(o.key.as_str())).await
                        && !matches!(e, object_store::Error::NotFound { .. })
                    {
                        println!(
                            "{}",
                            serde_json::json!({"wal_delete_failed": o.key, "error": e.to_string()})
                        );
                    }
                }
            }
            out.files += 1;
            out.objects += chunk.len();
            out.bytes += n;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn merges_like_firehose() {
        let wal = InMemory::new();
        let data = InMemory::new();
        let w = StoreWal {
            store: Arc::new(InMemory::new()),
        };
        drop(w);
        let t0 = 1_790_452_800.0; // 2026-09-26 20:00:00 UTC
        for (i, body) in [b"a\n".to_vec(), b"b\n".to_vec(), b"c\n".to_vec()]
            .into_iter()
            .enumerate()
        {
            let key = key_for("acme", "logs", t0 + i as f64, &format!("{i:016x}"));
            wal.put(&Path::from(key), PutPayload::from(body)).await.unwrap();
        }
        // Not yet: the oldest has waited 10 s of 30.
        let m = merge_pass(&wal, &data, t0 + 10.0, &|_| 30.0, MAX_FILE_BYTES, false)
            .await
            .unwrap();
        assert_eq!((m.files, m.waiting), (0, 3));
        let m = merge_pass(&wal, &data, t0 + 31.0, &|_| 30.0, MAX_FILE_BYTES, false)
            .await
            .unwrap();
        assert_eq!((m.files, m.objects, m.bytes), (1, 3, 6));
        let files: Vec<_> = data.list(None).try_collect().await.unwrap();
        assert_eq!(files.len(), 1);
        let key = files[0].location.to_string();
        assert!(
            key.starts_with("_incoming/tenant=acme/logs/dt=2026-09-26/hour=20/wal-2026-09-26-20-00-00-"),
            "{key}"
        );
        let body = data.get(&files[0].location).await.unwrap().bytes().await.unwrap();
        assert_eq!(&body[..], b"a\nb\nc\n");
        assert!(pending(&wal).await.unwrap().is_empty());
    }

    #[test]
    fn splits_at_the_size_limit() {
        let p = |ms, size| Pending {
            key: format!("k{ms}"),
            ms,
            size,
        };
        let c = chunks(&[p(1, 40), p(2, 40), p(3, 100), p(4, 10)], 64);
        assert_eq!(c.iter().map(Vec::len).collect::<Vec<_>>(), vec![1, 1, 1, 1]);
        let c = chunks(&[p(1, 20), p(2, 20), p(3, 30)], 64);
        assert_eq!(c.iter().map(Vec::len).collect::<Vec<_>>(), vec![2, 1]);
    }
}
