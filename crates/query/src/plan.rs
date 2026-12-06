//! Which files each worker reads: the files a lookup found, split into chunks of similar cost, as the
//! current engine does (its `plan_chunks`): a file costs its size plus a fixed amount for opening it,
//! the biggest files are placed first, each into the cheapest chunk so far. A file bigger than one
//! worker's share is first cut into byte ranges of about that share (Oodle's row-group tasks: each
//! range reads the row groups whose middle falls in it), so no single file holds up a query.

use serde::{Deserialize, Serialize};

/// One file to read, as the index lookup returns it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct FileRef {
    /// Where it is: `s3://bucket/key` or a local path.
    pub file_path: String,
    /// Its size in bytes.
    #[serde(default)]
    pub size_bytes: u64,
    /// `parquet` (compacted) or `raw` (the fast lane's copy of a file not compacted yet).
    #[serde(default = "parquet")]
    pub kind: String,
    /// Earliest row time (ISO 8601).
    #[serde(default)]
    pub min_ts: String,
    /// Latest row time (ISO 8601).
    #[serde(default)]
    pub max_ts: String,
    /// Only the row groups whose middle falls in this byte range (a big file shared by workers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<(u64, u64)>,
    /// Only these row groups (the index ruled the others out); `row_group_count` is the file's total.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_groups: Option<Vec<usize>>,
    /// The file's number of row groups (set with `row_groups`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_group_count: Option<usize>,
}

impl FileRef {
    /// Bytes this reference reads: its range, else the whole file.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        let whole = self.range.map_or(self.size_bytes, |(a, b)| b.saturating_sub(a));
        match (&self.row_groups, self.row_group_count) {
            (Some(keep), Some(n)) if n > 0 => whole * keep.len() as u64 / n as u64,
            _ => whole,
        }
    }
}

fn parquet() -> String {
    "parquet".to_owned()
}

/// Bytes one worker should read (the current engine's default).
pub const TARGET_BYTES_PER_WORKER: u64 = 64 * 1024 * 1024;
/// What opening a file costs, in bytes read (footer and column-chunk requests).
pub const FILE_COST_BYTES: u64 = 1024 * 1024;

fn unique(files: &[FileRef]) -> Vec<FileRef> {
    let mut unique: Vec<FileRef> = Vec::new();
    for f in files {
        if !unique.iter().any(|u| u.file_path == f.file_path) {
            unique.push(f.clone());
        }
    }
    unique
}

/// For counters (`Compiled::contiguous`): at most `max_workers` chunks that are each a run of files
/// in time order (by `min_ts`), cut at about equal costs, and only where no earlier file reaches
/// past the next file's start, so chunks cover separate stretches of time (a series' rise between
/// two chunks is then added once, when merging in chunk order). Files are never split.
#[must_use]
pub fn plan_chunks_contiguous(files: &[FileRef], max_workers: usize, target_bytes: u64) -> Vec<Vec<FileRef>> {
    let mut files = unique(files);
    if files.is_empty() {
        return vec![];
    }
    let cost = |f: &FileRef| f.bytes() + FILE_COST_BYTES;
    let total: u64 = files.iter().map(cost).sum();
    let by_size = usize::try_from(total.div_ceil(target_bytes.max(1))).unwrap_or(usize::MAX);
    let n = by_size.max(1).min(max_workers.max(1)).min(files.len());
    files.sort_by(|a, b| (&a.min_ts, &a.file_path).cmp(&(&b.min_ts, &b.file_path)));
    let mut chunks: Vec<Vec<FileRef>> = vec![Vec::new()];
    let (mut size, mut reach): (u64, Option<String>) = (0, None);
    for f in files {
        let end = if f.max_ts.is_empty() {
            f.min_ts.clone()
        } else {
            f.max_ts.clone()
        };
        let due = u128::from(size) * u128::from(u64::try_from(n).unwrap_or(1))
            >= u128::from(total) * (chunks.len() as u128);
        let current_has_files = chunks.last().is_some_and(|c| !c.is_empty());
        if current_has_files && due && chunks.len() < n && reach.as_ref().is_some_and(|r| f.min_ts > *r) {
            chunks.push(Vec::new());
        }
        size += cost(&f);
        reach = Some(reach.map_or(end.clone(), |r| r.max(end)));
        if let Some(c) = chunks.last_mut() {
            c.push(f);
        }
    }
    chunks
}

/// Splits files into at most `max_workers` chunks of similar cost (each file once).
#[must_use]
pub fn plan_chunks(files: &[FileRef], max_workers: usize, target_bytes: u64) -> Vec<Vec<FileRef>> {
    let unique = unique(files);
    if unique.is_empty() {
        return vec![];
    }
    let target = target_bytes.max(1);
    let mut pieces: Vec<FileRef> = Vec::new();
    for f in unique {
        let n = f.size_bytes.div_ceil(target);
        if f.range.is_some() || f.row_groups.is_some() || n <= 1 {
            pieces.push(f);
            continue;
        }
        for i in 0..n {
            let (a, b) = (f.size_bytes * i / n, f.size_bytes * (i + 1) / n);
            pieces.push(FileRef {
                range: Some((a, b)),
                ..f.clone()
            });
        }
    }
    let cost = |f: &FileRef| f.bytes() + FILE_COST_BYTES;
    pieces.sort_by_key(|f| std::cmp::Reverse(cost(f)));
    let total: u64 = pieces.iter().map(cost).sum();
    let by_size = usize::try_from(total.div_ceil(target)).unwrap_or(usize::MAX);
    let n = by_size.max(1).min(max_workers.max(1)).min(pieces.len());
    let mut bins: Vec<(u64, Vec<FileRef>)> = vec![(0, Vec::new()); n];
    for f in pieces {
        if let Some(b) = bins.iter_mut().min_by_key(|b| b.0) {
            b.0 += cost(&f);
            b.1.push(f);
        }
    }
    bins.into_iter().map(|b| b.1).filter(|c| !c.is_empty()).collect()
}

#[cfg(test)]
mod tests {
    /// The tests' sizes are for 256 MiB per worker.
    const T256: u64 = 256 * 1024 * 1024;

    use super::*;

    fn file(name: &str, mb: u64) -> FileRef {
        FileRef {
            file_path: name.into(),
            size_bytes: mb * 1024 * 1024,
            kind: "parquet".into(),
            min_ts: String::new(),
            max_ts: String::new(),
            range: None,
            row_groups: None,
            row_group_count: None,
        }
    }

    #[test]
    fn splits_by_size_and_balances() {
        let files: Vec<FileRef> = (0..10).map(|i| file(&format!("f{i}"), 100)).collect();
        let chunks = plan_chunks(&files, 64, T256);
        assert_eq!(chunks.len(), 4); // 10 x 101 MB / 256 MB
        let sizes: Vec<usize> = chunks.iter().map(Vec::len).collect();
        assert!(sizes.iter().all(|&n| (2..=3).contains(&n)), "{sizes:?}");
        assert_eq!(chunks.iter().map(Vec::len).sum::<usize>(), 10);
    }

    #[test]
    fn caps_workers_and_drops_duplicates() {
        let mut files: Vec<FileRef> = (0..100).map(|i| file(&format!("f{i}"), 100)).collect();
        files.push(file("f0", 100));
        let chunks = plan_chunks(&files, 8, T256);
        assert_eq!(chunks.len(), 8);
        assert_eq!(chunks.iter().map(Vec::len).sum::<usize>(), 100);
        assert!(plan_chunks(&[], 8, T256).is_empty());
    }

    #[test]
    fn a_big_file_is_shared_by_byte_ranges() {
        let chunks = plan_chunks(&[file("big", 1000)], 64, T256);
        assert_eq!(chunks.len(), 4);
        let mut ranges: Vec<(u64, u64)> = chunks.iter().flatten().map(|f| f.range.unwrap()).collect();
        ranges.sort_unstable();
        assert_eq!(ranges.first().unwrap().0, 0);
        assert_eq!(ranges.last().unwrap().1, 1000 * 1024 * 1024);
        assert!(
            ranges.windows(2).all(|w| w[0].1 == w[1].0),
            "ranges must tile the file: {ranges:?}"
        );
    }
}
