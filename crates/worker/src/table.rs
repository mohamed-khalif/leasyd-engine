//! The table a worker queries: exactly the files (or byte ranges of files) it was given.
//!
//! Unlike `DataFusion`'s listing table it never asks the store about a file: the size comes from the
//! catalog, so there is no HEAD request per file. Each file's footer is fetched in one request
//! (`FOOTER_HINT` covers footer and metadata). A byte range reads the row groups whose middle falls
//! inside it (Parquet's usual split), so one big file can be shared by several workers. Filters reach
//! the Parquet reader, which skips row groups whose statistics rule them out.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetAccessPlan;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::union::UnionExec;

/// Bytes read from a file's end in its first request: enough for the footer and metadata of the
/// files Leasyd writes, so opening a file costs one request.
pub const FOOTER_HINT: usize = 512 * 1024;

/// One file or byte range to read.
#[derive(Debug, Clone)]
pub struct Part {
    /// `s3://bucket/key`, or an absolute local path.
    pub path: String,
    /// The file's size in bytes.
    pub size: u64,
    /// Only the row groups whose middle is in `[start, end)`.
    pub range: Option<(u64, u64)>,
    /// Only these row groups, of the file's total (the coordinator's index ruled the rest out).
    pub row_groups: Option<(Vec<usize>, usize)>,
}

/// Where a part lives: its store's URL and its path within the store.
fn locate(path: &str) -> (String, String) {
    if let Some(rest) = path.strip_prefix("s3://") {
        let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
        (format!("s3://{bucket}"), key.to_owned())
    } else {
        ("file://".to_owned(), path.trim_start_matches('/').to_owned())
    }
}

/// The parts of one table, with the table's schema.
#[derive(Debug)]
pub struct PartsTable {
    schema: SchemaRef,
    parts: Vec<Part>,
    partitions: usize,
}

impl PartsTable {
    /// A table over these parts, read in up to `partitions` parallel streams.
    #[must_use]
    pub fn new(schema: SchemaRef, parts: Vec<Part>, partitions: usize) -> Self {
        Self {
            schema,
            parts,
            partitions: partitions.max(1),
        }
    }
}

#[async_trait::async_trait]
impl TableProvider for PartsTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        // Inexact: the reader prunes with them, and the filter still runs above it.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // One scan per store (a bucket, or the local disk), each over its parts in parallel groups.
        let mut by_store: BTreeMap<String, Vec<PartitionedFile>> = BTreeMap::new();
        for p in &self.parts {
            let (store, key) = locate(&p.path);
            let file = match p.range {
                Some((start, end)) => PartitionedFile::new_with_range(
                    key,
                    p.size,
                    i64::try_from(start).unwrap_or(i64::MAX),
                    i64::try_from(end).unwrap_or(i64::MAX),
                ),
                None => PartitionedFile::new(key, p.size),
            };
            let file = match &p.row_groups {
                Some((keep, count)) => {
                    let mut plan = ParquetAccessPlan::new_none(*count);
                    for &g in keep.iter().filter(|g| **g < *count) {
                        plan.scan(g);
                    }
                    file.with_extension(plan)
                }
                None => file,
            };
            by_store.entry(store).or_default().push(file);
        }
        let mut plans: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        for (store, files) in by_store {
            let groups: Vec<FileGroup> = split(files, self.partitions)
                .into_iter()
                .map(FileGroup::new)
                .collect();
            let source = ParquetSource::new(Arc::clone(&self.schema)).with_metadata_size_hint(FOOTER_HINT);
            let config = FileScanConfigBuilder::new(ObjectStoreUrl::parse(&store)?, Arc::new(source))
                .with_file_groups(groups)
                .with_projection_indices(projection.map(<[usize]>::to_vec))?
                .with_limit(limit)
                .build();
            plans.push(DataSourceExec::from_data_source(config));
        }
        Ok(match plans.len() {
            0 => {
                let schema = match projection {
                    Some(p) => Arc::new(self.schema.project(p)?),
                    None => Arc::clone(&self.schema),
                };
                Arc::new(EmptyExec::new(schema))
            }
            1 => plans.remove(0),
            _ => UnionExec::try_new(plans)?,
        })
    }
}

/// Up to `n` groups of similar size (largest first, each into the smallest group so far).
fn split(mut files: Vec<PartitionedFile>, n: usize) -> Vec<Vec<PartitionedFile>> {
    let bytes = |f: &PartitionedFile| {
        f.range
            .as_ref()
            .map_or(f.object_meta.size, |r| r.end.abs_diff(r.start))
    };
    files.sort_by_key(|f| std::cmp::Reverse(bytes(f)));
    let mut groups: Vec<(u64, Vec<PartitionedFile>)> = vec![(0, Vec::new()); n.min(files.len()).max(1)];
    for f in files {
        if let Some(g) = groups.iter_mut().min_by_key(|g| g.0) {
            g.0 += bytes(&f);
            g.1.push(f);
        }
    }
    groups
        .into_iter()
        .map(|g| g.1)
        .filter(|g| !g.is_empty())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_map_to_their_store() {
        assert_eq!(
            locate("s3://b/data/x.parquet"),
            ("s3://b".into(), "data/x.parquet".into())
        );
        assert_eq!(
            locate("/tmp/x.parquet"),
            ("file://".into(), "tmp/x.parquet".into())
        );
    }
}
