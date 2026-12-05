//! A query worker: runs one query's SQL over its share of the files with `DataFusion` and returns a
//! partial answer for the coordinator to merge. The same code runs on Lambda or anywhere else; it
//! only needs the files' locations.
//!
//! The files are read with the table's own schema (`leasyd-schema`), so an older file that lacks a
//! newer column (e.g. the AI agent columns of spans) reads that column as null.

pub mod json;

use std::sync::Arc;

use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::prelude::{SessionConfig, SessionContext};
use leasyd_query::compile::MAX_ROWS;
use leasyd_query::{Compiled, Partial, QueryError};
use leasyd_schema::Signal;

/// One worker's job: a compiled query over some files of one table.
#[derive(Debug, Clone)]
pub struct Task {
    /// The table the files belong to.
    pub signal: Signal,
    /// The files: local paths or `s3://` URLs.
    pub files: Vec<String>,
    /// The query.
    pub compiled: Compiled,
}

fn engine(e: impl std::fmt::Display) -> QueryError {
    QueryError::Engine(e.to_string())
}

/// Runs a task.
pub async fn run(task: &Task) -> Result<Partial, QueryError> {
    let config = SessionConfig::new().with_target_partitions(4);
    let ctx = SessionContext::new_with_config(config);
    let urls = task
        .files
        .iter()
        .map(ListingTableUrl::parse)
        .collect::<Result<Vec<_>, _>>()
        .map_err(engine)?;
    let options = ListingOptions::new(Arc::new(ParquetFormat::default())).with_file_extension("");
    let table = ListingTable::try_new(
        ListingTableConfig::new_with_multi_paths(urls)
            .with_listing_options(options)
            .with_schema(task.signal.schema()),
    )
    .map_err(engine)?;
    ctx.register_table("t", Arc::new(table)).map_err(engine)?;

    let df = ctx.sql(&task.compiled.sql).await.map_err(engine)?;
    let columns: Vec<String> = df.schema().fields().iter().map(|f| f.name().clone()).collect();
    let mut rows = json::rows(
        &df.limit(0, Some(MAX_ROWS + 1))
            .map_err(engine)?
            .collect()
            .await
            .map_err(engine)?,
    );
    let truncated = rows.len() > MAX_ROWS;
    rows.truncate(MAX_ROWS);

    let mut histograms = Vec::new();
    for (i, sql) in &task.compiled.histograms {
        let batches = ctx
            .sql(sql)
            .await
            .map_err(engine)?
            .collect()
            .await
            .map_err(engine)?;
        histograms.push((*i, json::rows(&batches)));
    }
    Ok(Partial {
        columns,
        rows,
        histograms,
        truncated,
    })
}
