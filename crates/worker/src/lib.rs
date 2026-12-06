//! A query worker: runs one query's SQL over its share of the files with `DataFusion` and returns a
//! partial answer for the coordinator to merge. The same code runs on Lambda or anywhere else; it
//! only needs the files' locations.
//!
//! The files are read with the table's own schema (`leasyd-schema`), so an older file that lacks a
//! newer column (e.g. the AI agent columns of spans) reads that column as null.
//!
//! Where files live is passed in (`Stores`): `s3://bucket` URLs need a store for that bucket (on AWS,
//! one made with the tenant's read-only credentials, so IAM refuses any other tenant's objects).
//! Local paths need none. Tests use an in-memory store.

pub mod cache;
pub mod duckdb_compat;
pub mod json;
pub mod sql;
pub mod table;
pub mod udf;
pub mod wire;

use std::sync::Arc;

use datafusion::prelude::{SessionConfig, SessionContext};
use leasyd_query::{Compiled, QueryError};
use leasyd_schema::Signal;
pub use table::Part;
pub use wire::{Output, Reply};

/// Object stores by URL (`s3://bucket`), for files that aren't local.
pub type Stores = Vec<(String, Arc<dyn object_store::ObjectStore>)>;

/// What a worker Lambda is sent: the query (each worker compiles it itself) and its files.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct Request {
    /// The tenant whose files these are.
    pub tenant: String,
    /// The query.
    pub query: leasyd_query::Query,
    /// This worker's files.
    pub files: Vec<leasyd_query::FileRef>,
}

/// Handles a worker request: compiles the query and runs it over the request's Parquet files.
/// (Fast-lane entries that point at raw JSON instead of Parquet are not read yet.)
pub async fn handle(req: &Request, stores: &Stores) -> Result<Output, QueryError> {
    let signal = Signal::from_name(&req.query.signal)
        .ok_or_else(|| QueryError::Bad(format!("unknown signal {:?}", req.query.signal)))?;
    let files: Vec<Part> = req
        .files
        .iter()
        .filter(|f| {
            std::path::Path::new(&f.file_path)
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
        })
        .map(|f| Part {
            path: f.file_path.clone(),
            size: f.size_bytes,
            range: f.range,
            row_groups: f.row_groups.clone().zip(f.row_group_count),
        })
        .collect();
    if files.is_empty() {
        let empty = Arc::new(arrow::datatypes::Schema::empty());
        return Ok(Output {
            schema: empty,
            main: vec![],
            histograms: vec![],
            truncated: false,
            edges: None,
        });
    }
    run(
        &Task {
            signal,
            files,
            compiled: leasyd_query::compile(&req.query)?,
        },
        stores,
    )
    .await
}

/// An answer with no columns and no rows (a worker with nothing to read).
#[must_use]
pub fn empty_output() -> Output {
    Output {
        schema: Arc::new(arrow::datatypes::Schema::empty()),
        main: vec![],
        histograms: vec![],
        truncated: false,
        edges: None,
    }
}

/// The part of a file a worker reads (all of it, a byte range, or some row groups).
pub(crate) fn part_of(f: &leasyd_query::FileRef) -> Part {
    Part {
        path: f.file_path.clone(),
        size: f.size_bytes,
        range: f.range,
        row_groups: f.row_groups.clone().zip(f.row_group_count),
    }
}

/// One worker's job: a compiled query over some files of one table.
#[derive(Debug, Clone)]
pub struct Task {
    /// The table the files belong to.
    pub signal: Signal,
    /// The files (or byte ranges of them), with their sizes.
    pub files: Vec<Part>,
    /// The query.
    pub compiled: Compiled,
}

fn engine(e: impl std::fmt::Display) -> QueryError {
    QueryError::Engine(e.to_string())
}

/// Runs a task.
pub async fn run(task: &Task, stores: &Stores) -> Result<Output, QueryError> {
    let config = SessionConfig::new().with_target_partitions(4);
    let ctx = SessionContext::new_with_config(config);
    for f in udf::all() {
        ctx.register_udf(f);
    }
    for (base, store) in stores {
        ctx.register_object_store(&url::Url::parse(base).map_err(engine)?, Arc::clone(store));
    }
    let table = table::PartsTable::new(task.signal.schema(), task.files.clone(), 4);
    ctx.register_table("t", Arc::new(table)).map_err(engine)?;

    let df = ctx.sql(&task.compiled.sql).await.map_err(engine)?;
    let schema: arrow::datatypes::SchemaRef = Arc::new(df.schema().as_arrow().clone());
    let mut main = df
        .limit(0, Some(task.compiled.cap + 1))
        .map_err(engine)?
        .collect()
        .await
        .map_err(engine)?;
    let rows: usize = main.iter().map(arrow::array::RecordBatch::num_rows).sum();
    let truncated = rows > task.compiled.cap;
    if truncated {
        main = vec![
            arrow::compute::concat_batches(&schema, &main)
                .map_err(engine)?
                .slice(0, task.compiled.cap),
        ];
    }

    let mut histograms = Vec::new();
    for (i, sql) in &task.compiled.histograms {
        let df = ctx.sql(sql).await.map_err(engine)?;
        let hs: arrow::datatypes::SchemaRef = Arc::new(df.schema().as_arrow().clone());
        histograms.push((*i, hs, df.collect().await.map_err(engine)?));
    }
    let edges = match &task.compiled.edges {
        Some(sql) => {
            let df = ctx.sql(sql).await.map_err(engine)?;
            let es: arrow::datatypes::SchemaRef = Arc::new(df.schema().as_arrow().clone());
            Some((es, df.collect().await.map_err(engine)?))
        }
        None => None,
    };
    Ok(Output {
        schema,
        main,
        histograms,
        truncated,
        edges,
    })
}
