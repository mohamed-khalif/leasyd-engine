//! The coordinator: compiles a query, splits its files into chunks of similar cost, runs one worker
//! per chunk at the same time and merges their answers. How a worker runs is pluggable (`Workers`):
//! in this process (`LocalWorkers`, for tests) or as Lambda invocations (the `leasyd-lambda` crate).

use std::future::Future;

use futures::future::try_join_all;
use leasyd_query::{Answer, FileRef, Partial, Query, QueryError, compile, merge, plan_chunks};
use leasyd_worker::{Request, Stores};

/// Something that runs worker requests.
pub trait Workers: Sync {
    /// Runs one worker request.
    fn run(&self, req: Request) -> impl Future<Output = Result<Partial, QueryError>> + Send;
}

/// Workers in this process, reading files through these stores.
#[derive(Default)]
pub struct LocalWorkers {
    /// Object stores for `s3://` files.
    pub stores: Stores,
}

impl Workers for LocalWorkers {
    async fn run(&self, req: Request) -> Result<Partial, QueryError> {
        leasyd_worker::handle(&req, &self.stores)
            .await
            .map(|o| o.to_partial())
    }
}

/// Answers a query over these files (already narrowed to the query's tenant, signal and time range),
/// with at most `max_workers` workers, each reading about `target_bytes`.
pub async fn answer<W: Workers>(
    tenant: &str,
    q: &Query,
    files: &[FileRef],
    max_workers: usize,
    target_bytes: u64,
    workers: &W,
) -> Result<Answer, QueryError> {
    answer_chunks(tenant, q, plan(q, files, max_workers, target_bytes)?, workers).await
}

/// The workers' chunks for a query: by size, or for counters runs of time (see
/// `leasyd_query::plan::plan_chunks_contiguous`).
///
/// # Errors
/// A query that doesn't compile.
pub fn plan(
    q: &Query,
    files: &[FileRef],
    max_workers: usize,
    target_bytes: u64,
) -> Result<Vec<Vec<FileRef>>, QueryError> {
    Ok(if compile(q)?.contiguous() {
        leasyd_query::plan::plan_chunks_contiguous(files, max_workers, target_bytes)
    } else {
        plan_chunks(files, max_workers, target_bytes)
    })
}

/// Answers a query with one worker per given chunk of files (a plan the caller made).
pub async fn answer_chunks<W: Workers>(
    tenant: &str,
    q: &Query,
    chunks: Vec<Vec<FileRef>>,
    workers: &W,
) -> Result<Answer, QueryError> {
    let compiled = compile(q)?; // refuse a bad query before starting any worker
    let requests = chunks.into_iter().map(|files| Request {
        tenant: tenant.to_owned(),
        query: q.clone(),
        files,
    });
    // The partials stay in the chunks' order, as the current engine's merge expects.
    let partials = try_join_all(requests.map(|r| workers.run(r))).await?;
    merge(q, &compiled, &partials)
}
