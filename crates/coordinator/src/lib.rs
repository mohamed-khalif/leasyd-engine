//! The coordinator: compiles a query, gives each worker a share of the files, runs them at the same
//! time and merges their answers. In this milestone the workers run in this process; on AWS each will
//! be its own Lambda invocation (docs/DESIGN.md section 3), with the same `Task` and `Partial`.

use futures::future::try_join_all;
use leasyd_query::{Answer, Query, QueryError, compile, merge};
use leasyd_schema::Signal;
use leasyd_worker::Task;

/// Answers a query over these files (already narrowed to the query's tenant, signal and time range),
/// with one worker per `files_per_worker` files.
pub async fn answer(q: &Query, files: &[String], files_per_worker: usize) -> Result<Answer, QueryError> {
    let signal = Signal::from_name(&q.signal)
        .filter(|s| *s != Signal::Profiles)
        .ok_or_else(|| QueryError::Bad(format!("unknown signal {:?}", q.signal)))?;
    let compiled = compile(q)?;
    let tasks: Vec<Task> = files
        .chunks(files_per_worker.max(1))
        .map(|chunk| Task {
            signal,
            files: chunk.to_vec(),
            compiled: compiled.clone(),
        })
        .collect();
    // The partials stay in the files' order, as the current engine's merge expects.
    let partials = try_join_all(tasks.iter().map(leasyd_worker::run)).await?;
    Ok(merge(q, &compiled, &partials))
}
