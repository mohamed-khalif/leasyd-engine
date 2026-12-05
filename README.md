# Leasyd Engine

The data engine of [Leasyd](https://github.com/mohamed-khalif/Leasyd), being rewritten in Rust on
Apache DataFusion: it takes in logs, traces, metrics and profiles (OpenTelemetry), keeps them as
Parquet on Amazon S3, and answers queries with Lambda functions that run only while a query does.

**Status: early.** The design is in [docs/DESIGN.md](docs/DESIGN.md). Nothing runs in production.

- M0 done: workspace, CI, the table schemas (identical to the current engine's files).
- M1 done: JSON queries (search, and group-by with count, sum, min, max, avg and percentiles) over
  existing Parquet files, with workers and a coordinator, giving the current engine's answers on the
  golden queries. Not yet: SQL and PromQL, metrics-only aggregates (`increase`, `buckets`, `last`),
  `hash:`/`json:` groups, reading from S3, Lambda.

## Layout

| Path | What |
|---|---|
| `crates/schema` | The tables and their columns, identical to the current engine's Parquet |
| `crates/query` | JSON queries: their meaning, the SQL a worker runs, merging partial answers |
| `crates/worker` | Runs a query's SQL over some files with DataFusion |
| `crates/coordinator` | Fans a query out to workers and merges their answers |
| `crates/index` | Per-file index (text pieces, value lists per row group) to skip files and row groups |
| `crates/lambda` | The Lambda functions (coordinator, worker, indexer): thin wrappers |
| `bench/` | The M2 benchmark against the current engine: stack, deploy, run, teardown |
| `tests/fixtures` | Small Parquet files written by the current engine (synthetic demo data) |
| `tests/golden` | Queries and the current engine's answers to them (`make_golden.py` records them) |
| `docs/` | Design and decisions |

More crates arrive milestone by milestone (docs/DESIGN.md section 7).

## Develop

```sh
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check          # licences, sources, known vulnerabilities
```

The toolchain is pinned in `rust-toolchain.toml`.

## Licence

No licence is granted: all rights reserved. The code is public to read, not to reuse.
