# Leasyd Engine: design (draft for approval)

Status: **draft, not approved**. Nothing is built yet. Written 2026-12-05.

## 1. In one paragraph

Leasyd Engine is a new data engine for Leasyd, written in **Rust** on **Apache DataFusion**. It takes in
logs, traces, metrics and profiles (OpenTelemetry), stores them as Parquet files on Amazon S3, and
answers questions about them with Lambda functions that only run while a question is being answered.
It replaces the Python + DuckDB engine in the `Leasyd` repository (`services/ingest`,
`services/compaction`, the query engine and PromQL). The web app and the product services (alerts,
AI SRE, investigations, synthetic checks, accounts, billing) stay as they are and talk to the engine
through the **same API they use today**, so customers notice nothing except speed.

## 2. Goals and non-goals

Goals
1. **Same contract, faster engine.** The OTLP endpoints, API keys, the query API (JSON queries, SQL,
   PromQL) and the MCP tools keep their shapes. The web app and Python services need no change.
2. **Read the data Leasyd already has.** The same Parquet layout and columns, so there is no data
   migration: the new engine reads files the old one wrote, and the other way round during the switch.
3. **Fast under many queries at once** (people and AI agents): each query gets its own Lambdas.
4. **Fast text search** across large log volumes: a full-text index, about 1% of the data size.
5. **Cheap when idle**: S3 and Lambda (pay per use); compaction may use Spot capacity.
6. **Easy to follow and change**: small crates with one job each, typed interfaces, tests next to the
   code, and the design decisions written down (`docs/decisions/`).

Not goals (for now)
- Rewriting the web app (TypeScript) or the product services (Python).
- New product features. Feature work continues in the `Leasyd` repository on top of this engine.
- GPU profiling (paused).

## 3. How it works

```
             OTLP (logs, traces, metrics, profiles), x-api-key
                                 |
                       +-------------------+
                       |  Ingest (Lambda)  |  checks the key, converts to Arrow,
                       +-------------------+  writes a write-ahead log (WAL) file to S3
                                 |
         S3: wal/  -->  +----------------------+  -->  S3: data/ (Parquet, sorted, per service and hour)
                        | Compaction (Lambda   |        catalog/ (which files exist, their stats)
                        | or Spot, same code)  |        index/ (full-text index per file)
                        +----------------------+

  question (JSON, SQL or PromQL) from the web app, AI SRE, MCP
                                 |
                       +----------------------+
                       | Coordinator (Lambda) |  1 parse   2 prune files (time, catalog stats,
                       +----------------------+  text index, file-result cache)   3 plan tasks
                          |        |        |    4 merge partial results (sort, limit, re-aggregate)
                       Worker   Worker   Worker  (Lambda; the same code can run on Spot)
                          |        |        |    DataFusion: scan, filter, partial aggregate
                          +--------+--------+--> S3 Parquet (byte-range reads)
```

- **A task carries SQL**, not a serialized plan (Oodle found plans cost more to ship than to re-plan).
- **Results** travel as Arrow IPC; a result over ~5 MB goes to S3 and the worker returns its location
  (Lambda responses are capped at 6 MB).
- **Pruning happens before any worker starts**: the fewer Lambdas, the cheaper and faster.
- **File-result cache**: Parquet files never change once written, so a worker's answer for one file
  and one task can be cached and reused (repeated dashboard and agent questions cost almost nothing).
- **Recent data**: written to S3 Express One Zone for lower latency (to be measured first).

### Write path detail
1. Ingest validates the key (the same DynamoDB table and key hashes as today), adds the tenant, and
   converts OTLP to Arrow with the **same columns as today's Parquet**.
2. It writes one WAL file per batch to `s3://.../wal/tenant=T/signal/...` and answers 200 only after S3
   has it (durable). This replaces the per-tenant Firehose streams (cheaper at volume, and no stream to
   create per tenant). Decided by the owner (section 9).
3. Compaction merges WAL files into sorted Parquet per (tenant, signal, service, hour), writes the
   catalog entry, column stats and the text index, then deletes the WAL files it consumed.
4. Very recent data (not compacted yet) is queried straight from the WAL files, as the "fast lane"
   does today.

### Read path detail
- **JSON queries** (`signal`, `where`, `group_by`, `aggs`, `search`): translated to SQL.
- **SQL**: read-only, one tenant, the same table names (`logs`, `spans`, `metrics`, `profiles`, and the
  summaries `svc_1m`, `edge_1m`, `rum`). DataFusion's SQL differs from DuckDB's in places; a
  compatibility layer rewrites the forms Leasyd's own pages and the AI SRE use, and the differences
  are listed in `docs/sql-compatibility.md`.
- **PromQL**: parsed (`promql-parser`), planned into partial aggregates per worker, merged in the
  coordinator.

## 4. Repository layout (Rust workspace)

```
leasyd-engine/
  crates/
    schema/        the tables and columns (one place), OTLP -> Arrow conversion
    storage/       S3 access: byte-range reads, WAL and Parquet writers, S3 Express
    catalog/       which files exist, their time range and column stats
    index/         per-file index: trigram filters for "contains", value lists for = and in,
                   per row group (exact: never leaves out a matching row)
    compactor/     WAL -> sorted Parquet + catalog + index
    planner/       JSON query / SQL / PromQL -> tasks (parse, prune, plan)
    promql/        PromQL semantics (rate, increase, histogram_quantile, ...)
    worker/        runs one task with DataFusion, returns Arrow (or an S3 location)
    coordinator/   fans out tasks, merges results, the file-result cache
    api/           request and response types shared with the Python services
    lambda/        thin binaries: ingest, compactor, coordinator, worker
  infra/           CloudFormation only (tagged, nothing retained in test stacks)
  tests/           end-to-end tests (local S3 stand-in), golden query results
  bench/           repeatable benchmarks (query speed, concurrency, bytes per sample, cost)
  docs/            this design, decisions/ (one file per decision), sql-compatibility.md
```

Rules: each crate has one job and a short README; Lambda binaries hold no logic; nothing talks to AWS
except `storage` (and `lambda` for the runtime), so everything else is testable on a laptop.

## 5. Engineering standards

- Rust stable, edition 2024; `cargo fmt`, `cargo clippy -D warnings`; no `unsafe` without a written
  reason.
- Tests: unit tests in each crate; **golden tests** that run the same queries on the old engine's output
  and the new one and compare answers; property tests for parsing; end-to-end tests against a local
  S3 stand-in.
- CI (GitHub Actions): format, lint, test, `cargo deny` (licences and known vulnerabilities), build of
  the Lambda binaries, cfn-lint.
- Licences: only permissive (Apache-2.0, MIT, BSD, ISC, ...). `cargo deny` refuses GPL and AGPL code.
  No Grafana code (AGPL).
- Small binaries for fast Lambda cold starts (a Lambda-specific build profile; target under ~30 MB).
- Every AWS test environment is tagged, expires by itself, is torn down and checked afterwards, and
  needs the owner's approval before it costs money.

## 6. The public repository

This repository is **public**. So: no secrets, account IDs, customer names or internal URLs in code,
commits or issues. No licence for now: the code is visible but not licensed for reuse (section 9). The `Leasyd`
repository stays the product's home.

## 7. Plan (milestones)

| | Milestone | What it proves |
|---|---|---|
| M0 | Workspace, CI, `schema` with today's columns | builds and tests run |
| M1 | Worker + coordinator over **existing** Parquet (logs) | answers match today's engine on the same files |
| M2 | Benchmark vs today's engine (speed, concurrency, cost) | the gain is real before going further |
| M3 | Ingest + WAL + compaction for logs | the new write path |
| M4 | Traces, metrics, profiles; summaries | all signals |
| M5 | PromQL | the metrics pages and alerts |
| M6 | Text index + file-result cache (built early, before the M2 benchmark) | fast search, cheap repeats |
| M7 | Shadow run next to today's engine (both answer, results compared) | safe to switch |
| M8 | Switch over, remove the old engine | done |

M2 is a checkpoint: if the new engine is not clearly better, we stop and keep what we learned.
Rough time: M0-M2 about 3-4 weeks, the rest about 2 months.

## 8. Risks

- **SQL differences** (DuckDB -> DataFusion): pages, dashboards and AI queries may use DuckDB-only
  functions. Mitigation: compatibility layer + golden tests from real queries.
- **PromQL correctness**: today's engine has many PromQL edge cases tested; port those tests first.
- **Cost at volume**: Lambda per query is cheap when idle but adds up under constant load; the
  file-result cache and pruning are what keep it down (Oodle reports 73% of metric queries served
  from cache).
- **Two engines during the switch**: kept short by reading the same Parquet layout.

## 9. Decisions for the owner

1. Scope: data engine only (this document) — **confirmed by the owner on 2026-12-05**.
2. Licence: **none for now** (all rights reserved; the code is visible but not licensed for reuse) — **owner, 2026-12-05**.
3. Write path: **WAL files straight to S3** (no per-tenant Firehose streams) — **owner, 2026-12-05**.
4. Compaction: **Lambda only for now** (the same code can run on Spot later) — **owner, 2026-12-05**.
