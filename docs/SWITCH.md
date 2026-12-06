# Switching Leasyd to this engine

The engine answers JSON queries, SQL and PromQL exactly as the current engine does (the golden tests:
45 JSON, 51 SQL, 120 PromQL cases). This is the rest: the product rules around the engine, then the
switch. The Rust functions replace the current ones under the same names and formats, so nothing
that calls them changes:

| Function | Today (Python) | Called by |
|---|---|---|
| `obs-query-api` | API Gateway: auth, limits, jobs | the app, API keys |
| `obs-query` | coordinator: jobs, direct calls (JSON, `promql`, `sql`) | `obs-query-api`, alerts, AI SRE, investigator |
| `obs-query-worker` | reads files | `obs-query` |

## Product rules to port (from `services/compaction/query.py`)

1. **HTTP API** (`api`): tenant only from the authorizer (key's `tenant` or `custom:tenant`);
   `GET /v1/app/me`; `GET`/`DELETE .../query/{job}`; `POST` a query: per-minute limit, job limit
   for `async`, an in-flight slot, job state `running` in `_results/jobs/<tenant>/<job>.json`, the
   coordinator invoked and waited for up to 20 s (`async`: not waited for), else `202 {job}`.
2. **Jobs** (`answer_job`): refuse a job started over 60 s late (504); the answer stored when it
   finishes near or past the API's deadline (and before 330 s); cancel markers
   (`<job>.cancel`) checked before fanning out and polled by workers; units charged and the slot
   given back whatever happens; `410` cancelled, `504` too slow, `413` over 5.5 MB.
3. **Limits** (DynamoDB `obs-tenants`): plan per tenant (re-read every 5 min); per-minute queries
   (300 free / 600 standard) and jobs (5 / 10); daily search units (2,000 / 20,000, or the tenant's
   own), one per worker used, charged after the query; queries running at once (25) as leases
   expiring after 330 s; when the table can't be read, decide from what was last read for 60 s
   (units 600 s), then refuse with 503 (fail closed).
4. **Retention**: start and end no earlier than midnight UTC `RETENTION_DAYS` (30) days ago.
5. **Direct calls** (`handler` / `_direct`): `{"tenant", "promql", "time"|"start","end","step"}`,
   `{"tenant", "sql", "start", "end", "services"}`, a JSON query; `"bill": true` checks and charges
   the daily allowance; errors as `{"error"}` (`"retryable": true` when unavailable); `{"warm"}`.
6. **Logging**: one line per question with its path, timing and cold containers (for the
   existing Logs Insights queries).

Not ported (off today; add when turned on): the hot store (`HOT_URL` empty, no accounts flagged),
the API result cache (no accounts flagged), the SQL scan fan-out (no accounts flagged), raw JSON
fast-lane files (only files indexed before the fast lane wrote Parquet; long expired).

## Then

- Leasyd: the one web query `infra_gpuStalled` uses its portable `ORDER BY` (see the SQL golden
  test's `rust_sql`).
- Leasyd infra: the three functions on `provided.al2023` with this repo's binaries (the Python
  stack kept for rollback). Deploying needs the owner's go-ahead.

## Status (deployed)

The three functions run this engine (`ENGINE=rust infra/deploy-phase4.sh`). Checked in production
against the Python engine's recorded answers (leasyd-demo, 3 days): JSON, SQL, PromQL and a refused
query give the same answers; the HTTP API answers, runs async jobs, polls, cancels and refuses
callers without a tenant. Warm: JSON ~0.8-1 s, PromQL ~0.6 s, SQL ~13 s (Python ~10 s). Rollback:
`infra/deploy-phase4.sh` without `ENGINE=rust`.

Rule of thumb: the same numbers as the Python engine (64 workers, 64 MB per worker, 1 MB per file,
64 files at once in a SQL worker), changed only when a measurement shows it helps.
