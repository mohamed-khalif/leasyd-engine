# Ingest in Rust

Today: `obs-ingest` (Python) checks and converts each request, then puts it on the tenant's Firehose
stream; Firehose batches it into `_incoming/tenant=<T>/<signal>/dt=/hour=/` (gzip members back to
back, one file every 30 s or 64 MB); each new file starts the fast lane (`recent_indexer`) and,
once its hour is closed, compaction (Parquet, the file catalog, summaries, text indexes).

Target (as Oodle): a write-ahead log in S3 instead of Firehose, and Rust everywhere after it.

```
client -> obs-ingest (Rust) --PUT, then 200--> S3 Express: wal/<tenant>/<signal>/<ms>-<id>
                                                       |
            obs-wal-merger (Rust, every few seconds) --+--> _incoming/tenant=<T>/<signal>/dt=/hour=/<file>.json.gz
                                                                 |
                                                     fast lane, compaction (unchanged, then Rust)
```

- **Ingest**: the same checks, limits and answers as today (tenant from the authorizer, closed
  accounts 403, daily caps 429, drop rules, refused timestamps, `obs.*` stripped, the meter, OTLP
  protobuf/JSON, gzip, CloudWatch metrics and logs, profiles, RUM). Each request's records (the
  same bytes Firehose gets today) are one object in an S3 Express One Zone bucket; the client gets
  200 once that PUT succeeds, as today once Firehose has the records.
- **Merger**: joins a tenant's WAL objects for one signal into one `_incoming/` file, exactly as
  Firehose writes them, once the oldest is 30 s old (the tenant's `buffer_seconds`) or they reach
  64 MB; then deletes them. The fast lane and compaction see the same files as today, so ingest
  switches on its own. A crash between writing a file and deleting its WAL objects can store them
  twice, as Firehose can (at least once).
- One zone: S3 Express keeps data in one availability zone; until merged (about 30 s), losing that
  zone loses those requests. Firehose keeps three zones.

## Steps (each checked against today's output before it is switched)

1. Ingest + merger. Golden test: the Python ingest's records for the same requests (protobuf, JSON,
   splitting, drop rules, refused items, CloudWatch, profiles, RUM), byte for byte.
2. Compaction in Rust (Parquet, index entries, summaries, text indexes): the same rows and entries as
   `compact.py` for the same `_incoming/` files. In parts, each checked against the Python output
   (`tests/golden/compact/`, made by `make_compact_golden.py`):
   a. raw OTLP JSON -> rows per signal, split by service, event hour and 4M rows, sorted, as Parquet;
   b. each file's bloom filter and the day-filter digests (byte for byte);
   c. the summaries (`svc_1m`, `edge_1m`, `rum`);
   d. the worker (lease, write, index entries, commit, retire the fast lane's entries, delete inputs)
      and the dispatcher (closed hours -> plans), with the same keys in S3 and DynamoDB
      (`tests/golden/worker/`, a run of the Python Lambdas in moto; Lambdas `compaction-dispatcher`
      and `compaction-worker`; the summaries backfill stays on the Python worker for now);
   e. the day sealer (`seal.rs`, Lambda `day-sealer`): the same filters and catalog items as
      `handler.sealer`, through sealing an hour, the days, deleting old digests and a late file.
3. Fast lane in Rust (`recent_indexer`): `worker::fast_lane`, Lambda `recent-indexer`. Checked against
   the Python one in the same fake-AWS run (4 raw files: one filter too big for the catalog, shared by
   two services' files; spans with their summaries; skipped events), and its records in parts.
4. File lookup in Rust (`lookup.rs`, Lambda `index-lookup`, in place of `obs-index-lookup`: the same
   event and answer). Checked against `lookup.py` in the same fake-AWS run: 11 lookups (time ranges,
   services, IDs, a field no filter holds, bad tenants and times) at 12 stages (fast lane only,
   planned, a worker stopped after writing its entries and after committing, the same 7 hours later
   past the plan-check window, compacted, an hour sealed, days sealed, a late file, filters deleted
   or broken): the same files and counts.
5. Switch: the alerting and synthetics functions still use the tenant Firehose streams until they
   move to the WAL too; then the streams go. Each switch needs the owner's go-ahead.

Same numbers as today: 30 s / 64 MB files, 1,000 KiB records, the same limits and caps.

## Status

Step 1 is deployed (2026-12-06): `obs-ingest` runs the Rust ingest, `obs-wal-merger` merges the
write-ahead log (Leasyd `infra/wal.yaml`). Checked in production: requests to `obs-ingest` are
merged into `_incoming/`, indexed by the fast lane and found by queries. Warm, called directly:
100 log records 15 ms (Python 25), 2,000 records 59 ms (157), 1,000 spans 30 ms (83); cold start
112 ms (670); memory ~40 MB (~109). Rollback: the Python template saved before the switch
(`phaseT2/rollback-python-ingest.yaml` in the artifacts bucket), deployed to `obs-phaseT2` with
the stack's current parameters.

Built in `crates/ingest`; Lambdas `ingest` and `wal-merger` in `crates/lambda`.
The golden test (`tests/golden/ingest/cases.json.gz`, made by `make_ingest_golden.py` from the
Python ingest) gives the same answers, the same records byte for byte and the same meter updates in
51 cases: OTLP logs, traces and metrics (protobuf, JSON, gzip), splitting into records, oversized
items, refused timestamps, drop rules (with sampling by trace id), caps, ended trials and
subscriptions, CloudWatch metrics and logs, profiles (protobuf and JSON) and browser data.
`gen_schema.py` writes the protobuf schema the decoder reads from the same OTLP package.

Known differences (requests no exporter sends): a JSON body with an unpaired `\ud800` escape is
refused (Python keeps it); error messages that quote a parser's own words differ in those words;
where the Python ingest crashes (a 502 from API Gateway) the Rust one answers 400 or 500.

Compaction's memory and files (1M log records, 96 MB of raw files, one machine): Rust 29 s, peak
0.9 GB, 74 MB of Parquet; Python + DuckDB 47 s, 1.4 GB, 76 MB. Rows become Arrow columns per group
as they are read (each resource's attributes kept once) and files are written in row-group slices,
so memory grows ~8.5 MB per MB of raw input: a full 200 MB chunk ~1.9 GB, under the worker's 3 GB.
Files: dictionaries only for columns whose values repeat, plain otherwise (as DuckDB), and times as
deltas (DuckDB and DataFusion read them; the same rows checked through DuckDB).

Side by side on real raw files (`tests/golden/compact/side_by_side.py`, 2026-12-06: the 156 raw files
waiting then, 1,040 rows of logs, traces and metrics): the same files, rows, filters, digests and
summaries; Rust 39 ms, Python 448 ms. Files are written without the Arrow schema copy in the
footer (as DuckDB); on files this small the page statistics still make them ~10% bigger (5 KB).

Step 4 is deployed (2026-12-06): `obs-index-lookup` runs the Rust lookup (Leasyd
`infra/deploy-phase3.sh` with `ENGINE=rust`). Before the switch, beside the Python one on live data
(`infra/compare-lookup.py`, 5 accounts): 145 lookups with IDs that exist nowhere and 144 with real IDs
gave the same files and counts. Warm, inside the function: 7 days of files 8 ms (Python 76), one ID
over 7 days 72 ms (205), one hour 8 ms (67). Queries through `obs-query` checked after the switch.
Rollback: `infra/deploy-phase3.sh` without `ENGINE=rust`.

Step 5 is done (2026-12-06): alerts and synthetics write to the write-ahead log (Leasyd
`ingest.put_records` with `WAL_BUCKET`), new tenants get no Firehose streams (`INGEST_STREAMS=wal`),
and the 15 tenant Firehose streams were deleted once an hour had passed without a record; synthetics
data kept arriving after. The CloudWatch metrics and logs endpoints were retired the same day.

Steps 2 and 3 are deployed: the compaction dispatcher and workers run Rust since 2026-12-06 19:51
(`infra/deploy-phase2.sh` with `ENGINE=rust`; the summaries backfill stays on the Python worker as
`obs-summaries-backfill`). The first hour compacted by Rust: 3 workers, no errors, the same rows as
Python's previous hour (480 spans, 240 logs, 480 metric points; `svc_1m` 60 rows, 240 requests), the
fast lane's entries and the raw files gone; 36-39 MB per worker (Python 271-337 MB), 26 MB for the
dispatcher (142 MB). Rollback: `infra/deploy-phase2.sh` without `ENGINE=rust`.

The fast lane and the day sealer run Rust since 2026-12-06 18:57 (`infra/deploy-phase2.sh` with
`ENGINE=rust RUST_FUNCTIONS="obs-recent-indexer obs-day-sealer"`). Checked in production: new raw files
indexed and queried (median 96 ms, 35 MB; Python 256 ms, 236 MB); the Python compaction of the next
hour retired the Rust fast lane's entries and copies (only its Parquet left, the same rows); the Rust
sealer sealed that hour, and its filters found all 480 trace IDs of the hour and ruled out one that
isn't there (26 MB; Python 149 MB).

The lookup (step 4) reads the catalog and filters as the tenant (the tenant reader role), as
`lookup.py`. Times are read as Python's `datetime.fromisoformat` (3.11), except ordinal and week dates
(`2026-W39-6`), which it refuses. Building its golden run found a bug in the sealer, fixed in both
(Python and Rust): sealing an hour by hand after its day's digests were deleted built the hour's
filter from a late chunk alone, so lookups missed every earlier ID of that hour. An hour is no longer
sealed once its day's digests are gone (scheduled runs never did this; only the manual `only` hook).

The Python ingest was removed from Leasyd on 2026-12-06 (commit c76fd44). `make_ingest_golden.py`
needs it: to record the cases again, point `LEASYD` at a checkout of Leasyd before that commit (e.g.
`git worktree add /tmp/leasyd-py c76fd44~1`). The recorded `cases.json.gz` and the golden test are
unchanged.
