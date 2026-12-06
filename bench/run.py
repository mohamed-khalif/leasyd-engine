"""Benchmark: the current engine (obs-query, Python + DuckDB) against this one (obs-engine-query, Rust +
DataFusion), on the same tenant, files and queries. Needs bench/deploy.sh first.

    python3 bench/run.py TENANT [--hours 24] [--runs 3] [--concurrency 1,8,32] [--index] [--out OUT.json]

Steps:
  --index      first builds the file indexes for the window (obs-engine-indexer over the lookup's files).
  per query    each engine answers it --runs times in turn; answers are compared. The current engine
               runs with its result cache off; this engine's first run fills its per-file cache, later
               runs use it (reported separately).
  concurrency  each query sent N at a time to each engine: median and p95 time.
  cost         Lambda GB-seconds per engine over the run, from each function's REPORT lines.

Queries are the golden queries (tests/golden/queries.json) with their window moved to the last --hours.
Prints a summary table and writes everything to --out."""
import argparse
import json
import math
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import botocore.config

ROOT = Path(__file__).resolve().parent.parent
OLD, NEW, INDEXER, LOOKUP = "obs-query", "obs-engine-query", "obs-engine-indexer", "obs-index-lookup"
LOGS = {"current": ["/aws/lambda/obs-query", "/aws/lambda/obs-query-worker"],
        "rust": ["/aws/lambda/obs-engine-query", "/aws/lambda/obs-engine-worker"]}
cfg = botocore.config.Config(read_timeout=900, max_pool_connections=64, retries={"max_attempts": 0})
lam = boto3.client("lambda", config=cfg)
logs = boto3.client("logs")


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def invoke(fn, payload):
    t0 = time.perf_counter()
    r = lam.invoke(FunctionName=fn, Payload=json.dumps(payload).encode())
    body = json.loads(r["Payload"].read() or b"null")
    ms = (time.perf_counter() - t0) * 1000
    if r.get("FunctionError"):
        body = {"error": f"{r['FunctionError']}: {str(body)[:300]}"}
    return ms, body


def ask(engine, tenant, q):
    if engine == "current":
        return invoke(OLD, {**q, "tenant": tenant, "cache": False, "timing": True})
    return invoke(NEW, {"tenant": tenant, "query": q})


def norm(v):
    if isinstance(v, float):
        return float(f"{v:.6g}") if math.isfinite(v) else str(v)
    if isinstance(v, list):
        return [norm(x) for x in v]
    if isinstance(v, dict):
        return {k: norm(x) for k, x in v.items()}
    return v


def same(a, b):
    """Same columns and rows (any order); numbers to 6 significant digits."""
    if not isinstance(a, dict) or not isinstance(b, dict) or "error" in a or "error" in b:
        return False
    rows = lambda x: sorted(json.dumps(norm(r), sort_keys=True) for r in x.get("rows", []))
    return a.get("columns") == b.get("columns") and rows(a) == rows(b)


def build_indexes(tenant, start, end):
    built = 0
    for signal in ("logs", "traces", "metrics"):
        _, out = invoke(LOOKUP, {"tenant": tenant, "start": start, "end": end, "signal": signal})
        files = [f["file_path"] for f in (out or {}).get("files", []) if f.get("kind", "parquet") == "parquet"]
        batches = [files[i:i + 50] for i in range(0, len(files), 50)]
        with ThreadPoolExecutor(16) as pool:
            for _, r in pool.map(lambda b: invoke(INDEXER, {"tenant": tenant, "signal": signal, "files": b}), batches):
                built += r.get("indexed", 0)
                for f in r.get("failed", [])[:3]:
                    print("  index failed:", f)
    return built


def gb_seconds(start_ms, end_ms):
    """GB-seconds billed per engine between two times (REPORT lines; a few minutes' delay is waited out)."""
    out = {}
    for engine, groups in LOGS.items():
        qid = logs.start_query(logGroupNames=groups, startTime=start_ms // 1000, endTime=end_ms // 1000 + 60,
                               queryString='filter @type = "REPORT" | stats sum(@billedDuration / 1000 * @memorySize / 1073741824) as gbs, count(*) as n')["queryId"]
        while (r := logs.get_query_results(queryId=qid))["status"] in ("Running", "Scheduled"):
            time.sleep(1)
        row = {c["field"]: c["value"] for c in (r["results"] or [[]])[0]}
        out[engine] = {"gb_seconds": float(row.get("gbs", 0)), "invocations": int(float(row.get("n", 0)))}
    return out


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p * (len(xs) - 1))))] if xs else None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("tenant")
    ap.add_argument("--hours", type=float, default=24)
    ap.add_argument("--end", help="end of the window (UTC, yyyy-mm-ddThh:mm:ssZ; default now)")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--concurrency", default="1,8,32")
    ap.add_argument("--index", action="store_true")
    ap.add_argument("--only", help="comma-separated query names")
    ap.add_argument("--out", default="bench-results.json")
    a = ap.parse_args()

    now = (datetime.fromisoformat(a.end.replace("Z", "+00:00")) if a.end
           else datetime.now(timezone.utc).replace(second=0, microsecond=0))
    start, end = iso(now - timedelta(hours=a.hours)), iso(now)
    cases = json.loads((ROOT / "tests/golden/queries.json").read_text())
    if a.only:
        cases = [c for c in cases if c["name"] in a.only.split(",")]
    t_begin = int(time.time() * 1000)
    result = {"tenant_window": [start, end], "queries": [], "concurrency": []}

    if a.index:
        t0 = time.perf_counter()
        n = build_indexes(a.tenant, start, end)
        result["indexing"] = {"files": n, "seconds": round(time.perf_counter() - t0, 1)}
        print(f"indexed {n} files in {result['indexing']['seconds']} s")

    print(f"{'query':34} {'current ms':>11} {'rust cold':>10} {'rust warm':>10} {'files':>7} {'skipped':>8}  same")
    for c in cases:
        q = {**c["query"], "start": start, "end": end}
        runs = {"current": [], "rust": []}
        answers = {}
        for _ in range(a.runs):
            for engine in runs:
                ms, body = ask(engine, a.tenant, q)
                runs[engine].append(ms)
                answers[engine] = body
        stats = (answers["rust"] or {}).get("stats", {}) if isinstance(answers["rust"], dict) else {}
        row = {"name": c["name"], "current_ms": runs["current"], "rust_ms": runs["rust"], "rust_stats": stats,
               "current_timing": (answers["current"] or {}).get("timing") if isinstance(answers["current"], dict) else None,
               "same": same(answers["current"], answers["rust"]),
               "errors": {e: b.get("error") for e, b in answers.items() if isinstance(b, dict) and b.get("error")}}
        result["queries"].append(row)
        warm = statistics.median(runs["rust"][1:]) if a.runs > 1 else None
        print(f"{c['name'][:34]:34} {statistics.median(runs['current']):11.0f} {runs['rust'][0]:10.0f} "
              f"{warm or 0:10.0f} {stats.get('files', '-'):>7} {stats.get('files_skipped', '-'):>8}  "
              f"{'yes' if row['same'] else 'NO ' + json.dumps(row['errors'])[:80]}")

    for n in [int(x) for x in a.concurrency.split(",")]:
        for c in cases[:3]:
            q = {**c["query"], "start": start, "end": end}
            for engine in ("current", "rust"):
                with ThreadPoolExecutor(n) as pool:
                    times = [ms for ms, _ in pool.map(lambda _: ask(engine, a.tenant, q), range(n))]
                entry = {"query": c["name"], "engine": engine, "at_once": n,
                         "median_ms": statistics.median(times), "p95_ms": pct(times, 0.95)}
                result["concurrency"].append(entry)
                print(f"  {n:3} at once  {engine:8} {c['name'][:30]:30} median {entry['median_ms']:7.0f} ms  p95 {entry['p95_ms']:7.0f} ms")

    print("waiting 3 minutes for the Lambda REPORT lines ...")
    time.sleep(180)
    result["cost"] = gb_seconds(t_begin, int(time.time() * 1000))
    for engine, v in result["cost"].items():
        print(f"  {engine:8} {v['gb_seconds']:10.1f} GB-s  ({v['invocations']} invocations, ~${v['gb_seconds'] * 0.0000133334:.4f} on arm64)")
    agree = sum(r["same"] for r in result["queries"])
    print(f"answers the same: {agree} of {len(result['queries'])}")
    Path(a.out).write_text(json.dumps(result, indent=1))
    print("written to", a.out)


if __name__ == "__main__":
    main()
