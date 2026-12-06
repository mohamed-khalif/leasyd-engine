"""Golden run of the current compaction Lambdas (handler.dispatcher and handler.worker), in a fake AWS
(moto), for the Rust ones to match.

    LEASYD=/path/to/Leasyd python tests/golden/worker/make_worker_golden.py

Scenario: raw files of two hours and two signals for one tenant (one hour split into two chunks,
MAX_INPUT_FILES=2), one raw file already indexed by the fast lane (handler.recent_indexer), so the
worker retires its entries, and a file with 1,500 trace ids, whose filter is too big for the index
entry (it goes to S3). Writes state.json: "before" (the bucket and tables after the fast lane, which
the Rust run starts from) and "after" (after the dispatcher and its workers).
"""
import base64
import gzip
import json
import os
import random
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
LEASYD = os.environ.get("LEASYD", os.path.join(HERE, "..", "..", "..", "..", "Leasyd"))
os.environ.update(AWS_DEFAULT_REGION="us-east-1", AWS_ACCESS_KEY_ID="testing", AWS_SECRET_ACCESS_KEY="testing",
                  BUCKET="obs-data", INDEX_TABLE="obs-index", USAGE_TABLE="obs-usage", WORKER_FUNCTION="obs-compaction-worker",
                  COMPACT_SIGNALS="logs,traces", MAX_INPUT_FILES="2", GRACE_MINUTES="10",
                  ALLOW_CRASH_INJECTION="true", TENANT_READER_ROLE_ARN="arn:aws:iam::123456789012:role/obs-tenant-reader")
sys.path.insert(0, os.path.join(LEASYD, "services", "compaction"))

import boto3  # noqa: E402
from moto import mock_aws  # noqa: E402

H = 1_790_452_800 * 10**9
TENANT = "acme"


def doc_logs(service, n, t0, trace_ids=False, seed=0):
    rnd = random.Random(seed)
    return {"resourceLogs": [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
                              "scopeLogs": [{"scope": {"name": "s"}, "logRecords": [
                                  {"timeUnixNano": str(t0 + i * 10**9), "severityNumber": 9, "body": {"stringValue": f"m{i}"},
                                   **({"traceId": "%032x" % rnd.getrandbits(128)} if trace_ids or i % 3 == 0 else {}),
                                   "attributes": [{"key": "request.id", "value": {"stringValue": f"r{i}"}}]}
                                  for i in range(n)]}]}]}


def doc_spans(n, t0):
    out = []
    for svc, parent_svc in (("web", None), ("api", "web")):
        spans = [{"traceId": "%032x" % i, "spanId": f"{svc}{i:012d}", "name": "op", "kind": 2,
                  **({"parentSpanId": f"web{i:012d}"} if parent_svc else {}),
                  "startTimeUnixNano": str(t0 + i * 10**9), "endTimeUnixNano": str(t0 + i * 10**9 + 5000),
                  "status": {"code": 2 if i % 5 == 0 else 0}} for i in range(n)]
        out.append({"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": svc}}]},
                    "scopeSpans": [{"spans": spans}]})
    return {"resourceSpans": out}


def raw(*docs):
    return b"".join(gzip.compress((json.dumps(d, separators=(",", ":")) + "\n").encode(), mtime=0) for d in docs)


RAW = {
    "_incoming/tenant=acme/logs/dt=2026-09-26/hour=20/f1.json.gz": raw(doc_logs("web", 20, H), doc_logs("api", 5, H + 3600 * 10**9 + 7)),
    "_incoming/tenant=acme/logs/dt=2026-09-26/hour=20/f2.json.gz": raw(doc_logs("web", 1500, H + 60, trace_ids=True, seed=1), doc_logs("api", 10, H + 61, trace_ids=True, seed=3)),
    "_incoming/tenant=acme/logs/dt=2026-09-26/hour=20/f3.json.gz": raw(doc_logs("db svc", 4, H + 9)),
    "_incoming/tenant=acme/logs/dt=2026-09-26/hour=21/g1.json.gz": raw(doc_logs("web", 3, H + 3600 * 10**9 + 1)),
    "_incoming/tenant=acme/traces/dt=2026-09-26/hour=20/t1.json.gz": raw(doc_spans(30, H)),
}
LATE = "_incoming/tenant=acme/logs/dt=2026-09-26/hour=20/late.json.gz"
FAST = "_incoming/tenant=acme/logs/dt=2026-09-26/hour=20/f3.json.gz"
# Run through the fast lane before compaction: a small file, one whose filter is too big for the
# catalog (shared filter file in S3), and spans (fast-lane summaries).
FAST_KEYS = [FAST, "_incoming/tenant=acme/logs/dt=2026-09-26/hour=20/f2.json.gz",
             "_incoming/tenant=acme/logs/dt=2026-09-26/hour=20/f1.json.gz",
             "_incoming/tenant=acme/traces/dt=2026-09-26/hour=20/t1.json.gz"]


def first_trace(seed):
    rnd = random.Random(seed)
    return "%032x" % rnd.getrandbits(128)


LOOKUPS = [
    {"tenant": TENANT, "start": "2026-09-26T20:00:00Z", "end": "2026-09-26T21:59:59Z"},
    {"tenant": TENANT, "services": ["web"], "start": "2026-09-26T20:10:00Z", "end": "2026-09-26T20:20:00Z"},
    {"tenant": TENANT, "start": "2026-09-26T20:00:00Z", "end": "2026-09-26T21:59:59Z", "match": {"trace_id": first_trace(1).upper()}},
    {"tenant": TENANT, "start": "2026-09-26T20:00:00Z", "end": "2026-09-26T21:59:59Z", "match": {"trace_id": "deadbeef" * 4}},
    {"tenant": TENANT, "start": "2026-09-26T20:00:00Z", "end": "2026-09-26T21:59:59Z", "match": {"request.id": " R5 "}},
    {"tenant": TENANT, "signal": "traces", "start": "2026-09-26T20:00:00Z", "end": "2026-09-26T20:59:59Z",
     "match": {"trace_id": "%032x" % 3}},
    {"tenant": TENANT, "start": "2026-09-26", "end": "2026-09-26T23:00:00+02:00", "services": ["web", "api", "nobody"]},
    {"tenant": TENANT, "start": "2026-09-26T21:00:00Z", "end": "2026-09-26T20:00:00Z"},
    {"tenant": "Not_A_Tenant", "start": "2026-09-26T20:00:00Z", "end": "2026-09-26T21:00:00Z"},
    # A field the logs' filters don't hold (nothing ruled out, nothing fetched); two terms, one a number.
    {"tenant": TENANT, "start": "2026-09-26T20:00:00Z", "end": "2026-09-26T21:59:59Z", "match": {"session_id": "s1"}},
    {"tenant": TENANT, "start": "2026-09-26T20:00:00Z", "end": "2026-09-26T21:59:59Z",
     "match": {"trace_id": first_trace(1), "request.id": 5}},
]


def run_lookups(s3, ddb, label, out, later=0):
    """Every lookup now (or `later` seconds from now) -> out[label] = {"now", "state" (catalog and
    filter objects), "results"}."""
    import datetime as dt

    import lookup
    lookup.sts = boto3.client("sts")
    lookup._sessions.clear()
    now = time.time() + later

    class Later(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return dt.datetime.fromtimestamp(now, tz)
    lookup.datetime = Later
    results = []
    for q in LOOKUPS:
        try:
            r = lookup.lookup(**q)
            r["stats"].pop("ms", None)
            r["stats"].pop("read_units", None)
            results.append(r)
        except Exception as e:  # noqa: BLE001
            results.append({"error": type(e).__name__})
    state = dump(s3, ddb)
    state["objects"] = {k: v for k, v in state["objects"].items() if "_bloom/" in k}
    out[label] = {"now": now, "state": state, "results": results}


def dump(s3, ddb):
    objects = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="obs-data"):
        for o in page.get("Contents", []):
            objects[o["Key"]] = base64.b64encode(s3.get_object(Bucket="obs-data", Key=o["Key"])["Body"].read()).decode()
    tables = {}
    for t in ("obs-index", "obs-usage"):
        items = []
        for page in ddb.get_paginator("scan").paginate(TableName=t):
            items += page["Items"]
        for it in items:
            for v in it.values():
                if "B" in v:
                    v["B"] = base64.b64encode(v["B"]).decode()
        tables[t] = sorted(items, key=lambda i: json.dumps(i, sort_keys=True))
    return {"objects": objects, "tables": tables}


@mock_aws
def main():
    s3 = boto3.client("s3")
    ddb = boto3.client("dynamodb")
    s3.create_bucket(Bucket="obs-data")
    ddb.create_table(TableName="obs-index", KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
                     AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "S"}],
                     BillingMode="PAY_PER_REQUEST")
    ddb.create_table(TableName="obs-usage", KeySchema=[{"AttributeName": "tenant", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
                     AttributeDefinitions=[{"AttributeName": "tenant", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "S"}],
                     BillingMode="PAY_PER_REQUEST")
    for k, body in RAW.items():
        s3.put_object(Bucket="obs-data", Key=k, Body=body)
    import handler
    handler.s3, handler.ddb = s3, ddb
    handler.cw = type("CW", (), {"put_metric_data": lambda self, **kw: None})()
    ctx = type("Ctx", (), {"aws_request_id": "req-1"})()
    fast_results = []
    for k in FAST_KEYS:   # the event's key is URL-encoded, as S3 sends it
        ev = {"detail": {"object": {"key": k.replace("=", "%3D")}}, "time": "2026-09-26T21:05:00Z"}
        fast_results.append(handler.recent_indexer(ev, ctx))
    before = dump(s3, ddb)
    lookups = {}
    run_lookups(s3, ddb, "fast_lane", lookups)
    invoked = []
    handler._invoke_worker = lambda payload: invoked.append(payload)
    result = handler.dispatcher({}, ctx)
    run_lookups(s3, ddb, "planned", lookups)
    # A worker stopped after writing its entries (plan still planned), then after committing (its
    # raw files' fast-lane entries not retired yet): the handover hides the right copy each time.
    for crash, label in (("index", "indexed_not_committed"), ("commit", "committed_not_retired")):
        try:
            handler.worker({**invoked[0], "crash_after": crash}, ctx)
        except RuntimeError:
            pass
        run_lookups(s3, ddb, label, lookups)
    # A chunk with no fast-lane files (hour 21) stopped after writing its entries: hidden while its plan
    # is planned; hours later, past the plan-check window, its entries are shown without checking it.
    try:
        handler.worker({**invoked[2], "crash_after": "index"}, ctx)
    except RuntimeError:
        pass
    run_lookups(s3, ddb, "indexed_no_fast_lane", lookups)
    run_lookups(s3, ddb, "indexed_no_fast_lane_7h_later", lookups, later=7 * 3600)
    for payload in invoked:
        handler.worker(payload, ctx)
    after = dump(s3, ddb)
    run_lookups(s3, ddb, "compacted", lookups)
    # The day sealer: one hour sealed on request, then two scheduled runs (the days are long closed:
    # the first seals them, the second deletes their digests, kept 3 days).
    sctx = type("Ctx", (), {"aws_request_id": "req-2", "get_remaining_time_in_millis": lambda self: 900_000})()
    seal_hour = handler.sealer({"only": {"tenant": TENANT, "signal": "logs", "dt": "2026-09-26", "hour": "20"}}, sctx)
    after_hour = dump(s3, ddb)
    run_lookups(s3, ddb, "hour_sealed", lookups)
    seal1 = handler.sealer({}, sctx)
    after_seal1 = dump(s3, ddb)
    run_lookups(s3, ddb, "sealed", lookups)
    seal2 = handler.sealer({}, sctx)
    after_seal2 = dump(s3, ddb)
    # A late raw file for the same hour, after the day's digests are gone: compacted, then the day is
    # left on per-file filters, and a forced seal of the hour replaces its filter (a new version).
    s3.put_object(Bucket="obs-data", Key=LATE, Body=raw(doc_logs("web", 6, H + 120, trace_ids=True, seed=2)))
    late = []
    handler._invoke_worker = lambda payload: late.append(payload)
    handler.dispatcher({}, ctx)
    for payload in late:
        handler.worker(payload, ctx)
    run_lookups(s3, ddb, "late", lookups)
    seal3 = handler.sealer({}, sctx)
    seal4 = handler.sealer({"only": {"tenant": TENANT, "signal": "logs", "dt": "2026-09-26", "hour": "20"}}, sctx)
    after_late = dump(s3, ddb)
    run_lookups(s3, ddb, "late_sealed", lookups)
    # Filters gone or broken: a file's bloom in S3 deleted, an inline bloom shorter than its size says,
    # the traces' day filter deleted. None of them may rule a file out.
    items = ddb.scan(TableName="obs-index")["Items"]
    in_s3 = sorted(i["bloom_s3_key"]["S"] for i in items if "bloom_s3_key" in i and "#logs#" in i["pk"]["S"])
    s3.delete_object(Bucket="obs-data", Key=in_s3[0])
    inline = sorted((i["pk"]["S"], i["sk"]["S"]) for i in items if "bloom" in i and "#logs#" in i["pk"]["S"])
    ddb.update_item(TableName="obs-index", Key={"pk": {"S": inline[0][0]}, "sk": {"S": inline[0][1]}},
                    UpdateExpression="SET bloom = :b", ExpressionAttributeValues={":b": {"B": b"\x00"}})
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="obs-data", Prefix="data/tenant=acme/traces/_bloom/day/"):
        for o in page.get("Contents", []):
            s3.delete_object(Bucket="obs-data", Key=o["Key"])
    run_lookups(s3, ddb, "filters_missing", lookups)
    with open(os.path.join(HERE, "state.json"), "w") as f:
        json.dump({"lookups": LOOKUPS, "lookup_runs": lookups, "raw": {k: base64.b64encode(v).decode() for k, v in RAW.items()}, "fast_keys": FAST_KEYS,
                   "fast_results": fast_results, "before": before, "after": after, "dispatched": result, "invoked": invoked,
                   "seal_hour": seal_hour, "after_hour": after_hour, "seal1": seal1, "after_seal1": after_seal1,
                   "seal2": seal2, "after_seal2": after_seal2, "late_invoked": late, "late_raw": base64.b64encode(raw(doc_logs("web", 6, H + 120, trace_ids=True, seed=2))).decode(), "seal3": seal3, "seal4": seal4,
                   "after_late": after_late}, f, indent=1, sort_keys=True)
    print("sealer", seal_hour, seal1, seal2, seal3, seal4)
    print("planned", len(result["planned"]), "workers", len(invoked), "objects", len(before["objects"]), "->", len(after["objects"]),
          "index items", len(before["tables"]["obs-index"]), "->", len(after["tables"]["obs-index"]))


if __name__ == "__main__":
    main()
