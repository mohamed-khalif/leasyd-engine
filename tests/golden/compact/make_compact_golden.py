"""Golden output of the current (Python + DuckDB) compaction, for the Rust one to match.

    LEASYD=/path/to/Leasyd python tests/golden/compact/make_compact_golden.py

Input: the records the Python ingest stored in the ingest golden cases (tests/golden/ingest/cases.json.gz),
one raw file per signal (gzip members back to back, as Firehose writes them). Output, under
tests/golden/compact/<signal>/: the raw file (raw.json.gz), the Parquet files compact.compact() wrote
(as its relpaths), and written.json: each file's metadata (rows, min/max ts, bloom m/k/n and bytes),
the summaries' files, and the day-filter digests by (day, hour, group).
"""
import base64
import gzip
import json
import os
import shutil
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
LEASYD = os.environ.get("LEASYD", os.path.join(HERE, "..", "..", "..", "..", "Leasyd"))
sys.path.insert(0, os.path.join(LEASYD, "services", "compaction"))
import compact  # noqa: E402

SIGNALS = {"logs": "obs-t-acme-logs", "traces": "obs-t-acme-traces", "metrics": "obs-t-acme-metrics",
           "profiles": "obs-t-acme-profiles"}
SKIP = {"split_by_resource", "split_by_items"}   # big; the other cases cover their shapes
H = 1_790_452_800 * 10**9   # 2026-09-26 20:00 UTC


def a(k, v):
    return {"key": k, "value": v}


# Shapes the ingest doesn't make but raw files can hold (older files, the collector writing to
# _incoming/ directly, JSON clients): odd numbers, enum names, duplicate keys, obs.* labels, NULLs.
ATTRS = [a("obs.tenant", {"stringValue": "x"}), a("s", {"stringValue": "v"}), a("s", {"stringValue": "dup"}),
         a("i", {"intValue": 5}), a("big", {"intValue": "123456789012345678901"}), a("d", {"doubleValue": 1e-7}),
         a("d2", {"doubleValue": 2.5e-5}), a("d3", {"doubleValue": 1e20}), a("d4", {"doubleValue": 100.0}),
         a("b", {"boolValue": False}), a("arr", {"arrayValue": {"values": [{"intValue": "1"}, {"doubleValue": 2.0}]}}),
         a("kv", {"kvlistValue": {"values": [a("k", {"stringValue": "\u00e9\u0001"})]}}), a("first-null", {"stringValue": None, "intValue": "7"}),
         a("empty", {}), a("plain", "text"), a("nullv", None), {"key": "novalue"}, a(7, {"stringValue": "numeric key"}),
         a("bytes", {"bytesValue": "AAE="}), a("d5", {"doubleValue": 2e-6}), a("both", {"stringValue": "s", "intValue": "9"}),
         a("int-and-double", {"intValue": None, "doubleValue": 1.5}), a("request.id", {"stringValue": "\u00a0 ReQ-\u0130\t "})]
RES = {"attributes": [a("service.name", {"stringValue": "edge svc/1"}), a("obs.tenant", {"stringValue": "t"}),
                      a("host.name", {"stringValue": "h"}), {"key": None, "value": {"stringValue": "nokey"}}]}
M = 60 * 10**9


def res(service, **attrs):
    return {"attributes": [a("service.name", {"stringValue": service})] + [a(k, {"stringValue": v}) for k, v in attrs.items()]}


def span(tid, sid, parent, t, dur=None, kind=2, code=0, name="op"):
    sp = {"traceId": tid, "spanId": sid, "name": name, "kind": kind, "startTimeUnixNano": str(t), "status": {"code": code}}
    if parent:
        sp["parentSpanId"] = parent
    if dur is not None:
        sp["endTimeUnixNano"] = str(t + dur)
    return sp


# For the summaries: services calling each other over minutes and hours, errors, platforms, details.
SUMMARY_SPANS = {"resourceSpans": [
    {"resource": res("web", **{"cloud.platform": "aws_lambda", "service.version": "1.2", "cloud.region": "us-east-1",
                               "host.name": "h1", "telemetry.sdk.language": "python"}),
     "scopeSpans": [{"spans": [span("t1", "w1", None, H + 10, 5000), span("t2", "w2", None, H + M + 1, 7000, code=2),
                               span("t3", "w3", None, H + 3600 * 10**9 + 5, 100), span("t4", "w4", "x", H + 20, 50, kind=1),
                               span("t5", "w5", "w1", H + 30, None, kind=None), span("t1", "w6", "w1", H + 40, 9, kind=3)]}]},
    {"resource": res("web", **{"cloud.platform": "aws_ecs"}),
     "scopeSpans": [{"spans": [span("t6", "e1", None, H + 50, 10)]}]},
    {"resource": res("api", **{"k8s.pod.name": "p1"}),
     "scopeSpans": [{"spans": [span("t1", "a1", "w6", H + 60, 30, kind=2), span("t1", "a2", "w6", H + 61, 30, kind=5, code=2),
                               span("t2", "a3", "w2", H + M + 2, 3, kind=2, code=2), span("t1", "a4", "a1", H + 62, 1, kind=3),
                               span("t3", "a5", "w3", H + 3600 * 10**9 + 6, 1), span("t9", "a6", "nobody", H + 70, 1)]}]},
    {"resource": res("db"), "scopeSpans": [{"spans": [span("t1", "d1", "a4", H + 63, 2, kind=2),
                                                       span("t1", "d1", "a4", H + 64, 2, kind=2, code=2)]}]},
]}
SUMMARY_LOGS = {"resourceLogs": [
    {"resource": res("shop-web", **{"telemetry.sdk.name": "leasyd-rum", "browser.name": "Safari"}),
     "scopeLogs": [{"logRecords": [{"timeUnixNano": str(H + 3600 * 10**9 + 9), "severityNumber": 17, "body": {"stringValue": "js_error x"},
                                    "traceId": "abc", "attributes": [a("rum.type", {"stringValue": "js_error"})]},
                                   {"timeUnixNano": str(H + 11), "severityNumber": 9, "body": {"stringValue": "page_view /"}}]}]},
    {"resource": res("other", **{"telemetry.sdk.name": "opentelemetry"}),
     "scopeLogs": [{"logRecords": [{"timeUnixNano": str(H + 12), "body": {"stringValue": "not rum"}}]}]},
]}

EDGE = {
    "logs": [{"resourceLogs": [{"resource": RES, "scopeLogs": [{"scope": {"name": 5, "version": "1"}, "logRecords": [
        {"timeUnixNano": str(H + 5), "observedTimeUnixNano": H + 6, "severityNumber": "9", "severityText": 3,
         "body": {"stringValue": "a"}, "attributes": ATTRS, "traceId": "", "spanId": "ABC"},
        {"timeUnixNano": "0", "observedTimeUnixNano": str(H + 7), "severityNumber": 9.6, "body": {"intValue": "12"}},
        {"timeUnixNano": " 1.7904528e18 ", "body": {"doubleValue": 1.5e-7}},
        {"timeUnixNano": 0, "body": {"kvlistValue": {"values": []}}},
        {"body": "plain"}, {"body": None}, {"body": {"boolValue": True}}, {"timeUnixNano": "x"},
        {"timeUnixNano": str(H + 3600 * 10**9 + 1), "body": {"stringValue": "next hour"}},
        {"timeUnixNano": "1.5e18", "severityNumber": True}]},
        {"scope": None, "logRecords": None}, {"logRecords": []}]},
        {"resource": None, "scopeLogs": [{"logRecords": [{"timeUnixNano": str(H + 9), "body": {"stringValue": "no resource"}}]}]},
        {"scopeLogs": [{"logRecords": [{"timeUnixNano": str(H + 9)}]}]}]}],
    "traces": [{"resourceSpans": [{"resource": RES, "scopeSpans": [{"scope": {"name": "s"}, "spans": [
        {"traceId": "T1", "spanId": "S1", "parentSpanId": "", "traceState": "", "name": "a", "kind": "SPAN_KIND_SERVER",
         "startTimeUnixNano": str(H + 1), "endTimeUnixNano": str(H + 1001), "status": {"code": "STATUS_CODE_ERROR", "message": ""},
         "attributes": ATTRS + [a("gen_ai.conversation.id", {"stringValue": ""}), a("session.id", {"stringValue": "sess"}),
                                a("gen_ai.usage.input_tokens", {"intValue": "12"}), a("gen_ai.usage.prompt_tokens", {"intValue": "99"}),
                                a("gen_ai.usage.output_tokens", {"stringValue": "1.6"}), a("gen_ai.usage.cost", {"doubleValue": 0.25}),
                                a("gen_ai.request.model", {"stringValue": "m1"}), a("gen_ai.tool.name", {"stringValue": "t"})],
         "events": [{"timeUnixNano": "0", "name": "e0"}, {"timeUnixNano": str(H + 2), "name": "e1", "attributes": [a("x", {"intValue": 1})]}],
         "links": [{"traceId": "", "spanId": "L", "traceState": ""}, {"traceId": "T9", "traceState": "k=v", "attributes": ATTRS[:3]}]},
        {"name": "b", "kind": 3, "startTimeUnixNano": H + 2, "status": {"code": 1}},
        {"name": "c", "kind": "bogus", "startTimeUnixNano": "0", "status": None, "events": None, "links": []},
        {"name": "d", "kind": "2", "startTimeUnixNano": str(H + 2), "endTimeUnixNano": "0", "status": {"code": "2"}},
        {"name": "same time", "startTimeUnixNano": str(H + 2)},
        {"name": 2.5e-5, "traceState": 1e-7, "startTimeUnixNano": str(H + 3)},
        {"name": "agent", "startTimeUnixNano": str(H + 4), "attributes": [a("gen_ai.conversation.id", {"stringValue": "c1"}),
                                                                         a("gen_ai.response.model", {"stringValue": "m2"}),
                                                                         a("gen_ai.request.model", {"stringValue": "m1"}),
                                                                         a("gen_ai.usage.cost", {"stringValue": "x"})]}]}]}]}],
    "metrics": [{"resourceMetrics": [{"resource": RES, "scopeMetrics": [{"scope": {"name": "m"}, "metrics": [
        {"name": "g", "unit": 1, "gauge": {"dataPoints": [
            {"timeUnixNano": str(H + 1), "asDouble": "NaN", "flags": 1, "attributes": ATTRS},
            {"timeUnixNano": str(H + 1), "asInt": "42", "startTimeUnixNano": "0"},
            {"timeUnixNano": str(H + 2), "asDouble": 1e-7, "asInt": "5"},
            {"timeUnixNano": str(H + 3), "asDouble": "Infinity"}, {"timeUnixNano": str(H + 4)}]}},
        {"name": "s", "sum": {"aggregationTemporality": "AGGREGATION_TEMPORALITY_CUMULATIVE", "isMonotonic": "true",
                              "dataPoints": [{"timeUnixNano": str(H + 1), "asInt": 7, "flags": "3"}]}},
        {"name": "s2", "sum": {"aggregationTemporality": 1, "isMonotonic": 1, "dataPoints": [{"timeUnixNano": str(H + 1), "asDouble": 2}]}},
        {"name": "h", "histogram": {"aggregationTemporality": "2", "dataPoints": [
            {"timeUnixNano": str(H + 5), "count": 10, "sum": "NaN", "min": 0, "max": "1.5", "bucketCounts": [1, "2", "x"],
             "explicitBounds": [1, "Infinity", 2.5e-5]},
            {"timeUnixNano": str(H + 5), "count": "3"}]}},
        {"name": "e", "exponentialHistogram": {"dataPoints": [
            {"timeUnixNano": str(H + 6), "count": "4", "scale": "3", "zeroCount": 1, "positive": {"offset": -2, "bucketCounts": ["1", 2]}},
            {"timeUnixNano": str(H + 6), "scale": 2.5, "negative": {"offset": "1"}}]}},
        {"name": "q", "summary": {"dataPoints": [{"timeUnixNano": str(H + 7), "count": "3", "sum": 0.5,
                                                  "quantileValues": [{"quantile": 0.5, "value": "1"}, {"value": 2}]},
                                                 {"timeUnixNano": str(H + 7)}]}},
        {"name": None, "gauge": {"dataPoints": [{"timeUnixNano": str(H + 1), "asDouble": 1}]}},
        {"gauge": {"dataPoints": [{"timeUnixNano": str(H), "asDouble": 3}]}},
        {"name": "two kinds", "gauge": {"dataPoints": [{"timeUnixNano": str(H), "asDouble": 1}]},
         "sum": {"dataPoints": [{"timeUnixNano": str(H), "asDouble": 2}]}},
        {"name": "nodata", "gauge": {"dataPoints": None}}, {"name": "nothing"}]}]}]}],
    "profiles": [{"resourceProfileRows": [{"resource": RES, "rows": [
        {"t": str(H + 1), "type": "cpu", "value": 5, "weight_ns": "250000000", "frames": ["main", "f", 3]},
        {"t": str(H + 1), "type": None, "value": "2", "weight_ns": "x", "frames": ["main"]},
        {"t": str(H + 2), "type": "alloc", "value": 0, "frames": ["main"]},
        {"t": str(H + 2), "type": "alloc", "value": -1, "frames": ["main"]},
        {"t": str(H + 2), "type": "alloc", "value": 1, "frames": []},
        {"t": str(H + 2), "type": "alloc", "value": 1, "frames": None},
        {"t": "0", "type": "alloc", "value": 3, "frames": ["x"]},
        {"type": "alloc", "value": 1.6, "frames": ["y", None]}]}]}],
}


def main():
    cases = json.loads(gzip.decompress(open(os.path.join(HERE, "..", "ingest", "cases.json.gz"), "rb").read()))
    for signal, stream in SIGNALS.items():
        records = [r for c in cases if c["name"] not in SKIP
                   for r in (c["expected"].get("records") or {}).get(stream, [])]
        out = os.path.join(HERE, signal)
        shutil.rmtree(out, ignore_errors=True)
        os.makedirs(out)
        extra = EDGE[signal] + {"traces": [SUMMARY_SPANS], "logs": [SUMMARY_LOGS]}.get(signal, [])
        records += [json.dumps(d, separators=(",", ":")) + "\n" for d in extra]
        raw = b"".join(gzip.compress(r.encode(), compresslevel=6, mtime=0) for r in records)
        with open(os.path.join(out, "raw.json.gz"), "wb") as f:
            f.write(raw)
        work = tempfile.mkdtemp()
        try:
            local = os.path.join(work, "raw.json.gz")
            shutil.copy(os.path.join(out, "raw.json.gz"), local)
            digests = {}
            written = compact.compact(signal, [local], os.path.join(work, "out"), "golden", "2026-09-26", "20",
                                      id_digests=digests, max_rows_per_file=40)
            summaries = compact.summarize(signal, written, os.path.join(work, "sum"), "golden")
            meta = {"written": [], "summaries": [], "digests": {}}
            for w in written:
                dst = os.path.join(out, "parquet", w["relpath"])
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copy(w["path"], dst)
                b = w["bloom"]
                meta["written"].append({k: w[k] for k in ("service", "dt", "hour", "part", "relpath", "rows", "min_ts", "max_ts")}
                                       | {"bloom": {"m": b.m, "k": b.k, "n": b.n, "bits": base64.b64encode(b.to_bytes()).decode()}})
            for s in summaries:
                dst = os.path.join(out, "summaries", s["table"], s["relpath"])
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copy(s["path"], dst)
                meta["summaries"].append({k: s[k] for k in ("table", "dt", "hour", "relpath", "rows", "min_ts", "max_ts")})
            for (day, hour), groups in sorted(digests.items()):
                for g, data in sorted(groups.items()):
                    meta["digests"][f"{day}/{hour}/{g}"] = base64.b64encode(bytes(data)).decode()
            with open(os.path.join(out, "written.json"), "w") as f:
                json.dump(meta, f, indent=1)
            print(signal, len(records), "records ->", len(written), "files,", sum(w["rows"] for w in written), "rows,",
                  len(summaries), "summary files")
        finally:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
