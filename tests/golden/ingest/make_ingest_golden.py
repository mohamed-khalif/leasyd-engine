"""Golden cases for the Rust ingest: requests run through the current Python ingest
(Leasyd's services/ingest), with what it answered, the records it stored and what it metered.

    LEASYD=/path/to/Leasyd python tests/golden/ingest/make_ingest_golden.py

writes tests/golden/ingest/cases.json.gz. Records are compared uncompressed (RECORD_COMPRESSION=none);
the Rust test checks gzip separately. Time is fixed (NOW), sampling without a trace id draws 0.5,
and DynamoDB is a fake table per case (caps, trials, drop rules, browser keys; meter updates kept).
"""
import base64
import gzip
import hashlib
import json
import math
import os
import sys

LEASYD = os.environ.get("LEASYD", os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "Leasyd"))
sys.path.insert(0, os.path.join(LEASYD, "services", "ingest"))
os.environ.update(AWS_DEFAULT_REGION="us-east-1", AWS_ACCESS_KEY_ID="testing", AWS_SECRET_ACCESS_KEY="testing",
                  RECORD_COMPRESSION="none", TENANTS_TABLE="obs-tenants", METER_FLUSH_S="0")

import droprules  # noqa: E402
import ingest  # noqa: E402
import rum  # noqa: E402
import sample_profiles as sp  # noqa: E402
from opentelemetry.proto.collector.profiles.v1development.profiles_service_pb2 import ExportProfilesServiceRequest  # noqa: E402
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest  # noqa: E402
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest  # noqa: E402
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest  # noqa: E402
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, ArrayValue, KeyValue, KeyValueList  # noqa: E402
from opentelemetry.proto.logs.v1.logs_pb2 import LogRecord, ResourceLogs, ScopeLogs  # noqa: E402
from opentelemetry.proto.metrics.v1 import metrics_pb2 as mp  # noqa: E402
from opentelemetry.proto.common.v1.common_pb2 import InstrumentationScope  # noqa: E402
from opentelemetry.proto.resource.v1.resource_pb2 import Resource  # noqa: E402
from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans, Span, Status  # noqa: E402

import time as _time  # noqa: E402
_gmtime = _time.gmtime
NOW = 1_790_452_830.25          # 2026-09-26 20:00:30.25 UTC
H = int(1_790_452_800 * 1e9)     # 20:00 in ns
TRACE = bytes.fromhex("5b8efff798038103d269b633813fc60c")
TRACE2 = bytes.fromhex("0af7651916cd43dd8448eb211c80319c")
SPAN = bytes.fromhex("051581bf3cb55c13")


class FakeDdb:
    def __init__(self, items):
        self.items, self.updates = items, []

    def get_item(self, TableName, Key, **kw):
        item = self.items.get(Key["pk"]["S"])
        return {"Item": item} if item is not None else {}

    def update_item(self, TableName, Key, UpdateExpression, ExpressionAttributeNames, ExpressionAttributeValues):
        names = ExpressionAttributeNames
        counts = {names[f"#c{i}"]: int(ExpressionAttributeValues[f":c{i}"]["N"])
                  for i in range(len([k for k in names if k.startswith("#c")]))}
        self.updates.append({"pk": Key["pk"]["S"], "day": ExpressionAttributeValues[":d"]["S"],
                             "tenant": ExpressionAttributeValues[":t"]["S"], "counts": counts})


class FakeFirehose:
    class exceptions:
        class ResourceNotFoundException(Exception): pass
        class ServiceUnavailableException(Exception): pass
        class ResourceInUseException(Exception): pass

    def __init__(self):
        self.puts = []

    def put_record_batch(self, DeliveryStreamName, Records):
        for r in Records:
            self.puts.append((DeliveryStreamName, r["Data"]))
        return {"FailedPutCount": 0, "RequestResponses": [{"RecordId": "x"} for _ in Records]}


def run(case):
    """Runs one case through the Python ingest -> the expected outcome."""
    table = case.get("table", {})
    ddb = FakeDdb({pk: _ddb_item(v) for pk, v in table.items()})
    fh = FakeFirehose()
    ingest.ddb, ingest.firehose = ddb, fh
    ingest.meter = ingest.Meter()
    rum._keys.clear()
    ingest.time.time = lambda: NOW
    ingest.time.gmtime = lambda *a: _gmtime(a[0] if a and a[0] is not None else NOW)
    ingest.time.time_ns = lambda: int(NOW * 1e9)
    droprules.random.random = lambda: 0.5
    ingest.meter.flushed_at = NOW
    out = ingest.handler(case["event"], None)
    streams = {}
    for stream, data in fh.puts:
        streams.setdefault(stream, []).append(data.decode())
    return {"response": out, "records": streams, "meter": ddb.updates}


def _ddb_item(v):
    out = {}
    for k, x in v.items():
        if isinstance(x, bool):
            out[k] = {"BOOL": x}
        elif isinstance(x, int):
            out[k] = {"N": str(x)}
        elif isinstance(x, list):
            out[k] = {"L": [{"S": s} for s in x]}
        else:
            out[k] = {"S": x}
    return out


def ev(body, path="/v1/logs", ctype="application/x-protobuf", tenant="acme", gz=False, headers=None, method="POST",
       qs=None, b64=None):
    if isinstance(body, str):
        body = body.encode()
    if gz:
        body = gzip.compress(body, mtime=0)
    h = {"Content-Type": ctype, **({"Content-Encoding": "gzip"} if gz else {}), **(headers or {})}
    binary = b64 if b64 is not None else (ctype.startswith("application/x-protobuf") or gz)
    e = {"path": path, "httpMethod": method, "headers": h,
         "body": base64.b64encode(body).decode() if binary else body.decode(), "isBase64Encoded": binary,
         "requestContext": {"authorizer": {"tenant": tenant}} if tenant else {}}
    if qs:
        e["queryStringParameters"] = qs
    return e


def kv(k, v):
    if isinstance(v, bool):
        return KeyValue(key=k, value=AnyValue(bool_value=v))
    if isinstance(v, int):
        return KeyValue(key=k, value=AnyValue(int_value=v))
    if isinstance(v, float):
        return KeyValue(key=k, value=AnyValue(double_value=v))
    if isinstance(v, bytes):
        return KeyValue(key=k, value=AnyValue(bytes_value=v))
    if isinstance(v, list):
        return KeyValue(key=k, value=AnyValue(array_value=ArrayValue(values=[kv("", x).value for x in v])))
    if isinstance(v, dict):
        return KeyValue(key=k, value=AnyValue(kvlist_value=KeyValueList(values=[kv(a, b) for a, b in v.items()])))
    return KeyValue(key=k, value=AnyValue(string_value=v))


def res(service, **extra):
    return Resource(attributes=[kv("service.name", service), *[kv(k, v) for k, v in extra.items()]])


def logs_pb(n=3, service="api", body="hello", t0=H, sev=9, trace=TRACE, attrs=None, extra_res=None):
    return ExportLogsServiceRequest(resource_logs=[ResourceLogs(
        resource=res(service, **(extra_res or {})), schema_url="https://opentelemetry.io/schemas/1.21.0",
        scope_logs=[ScopeLogs(scope=InstrumentationScope(name="app", version="1.2"), log_records=[
            LogRecord(time_unix_nano=t0 + i, observed_time_unix_nano=t0 + i + 5, severity_number=sev,
                      severity_text="Info", body=AnyValue(string_value=f"{body} {i}"), trace_id=trace, span_id=SPAN,
                      flags=1, attributes=[kv("request.id", f"r{i}"), *[kv(k, v) for k, v in (attrs or {}).items()]])
            for i in range(n)])])]).SerializeToString()


def traces_pb():
    spans = []
    for i, (name, kind, code, dur) in enumerate([("GET /a", 2, 0, 5_000_000), ("db", 3, 2, 50_000_000),
                                                 ("health", 2, 1, 100_000), ("q", 5, 0, 0)]):
        spans.append(Span(trace_id=TRACE if i % 2 == 0 else TRACE2, span_id=bytes([i + 1] * 8),
                          parent_span_id=SPAN if i else b"", name=name, kind=kind, trace_state="k=v" if i == 1 else "",
                          start_time_unix_nano=H + i * 1000, end_time_unix_nano=H + i * 1000 + dur,
                          attributes=[kv("http.route", "/a"), kv("n", i), kv("ratio", 0.5 * i), kv("ok", i % 2 == 0),
                                      kv("list", ["x", 1]), kv("map", {"a": "b"}), kv("raw", b"\x00\xff")],
                          events=[Span.Event(time_unix_nano=H + 7, name="exception",
                                             attributes=[kv("exception.message", "boom é")])] if code == 2 else [],
                          links=[Span.Link(trace_id=TRACE2, span_id=SPAN, flags=256)] if i == 3 else [],
                          status=Status(code=code, message="err" if code == 2 else ""), flags=0x101,
                          dropped_attributes_count=i))
    return ExportTraceServiceRequest(resource_spans=[
        ResourceSpans(resource=res("shop", **{"obs.tenant": "evil", "host.name": "h1"}),
                      scope_spans=[ScopeSpans(scope=InstrumentationScope(name="otel"), spans=spans)])]).SerializeToString()


def metrics_pb(t=H):
    ex = mp.Exemplar(time_unix_nano=t, as_double=1.5, trace_id=TRACE, span_id=SPAN,
                     filtered_attributes=[kv("user", "u1")])
    point = dict(start_time_unix_nano=t - 60_000_000_000, time_unix_nano=t, attributes=[kv("route", "/a")])
    ms = [
        mp.Metric(name="cpu", unit="1", description="CPU", gauge=mp.Gauge(data_points=[
            mp.NumberDataPoint(as_double=0.25, **point), mp.NumberDataPoint(as_double=0.0, **point),
            mp.NumberDataPoint(as_double=float("nan"), **point), mp.NumberDataPoint(as_double=float("inf"), **point),
            mp.NumberDataPoint(as_double=1e300, **point), mp.NumberDataPoint(as_double=-0.0, **point)])),
        mp.Metric(name="requests", sum=mp.Sum(aggregation_temporality=2, is_monotonic=True, data_points=[
            mp.NumberDataPoint(as_int=42, exemplars=[ex], **point), mp.NumberDataPoint(as_int=0, **point),
            mp.NumberDataPoint(as_int=-7, flags=1, **point)])),
        mp.Metric(name="latency", unit="ms", histogram=mp.Histogram(aggregation_temporality=1, data_points=[
            mp.HistogramDataPoint(count=10, sum=12.5, min=0.0, max=9.75, bucket_counts=[1, 0, 9],
                                  explicit_bounds=[1.0, 5.0], exemplars=[ex], **point),
            mp.HistogramDataPoint(count=0, bucket_counts=[], **point)])),
        mp.Metric(name="exp", exponential_histogram=mp.ExponentialHistogram(aggregation_temporality=2, data_points=[
            mp.ExponentialHistogramDataPoint(count=5, sum=3.0, scale=-2, zero_count=1, zero_threshold=1e-9,
                                             positive=mp.ExponentialHistogramDataPoint.Buckets(offset=-3, bucket_counts=[1, 2]),
                                             negative=mp.ExponentialHistogramDataPoint.Buckets(offset=0, bucket_counts=[1]),
                                             min=-1.0, max=2.5, **point)])),
        mp.Metric(name="summary", summary=mp.Summary(data_points=[
            mp.SummaryDataPoint(count=3, sum=0.6, quantile_values=[
                mp.SummaryDataPoint.ValueAtQuantile(quantile=0.0, value=0.1),
                mp.SummaryDataPoint.ValueAtQuantile(quantile=0.99, value=0.3)], **point)])),
        mp.Metric(name="empty", gauge=mp.Gauge()),
        mp.Metric(name="nodata"),
        mp.Metric(name="meta", metadata=[kv("m", "v")], gauge=mp.Gauge(data_points=[mp.NumberDataPoint(as_int=1, **point)])),
    ]
    return ExportMetricsServiceRequest(resource_metrics=[mp.ResourceMetrics(
        resource=res("api"), scope_metrics=[mp.ScopeMetrics(scope=InstrumentationScope(name="m"), metrics=ms)])]
    ).SerializeToString()


def cw_metrics_body():
    lines = [
        {"metric_stream_name": "s", "account_id": "123456789012", "region": "us-east-1", "namespace": "AWS/Lambda",
         "metric_name": "Duration", "dimensions": {"FunctionName": "checkout", "Resource": "checkout:prod"},
         "timestamp": 1790452800000, "value": {"max": 812.0, "min": 3.1, "sum": 4210.5, "count": 37.0}, "unit": "Milliseconds"},
        {"namespace": "AWS/Lambda", "metric_name": "ConcurrentExecutions", "dimensions": {},
         "timestamp": 1790452800000, "value": {"max": 2.0, "min": 0.0, "sum": 2.5, "count": 2.5}, "unit": "Count",
         "account_id": "123456789012", "region": "us-east-1"},
        {"namespace": "AWS/SQS", "metric_name": "NumberOfMessagesSent", "dimensions": {"QueueName": "q"},
         "timestamp": "1790452860000", "value": {"sum": 3, "count": 3.5}, "unit": "Weird", "region": "eu-west-1"},
        {"namespace": "MyApp/Orders", "metric_name": "CPUUtilization", "dimensions": {"Host": 7},
         "timestamp": 1790452800000, "value": {"max": 1, "min": None, "sum": 1, "count": 1}},
        {"namespace": "AWS/Lambda", "metric_name": "Duration", "dimensions": {"FunctionName": "checkout"},
         "timestamp": 1790452860000, "value": {"max": 1.0, "min": 1.0, "sum": 1.0, "count": 1.0}, "unit": "Milliseconds",
         "account_id": "123456789012", "region": "us-east-1"},
        {"namespace": "AWS/Lambda", "metric_name": "Bad", "timestamp": "x", "value": {}},
        {"namespace": 5, "metric_name": "Bad", "timestamp": 1, "value": {}},
    ]
    data = "\n".join(json.dumps(x) for x in lines[:3]) + "\r\n\n" + "\n".join(json.dumps(x) for x in lines[3:])
    return json.dumps({"requestId": "req-1", "timestamp": 1, "records": [
        {"data": base64.b64encode(data.encode()).decode()}, {"data": ""}]})


def cw_logs_body():
    events = [
        {"id": "1", "timestamp": 1790452800123, "message": "START RequestId: 8f5a6c2e-1d2b-4c3a-9e8f-0a1b2c3d4e5f Version: $LATEST\n"},
        {"id": "2", "timestamp": 1790452800200, "message": "REPORT RequestId: 8f5a6c2e-1d2b-4c3a-9e8f-0a1b2c3d4e5f\tDuration: 12.34 ms\tBilled Duration: 13 ms\tMemory Size: 128 MB\tMax Memory Used: 70 MB\tInit Duration: 150.5 ms\t"},
        {"id": "3", "timestamp": 1790452800300, "message": "[ERROR] something failed 1-5f84c7a1-6b8c0c0e8a1b2c3d4e5f6a7b here"},
        {"id": "4", "timestamp": 1790452800400, "message": json.dumps({"level": "warn", "message": "slow", "trace_id": "0AF7651916CD43DD8448EB211C80319C", "span_id": "051581BF3CB55C13", "user": {"id": 5}, "n": 3, "f": 1.5, "ok": True, "requestId": "abc", "empty": ""})},
        {"id": "5", "timestamp": "1790452800500", "message": "2026-09-26T20:00:00Z\t8f5a6c2e-1d2b-4c3a-9e8f-0a1b2c3d4e5f\tINFO\thello"},
        {"id": "6", "timestamp": 1790452800600, "message": "level=debug msg=hi"},
        {"id": "7", "timestamp": 1790452800700, "message": json.dumps({"type": "platform.report", "record": {"requestId": "r1", "metrics": {"durationMs": 1.5, "billedDurationMs": 2, "memorySizeMB": 128, "maxMemoryUsedMB": 60}}})},
        {"id": "8", "timestamp": 1790452800800, "message": json.dumps({"type": "platform.start", "record": {"requestId": "r2"}})},
        {"id": "9", "timestamp": 1790452800900, "message": json.dumps({"severity": "17", "msg": ["a", 1]})},
        {"id": "10", "timestamp": None, "message": "no time"},
        {"id": "11", "timestamp": 1000, "message": "too old"},
        {"id": "12", "timestamp": 1790452801000, "message": "Info about something"},
        {"id": "13", "timestamp": 1790452801100, "message": "  WARN: disk"},
        {"id": "14", "timestamp": 1790452801200, "message": "{not json}"},
    ]
    msgs = [
        {"messageType": "DATA_MESSAGE", "owner": "123456789012", "logGroup": "/aws/lambda/checkout",
         "logStream": "2026/09/26/[$LATEST]ab12", "subscriptionFilters": ["leasyd"], "logEvents": events},
        {"messageType": "CONTROL_MESSAGE", "owner": "CloudwatchLogs", "logGroup": "", "logStream": "", "logEvents": []},
        {"messageType": "DATA_MESSAGE", "owner": "123456789012", "logGroup": "/ecs/shop",
         "logStream": "ecs/web/0123456789abcdef0123456789abcdef", "logEvents": [{"id": "e", "timestamp": 1790452800000, "message": "ERROR: boom"}]},
        {"messageType": "DATA_MESSAGE", "owner": "123456789012", "logGroup": "/aws/rds/instance/db1/error",
         "logStream": "db1", "logEvents": [{"id": "r", "timestamp": 1790452800000, "message": "FATAL x"}]},
        {"messageType": "DATA_MESSAGE", "owner": "123456789012", "logGroup": "API-Gateway-Execution-Logs_abc123/prod",
         "logStream": "s", "logEvents": [{"id": "a", "timestamp": 1790452800000, "message": "plain"}]},
        {"messageType": "DATA_MESSAGE", "owner": "", "logGroup": "/custom/group", "logStream": "s",
         "logEvents": [{"id": "c", "timestamp": 1790452800000, "message": "x"}, "notadict"]},
    ]
    rec1 = gzip.compress(json.dumps(msgs[0]).encode(), mtime=0)
    rec2 = (json.dumps(msgs[1]) + "\n" + json.dumps(msgs[2])).encode()
    rec3 = (json.dumps(msgs[3]) + json.dumps(msgs[4]) + "  " + json.dumps(msgs[5])).encode()
    return json.dumps({"requestId": "req-2", "records": [{"data": base64.b64encode(r).decode()} for r in (rec1, rec2, rec3)]})


def rum_body():
    return json.dumps({"k": KEY, "app": "Shop <Web> é", "env": "prod!", "sid": "abcdef0123456789", "events": [
        {"type": "page_view", "t": 1790452800000.5, "page": "/product/1YMWWN1N4O/x", "pv": "0123abcd", "title": "Shop",
         "spa": 1, "referrer": "", "nav": "navigate", "ttfb_ms": 12, "dom_ms": "300.5", "load_ms": None, "transfer_bytes": 1e13},
        {"type": "web_vital", "t": 1790452800001, "page": "/", "name": "lcp", "value": 2400, "rating": "good"},
        {"type": "web_vital", "t": 1790452800002, "page": "/", "name": "CLS", "value": 0.123456789, "rating": "poor"},
        {"type": "web_vital", "name": "XYZ", "value": 1},
        {"type": "js_error", "t": 1790452800003, "page": "https://cdn.example.com/a/12345678/b", "message": "x\x00y",
         "line": "12", "column": 3.9, "stack": "at f"},
        {"type": "js_error", "t": 1790452800003, "message": ""},
        {"type": "api_call", "t": 1790452800004, "page": "/c", "method": "post", "url": "https://api.example.com/v1/orders/550e8400-e29b-41d4-a716-446655440000",
         "status": 503, "duration_ms": 1234.5, "trace_id": "0AF7651916CD43DD8448EB211C80319C"},
        {"type": "api_call", "t": 1790452800005, "url": "/x", "status": 0, "duration_ms": 0},
        {"type": "api_call", "t": "bad"},
        {"type": "nope"}, "str",
    ]})


KEY = "pub_" + "A" * 24
ORIGIN = "https://shop.example.com"


def json_logs():
    return json.dumps({"resourceLogs": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "web é"}},
                                    {"key": "obs.tenant", "value": {"stringValue": "x"}}], "droppedAttributesCount": 0},
        "scopeLogs": [{"scope": {}, "logRecords": [
            {"timeUnixNano": str(H), "severityNumber": 13, "body": {"stringValue": "café 😀 \"q\" \t"},
             "attributes": [{"key": "n", "value": {"intValue": 5}}, {"key": "d", "value": {"doubleValue": 1.50}},
                            {"key": "e", "value": {"doubleValue": 1e-7}}, {"key": "big", "value": {"intValue": "123456789012345678901"}}],
             "traceId": "5b8efff798038103d269b633813fc60c", "extra": [1, 2.0, None, True, {"z": 1, "a": 2}]},
            {"timeUnixNano": H + 1, "observedTimeUnixNano": "0", "body": {"stringValue": "num time"}},
            {"timeUnixNano": "0", "observedTimeUnixNano": str(H), "body": {"stringValue": "observed only"}},
            {"body": {"stringValue": "no time"}},
        ]}, {"scope": {"name": "noitems"}}]}]}, ensure_ascii=False)


def big_logs(n_res=3, per=2600, body_len=150):
    out = ExportLogsServiceRequest()
    for r in range(n_res):
        rl = out.resource_logs.add(resource=res(f"svc{r}"))
        sl = rl.scope_logs.add(scope=InstrumentationScope(name="s"))
        for i in range(per):
            sl.log_records.add(time_unix_nano=H + i, severity_number=9, body=AnyValue(string_value="x" * body_len + str(i)),
                               attributes=[kv("i", i)])
    return out.SerializeToString()


def huge_items():
    out = ExportLogsServiceRequest()
    rl = out.resource_logs.add(resource=res("huge"))
    sl = rl.scope_logs.add()
    sl.log_records.add(time_unix_nano=H, body=AnyValue(string_value="é" * 600_000), attributes=[kv("a", "b")])
    sl.log_records.add(time_unix_nano=H, body=AnyValue(string_value="small"))
    sl.log_records.add(time_unix_nano=H, body=AnyValue(int_value=1), attributes=[kv("blob", "y" * 1_100_000)])
    t = ExportTraceServiceRequest()
    ss = t.resource_spans.add(resource=res("huge")).scope_spans.add()
    ss.spans.add(trace_id=TRACE, span_id=SPAN, name="big", start_time_unix_nano=H, end_time_unix_nano=H + 1,
                 attributes=[kv("blob", "z" * 1_100_000)])
    ss.spans.add(trace_id=TRACE, span_id=SPAN, name="ok", start_time_unix_nano=H, end_time_unix_nano=H + 1)
    return out.SerializeToString(), t.SerializeToString()


RULES = [
    {"id": "r0", "signal": "logs", "enabled": False, "keep_percent": 0, "conditions": [{"field": "service", "op": "=", "value": "api"}]},
    {"id": "r1", "signal": "logs", "keep_percent": 0, "conditions": [{"field": "severity_number", "op": "<", "value": 9}]},
    {"id": "r2", "signal": "logs", "keep_percent": 50, "conditions": [{"field": "attributes.request.id", "op": "in", "value": ["r0", "r1", "r2", "r3"]}]},
    {"id": "r3", "signal": "logs", "keep_percent": 0, "conditions": [{"field": "body", "op": "contains", "value": "DROPME"}]},
    {"id": "r4", "signal": "logs", "keep_percent": 0, "conditions": [{"field": "resource.k8s.namespace.name", "op": "=", "value": "kube-system"}]},
    {"id": "bad", "signal": "logs", "keep_percent": 0, "conditions": [{"field": "x", "op": "~", "value": 1}]},
    {"id": "t1", "signal": "traces", "keep_percent": 0, "conditions": [{"field": "name", "op": "=", "value": "health"}]},
    {"id": "t2", "signal": "traces", "keep_percent": 100, "conditions": [{"field": "status_code", "op": "=", "value": 2}]},
    {"id": "t3", "signal": "traces", "keep_percent": 30, "conditions": [{"field": "duration_ns", "op": ">=", "value": 1000000}]},
    {"id": "t4", "signal": "traces", "keep_percent": 0, "conditions": [{"field": "kind", "op": "!=", "value": 2}, {"field": "attributes.ok", "op": "=", "value": "true"}]},
    {"id": "m1", "signal": "metrics", "keep_percent": 0, "conditions": [{"field": "metric_name", "op": "=", "value": "cpu"}]},
    {"id": "m2", "signal": "metrics", "keep_percent": 60, "conditions": [{"field": "attributes.route", "op": "contains", "value": "/A"}]},
]


def cases():
    t = {"tenant#acme": {"pk": "tenant#acme"}}
    capped = {"tenant#acme": {"daily_cap_bytes": 1000}, f"meter#acme#2026-09-26": {"bytes": 1000}}
    small_cap = {"tenant#acme": {"daily_cap_bytes": 1_000_000}, f"meter#acme#2026-09-26": {"bytes": 10}}
    rules = {**t, "drop#acme": {"rules_json": json.dumps(RULES)}}
    old_t = int((NOW - 31 * 86400) * 1e9)
    fut_t = int((NOW + 7200) * 1e9)
    mixed = ExportLogsServiceRequest.FromString(logs_pb(2))
    rl = mixed.resource_logs[0].scope_logs[0]
    rl.log_records.add(time_unix_nano=1790452800000, body=AnyValue(string_value="ms"))
    rl.log_records.add(time_unix_nano=old_t, body=AnyValue(string_value="old"))
    rl.log_records.add(time_unix_nano=fut_t, body=AnyValue(string_value="future"))
    big_mixed = mixed.SerializeToString()
    huge_logs, huge_traces = huge_items()
    sev_mix = ExportLogsServiceRequest.FromString(logs_pb(4, sev=5))
    sev_mix.resource_logs.append(ResourceLogs.FromString(ExportLogsServiceRequest.FromString(
        logs_pb(4, service="web", body="keep DROPME?", trace=b"")).resource_logs[0].SerializeToString()))
    sev_mix.resource_logs.append(ResourceLogs.FromString(ExportLogsServiceRequest.FromString(
        logs_pb(6, service="api", trace=TRACE2)).resource_logs[0].SerializeToString()))
    sev_mix.resource_logs.append(ResourceLogs.FromString(ExportLogsServiceRequest.FromString(
        logs_pb(2, service="ks", extra_res={"k8s.namespace.name": "kube-system"})).resource_logs[0].SerializeToString()))
    prof = sp.checkout(H)
    prof_old = sp.checkout(old_t)
    browser_key = {f"key#{hashlib.sha256(KEY.encode()).hexdigest()}":
                   {"tenant": "acme", "scope": "browser", "status": "active", "origins": [ORIGIN]}}
    ua = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1"
    yield "logs_pb", ev(logs_pb(extra_res={"obs.tenant": "evil", "k": ["a", 1.5]})), t
    yield "logs_pb_gzip", ev(logs_pb(), gz=True), t
    yield "logs_pb_charset", ev(logs_pb(), ctype="application/x-protobuf; charset=utf-8"), t
    yield "logs_json", ev(json_logs(), ctype="application/json"), t
    yield "logs_json_gzip_b64", ev(json_logs(), ctype="application/json", gz=True), t
    yield "traces_pb", ev(traces_pb(), path="/v1/traces/"), t
    yield "metrics_pb", ev(metrics_pb(), path="/v1/metrics"), t
    yield "metrics_json", ev(json.dumps({"resourceMetrics": [{"scopeMetrics": [{"metrics": [
        {"name": "g", "gauge": {"dataPoints": [{"timeUnixNano": str(H), "asDouble": 1}, {"timeUnixNano": "1", "asInt": "2"}]}},
        {"name": "nokind"}, {"name": "s", "sum": {"dataPoints": []}}]}]}]}), path="/v1/metrics", ctype="application/json"), t
    yield "refused_times_pb", ev(big_mixed), t
    yield "refused_times_json", ev(json.dumps({"resourceSpans": [{"scopeSpans": [{"spans": [
        {"name": "a", "startTimeUnixNano": str(old_t)}, {"name": "b", "startTimeUnixNano": "1790452800000"},
        {"name": "c", "startTimeUnixNano": str(H)}]}]}]}), path="/v1/traces", ctype="application/json"), t
    yield "refused_metrics_pb", ev(metrics_pb(old_t), path="/v1/metrics"), t
    yield "split_by_resource", ev(big_logs(3, 2600)), t
    yield "split_by_items", ev(big_logs(1, 9000)), t
    yield "huge_log_items", ev(huge_logs), t
    yield "huge_span", ev(huge_traces, path="/v1/traces"), t
    yield "drop_rules_logs", ev(sev_mix.SerializeToString()), rules
    yield "drop_rules_traces", ev(traces_pb(), path="/v1/traces"), rules
    yield "drop_rules_metrics", ev(metrics_pb(), path="/v1/metrics"), rules
    sampled = ExportLogsServiceRequest()
    ss = sampled.resource_logs.add(resource=res("api")).scope_logs.add()
    for i in range(200):
        tid = hashlib.sha256(str(i).encode()).digest()[:16]
        ss.log_records.add(time_unix_nano=H + i, severity_number=9, body=AnyValue(string_value=f"m{i}"),
                           trace_id=tid, attributes=[kv("request.id", f"r{i % 4}")])
    yield "drop_rules_sampled", ev(sampled.SerializeToString()), rules
    unordered = ExportProfilesServiceRequest.FromString(prof.SerializeToString())
    for rp in unordered.resource_profiles:
        for sc in rp.scope_profiles:
            for pr in sc.profiles:
                # Each stack again, earlier in the same minute: the row keeps the earliest time.
                copies = []
                for smp in pr.samples:
                    c = type(smp).FromString(smp.SerializeToString())
                    stamps = [x + 30_000_000_000 for x in smp.timestamps_unix_nano]
                    del smp.timestamps_unix_nano[:]
                    smp.timestamps_unix_nano.extend(stamps)
                    del c.timestamps_unix_nano[:]
                    c.timestamps_unix_nano.append(H + 1)
                    copies.append(c)
                pr.samples.extend(copies)
    yield "profiles_unordered", ev(unordered.SerializeToString(), path="/v1/profiles"), t
    yield "empty_request", ev(ExportLogsServiceRequest().SerializeToString()), t
    yield "wrong_signal_json", ev(json.dumps({"resourceSpans": [{"x": 1}]}), ctype="application/json"), t
    yield "bad_json", ev("{nope", ctype="application/json"), t
    yield "json_not_object", ev("[1]", ctype="application/json"), t
    yield "bad_protobuf", ev(b"\x0a\xff\xff"), t
    yield "unsupported_type", ev("x", ctype="text/plain"), t
    yield "unknown_path", ev("x", path="/v1/nope"), t
    yield "no_tenant", ev("x", tenant=None), t
    yield "bad_gzip", {**ev(b"\x1f\x8bnot gzip"), "headers": {"Content-Type": "application/x-protobuf", "Content-Encoding": "gzip"}}, t
    yield "over_cap", ev(logs_pb()), capped
    yield "under_cap", ev(logs_pb()), small_cap
    yield "trial_ended", ev(logs_pb()), {"tenant#acme": {"trial_ends_at": "2026-09-01T00:00:00Z"}}
    yield "trial_running", ev(logs_pb()), {"tenant#acme": {"trial_ends_at": "2026-12-01T00:00:00Z"}}
    yield "billing_canceled", ev(logs_pb()), {"tenant#acme": {"billing_status": "canceled"}}
    yield "cw_metrics", ev(cw_metrics_body(), path="/v1/aws/cloudwatch-metrics", ctype="application/json",
                           headers={"X-Amz-Firehose-Request-Id": "hdr-1"}), t
    yield "cw_metrics_bad", ev(json.dumps({"records": [{"data": "!!"}]}), path="/v1/aws/cloudwatch-metrics",
                               ctype="application/json"), t
    yield "cw_metrics_capped", ev(cw_metrics_body(), path="/v1/aws/cloudwatch-metrics", ctype="application/json"), capped
    yield "cw_logs", ev(cw_logs_body(), path="/v1/aws/cloudwatch-logs", ctype="application/json", gz=True,
                        headers={"X-Amz-Firehose-Common-Attributes": json.dumps({"commonAttributes": {"cloud.region": "eu-west-1"}})}), rules
    yield "cw_logs_bad", ev(json.dumps({"records": [{"data": base64.b64encode(b"not json").decode()}]}),
                            path="/v1/aws/cloudwatch-logs", ctype="application/json"), t
    yield "profiles_pb", ev(prof.SerializeToString(), path="/v1/profiles"), t
    from google.protobuf import json_format
    yield "profiles_json", ev(json_format.MessageToJson(prof), path="/v1/profiles", ctype="application/json"), t
    yield "profiles_old", ev(prof_old.SerializeToString(), path="/v1/profiles"), t
    yield "profiles_old_json", ev(json_format.MessageToJson(prof_old), path="/v1/profiles", ctype="application/json"), t
    yield "profiles_bad", ev(b"\x0a\x05", path="/v1/profiles"), t
    yield "rum", ev(rum_body(), path="/v1/rum", ctype="text/plain", tenant=None,
                    headers={"Origin": ORIGIN + "/", "User-Agent": ua}), {**t, **browser_key}
    yield "rum_qs_key_referer", ev(json.dumps({"events": [{"type": "page_view", "t": 1790452800000, "page": "/"}]}),
                                   path="/v1/rum", ctype="text/plain", tenant=None, qs={"k": KEY},
                                   headers={"Referer": ORIGIN + "/page?x", "User-Agent": "Mozilla/5.0 (Windows NT 10.0) Chrome/120.0"}), {**t, **browser_key}
    yield "rum_bad_origin", ev(rum_body(), path="/v1/rum", ctype="text/plain", tenant=None,
                               headers={"Origin": "https://evil.example.com"}), {**t, **browser_key}
    yield "rum_bad_key", ev(json.dumps({"k": "pub_x"}), path="/v1/rum", ctype="text/plain", tenant=None,
                            headers={"Origin": ORIGIN}), {**t, **browser_key}
    yield "rum_preflight", {**ev("", path="/v1/rum", tenant=None, headers={"Origin": ORIGIN}), "httpMethod": "OPTIONS"}, t
    yield "rum_no_events", ev(json.dumps({"k": KEY}), path="/v1/rum", ctype="text/plain", tenant=None,
                              headers={"Origin": ORIGIN}), {**t, **browser_key}
    yield "rum_capped", ev(rum_body(), path="/v1/rum", ctype="text/plain", tenant=None,
                           headers={"Origin": ORIGIN}), {**capped, **browser_key}


def main():
    out = []
    for name, event, table in cases():
        case = {"name": name, "event": event, "table": table, "now": NOW}
        try:
            case["expected"] = run(case)
        except Exception as e:   # the Python ingest failing is a 500 from Lambda
            case["expected"] = {"error": f"{type(e).__name__}: {e}"}
        out.append(case)
        exp = case["expected"]
        print(name, exp.get("response", {}).get("statusCode"), {k: len(v) for k, v in exp.get("records", {}).items()},
              exp.get("error", ""))
    path = os.path.join(os.path.dirname(__file__), "cases.json.gz")
    text = json.dumps(out, ensure_ascii=True, allow_nan=False, default=_default) + "\n"
    with open(path, "wb") as f:
        f.write(gzip.compress(text.encode(), mtime=0))
    print(f"{len(out)} cases -> {path} ({os.path.getsize(path) // 1024} KB)")


def _default(x):
    raise TypeError(type(x))


if __name__ == "__main__":
    main()
