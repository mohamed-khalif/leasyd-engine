"""SQL golden cases: 30 minutes of the demo (the shop, its Kubernetes cluster and GPUs, browser
events, CPU profiles) put through the current engine's real fast lane in process (its LocalEngine,
over in-memory AWS), exported as fixture Parquet per SQL table (tests/fixtures/sql/<table>/), then
every SQL query Leasyd itself sends (the Kubernetes and GPU pages, the SQL page's examples, the AI
SRE's and investigator's queries, the Services, APM, Web and profiling pages') run by that engine,
its answers recorded in sql_expected.json. The Rust engine's SQL must give the same answers.

    python3 tests/golden/make_sql_golden.py /path/to/Leasyd
(needs duckdb, boto3, moto, the protobuf packages the ingest uses, and node with the web app's
node_modules for the pages' queries)
"""
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURES = os.path.join(HERE, "..", "fixtures", "sql")
DAY0 = int(datetime(2026, 10, 14, tzinfo=timezone.utc).timestamp()) // 60
START, END = DAY0 + 13 * 60, DAY0 + 13 * 60 + 30      # 13:00-13:30 UTC: the demo's incident starts 13:05
T0, T1 = (datetime.fromtimestamp(m * 60, timezone.utc) for m in (START, END))
TABLE_DIRS = {"logs": "logs", "traces": "spans", "metrics": "metrics", "profiles": "profiles",
              "svc_1m": "svc_1m", "edge_1m": "edge_1m", "rum": "rum"}


def corpus(leasyd):
    """{name: sql}: what Leasyd sends."""
    sys.path.insert(0, os.path.join(leasyd, "services", "shared"))
    sys.path.insert(0, os.path.join(leasyd, "services", "investigator"))
    out = {}
    web = os.path.join(leasyd, "services", "web")
    infra = json.loads(subprocess.run(["node", "scripts/export-infra-queries.mjs", "[]"], cwd=web, check=True,
                                      capture_output=True, text=True).stdout)
    for name, q in infra.items():
        if isinstance(q, dict) and isinstance(q.get("sql"), str):
            out[f"infra_{name}"] = q["sql"]
    import cpu_profile
    out["profile_services"] = cpu_profile.SERVICES_SQL
    out["profile_stacks"] = cpu_profile.stacks_sql("checkout")
    from tools import telemetry
    out["investigator_versions"] = telemetry.VERSIONS_SQL.format(where="")
    out["investigator_versions_one"] = telemetry.VERSIONS_SQL.format(where=" AND service = 'checkout'")
    out["investigator_edges"] = telemetry.EDGES_SQL.format(svc="'checkout'")
    # The SQL page's examples (array of [label, sql] in Sql.tsx).
    page = open(os.path.join(web, "src", "pages", "Sql.tsx")).read()
    block = page[page.index("const EXAMPLES"):page.index("];", page.index("const EXAMPLES"))]
    for i, (label, sql) in enumerate(re.findall(r'\[\s*"([^"]+)",\s*`([^`]+)`\s*\]', block)):
        out[f"sql_page_{i}"] = sql
    out.update(HANDWRITTEN)
    return out


# What the Services, APM, Web and Lambda pages ask, in their shapes (their SQL is built in React hooks).
HANDWRITTEN = {
    "services_summary": "SELECT service, sum(requests) AS requests, sum(errors) AS errors, "
                        "sum(duration_ns_sum) AS duration_ns_sum, any_value(language) AS language "
                        "FROM svc_1m GROUP BY service ORDER BY requests DESC",
    "services_per_minute": "SELECT ts, sum(requests) AS requests, sum(errors) AS errors FROM svc_1m "
                           "GROUP BY ts ORDER BY ts",
    "service_map": "SELECT source, target, sum(calls) AS calls, sum(errors) AS errors FROM edge_1m "
                   "GROUP BY 1, 2 ORDER BY calls DESC",
    "apm_operations": "SELECT name, count(*) AS n, quantile_cont(duration_ns, 0.95) AS p95, "
                      "count(*) FILTER (WHERE status_code = 2) AS errors FROM spans "
                      "WHERE service = 'checkout' AND (kind IN (2, 5) OR parent_span_id IS NULL) "
                      "GROUP BY name ORDER BY n DESC",
    "apm_latency_buckets": "SELECT time_bucket(INTERVAL '60 seconds', ts) AS t, avg(duration_ns) AS avg_ns, "
                           "max(duration_ns) AS max_ns FROM spans WHERE service = 'frontend' GROUP BY 1 ORDER BY 1",
    "logs_by_severity": "SELECT severity_text, count(*) AS n FROM logs GROUP BY 1 ORDER BY n DESC, 1",
    "logs_attribute": "SELECT attributes['k8s.event.reason'] AS reason, count(*) AS n FROM logs "
                      "WHERE attributes['k8s.event.reason'] IS NOT NULL GROUP BY 1 ORDER BY n DESC, 1",
    "logs_contains": "SELECT count(*) AS n FROM logs WHERE body ILIKE '%error%'",
    "logs_newest": "SELECT ts, service, severity_text, body FROM logs ORDER BY ts DESC, service, body LIMIT 20",
    "web_vitals": "SELECT attributes['rum.vital.name'] AS vital, count(*) AS n, "
                  "avg(TRY_CAST(attributes['rum.vital.value'] AS DOUBLE)) AS avg FROM rum "
                  "WHERE attributes['rum.vital.name'] IS NOT NULL GROUP BY 1 ORDER BY 1",
    "web_pages": "SELECT attributes['rum.page'] AS page, count(*) AS views FROM rum GROUP BY 1 ORDER BY views DESC, 1",
    "metrics_last_value": "SELECT metric_name, arg_max(value, ts) AS last FROM metrics "
                          "WHERE metric_type = 'gauge' AND service = 'checkout' GROUP BY 1 ORDER BY 1",
    "metrics_rate": "SELECT metric_name, count(*) AS points, min(ts) AS first, max(ts) AS last FROM metrics "
                    "GROUP BY 1 ORDER BY points DESC, 1 LIMIT 50",
    "trace_spans": "SELECT trace_id, count(*) AS spans, max(duration_ns) AS longest FROM spans "
                   "GROUP BY trace_id ORDER BY spans DESC, trace_id LIMIT 10",
    "cte_and_join": "WITH e AS (SELECT service, count(*) AS errors FROM logs WHERE severity_number >= 17 GROUP BY 1) "
                    "SELECT s.service, s.requests, coalesce(e.errors, 0) AS error_logs FROM "
                    "(SELECT service, sum(requests) AS requests FROM svc_1m GROUP BY 1) s "
                    "LEFT JOIN e ON e.service = s.service ORDER BY s.requests DESC",
    "strftime_and_round": "SELECT strftime(time_bucket(INTERVAL '5 minutes', ts), '%H:%M') AS t, "
                          "round(avg(duration_ns) / 1e6, 2) AS avg_ms FROM spans GROUP BY 1 ORDER BY 1",
    # Refused: not a single read-only SELECT over the tables.
    "refuse_ddl": "CREATE TABLE x AS SELECT 1",
    "refuse_two": "SELECT 1; SELECT 2",
    "refuse_file": "SELECT * FROM read_parquet('/etc/passwd')",
    "refuse_unknown_table": "SELECT * FROM secrets",
}


def export(eng):
    """The fast lane's Parquet, per SQL table, from the in-memory S3."""
    import boto3
    shutil.rmtree(FIXTURES, ignore_errors=True)
    s3 = boto3.client("s3")
    n = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="obs-data-test", Prefix=f"data/tenant={eng.tenant}/"):
        for o in page.get("Contents", []):
            parts = o["Key"].split("/")
            table = TABLE_DIRS.get(parts[2])
            if table is None or not o["Key"].endswith(".parquet"):
                continue
            os.makedirs(os.path.join(FIXTURES, table), exist_ok=True)
            s3.download_file("obs-data-test", o["Key"], os.path.join(FIXTURES, table, f"{n:04d}.parquet"))
            n += 1
    return n


def main(leasyd):
    sys.path.insert(0, os.path.join(leasyd, "services", "compaction"))
    sys.path.insert(0, os.path.join(leasyd, "services", "demo"))
    from localengine import LocalEngine, load_minutes
    import cpu_profiles
    import demo
    queries = corpus(leasyd)
    eng = LocalEngine()
    try:
        load_minutes(eng, lambda m: {**demo.documents(m), **cpu_profiles.documents(m)}, range(START, END))
        files = export(eng)
        start, end = T0.strftime("%Y-%m-%dT%H:%M:%SZ"), T1.strftime("%Y-%m-%dT%H:%M:%SZ")
        cases, expected = [], []
        for name, sql in queries.items():
            try:
                out = eng.sql(sql, start, end)
                want = {"columns": out["columns"], "rows": out["rows"], "truncated": bool(out.get("truncated"))}
            except Exception as e:    # noqa: BLE001  (refused: the Rust engine must refuse it too)
                want = {"error": str(e)[:300]}
            cases.append({"name": name, "sql": sql, "start": start, "end": end})
            expected.append({"name": name, "expected": want})
            print(f"{name}: {len(want['rows']) if 'rows' in want else 'refused'}")
    finally:
        eng.close()
    with open(os.path.join(HERE, "sql_queries.json"), "w") as f:
        json.dump(cases, f, indent=1)
        f.write("\n")
    with open(os.path.join(HERE, "sql_expected.json"), "w") as f:
        json.dump(expected, f, indent=1, sort_keys=True)
        f.write("\n")
    print(f"{files} fixture files, {len(cases)} queries")


if __name__ == "__main__":
    main(sys.argv[1])
