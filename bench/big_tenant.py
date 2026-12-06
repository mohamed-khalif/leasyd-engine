"""A bigger test tenant for the benchmark, made from an existing tenant's compacted files: per signal,
service and hour, the source's files are merged, their rows repeated COPIES times (each copy a few
microseconds later, so rows stay distinct in time), and written as one larger file, the way compaction
lays out a big tenant. Each file gets an index entry, so both engines find it through the normal lookup.

    python3 bench/big_tenant.py create --source leasyd-demo --tenant bench-big --start 2026-11-18 --days 3 --copies 30
    python3 bench/big_tenant.py delete --tenant bench-big      # files and index entries, then checks

Writes only under data/tenant=<tenant>/ and index keys starting <tenant>#. Needs pyarrow and boto3.
"""
import argparse
import io
import secrets
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import boto3
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

SIGNALS = ("logs", "traces")
TABLE = "obs-index"
ROW_GROUP = 122_880   # as compaction writes
s3 = boto3.client("s3")
ddb = boto3.client("dynamodb")


def bucket():
    account = boto3.client("sts").get_caller_identity()["Account"]
    return f"obs-data-{account}-{boto3.session.Session().region_name}"


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def source_files(src, signal, start, end):
    """Index entries of the source's compacted files in [start, end), grouped by (service, hour)."""
    services = ddb.query(TableName=TABLE, KeyConditionExpression="pk = :p",
                         ExpressionAttributeValues={":p": {"S": f"{src}#_services#{signal}"}})["Items"]
    groups = defaultdict(list)
    for service in (services[0]["services"]["SS"] if services else []):
        kw = dict(TableName=TABLE, KeyConditionExpression="pk = :p AND sk BETWEEN :a AND :b",
                  ExpressionAttributeValues={":p": {"S": f"{src}#{signal}#{service}"},
                                             ":a": {"S": iso(start)}, ":b": {"S": iso(end)}})
        while True:
            page = ddb.query(**kw)
            for it in page["Items"]:
                if it.get("kind", {}).get("S", "parquet") == "parquet":
                    groups[(service, it["min_ts"]["S"][:13])].append(it["file_path"]["S"])
            if "LastEvaluatedKey" not in page:
                break
            kw["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    return groups


def read(path):
    b, key = path[5:].split("/", 1)
    return pq.read_table(io.BytesIO(s3.get_object(Bucket=b, Key=key)["Body"].read()))


def make_one(dst_bucket, tenant, signal, service, hour, paths, copies):
    tables = [read(p) for p in paths]
    schema = tables[0].schema
    base = pa.concat_tables([t.select(schema.names).cast(schema) for t in tables]).sort_by("ts")
    ts = base.column("ts")
    parts = []
    for i in range(copies):
        shifted = pc.add(ts, pa.scalar(i, pa.duration(ts.type.unit)))
        parts.append(base.set_column(base.schema.get_field_index("ts"), "ts", shifted))
    big = pa.concat_tables(parts).sort_by("ts")
    buf = io.BytesIO()
    pq.write_table(big, buf, compression="zstd", row_group_size=ROW_GROUP)
    body = buf.getvalue()
    batch = secrets.token_hex(8)
    dt, hh = hour[:10], hour[11:13]
    key = f"data/tenant={tenant}/{signal}/dt={dt}/hour={hh}/service={service}/part-{batch}-000.parquet"
    s3.put_object(Bucket=dst_bucket, Key=key, Body=body)
    tsc = big.column("ts")
    lo, hi = pc.min(tsc).as_py(), pc.max(tsc).as_py()
    fmt = lambda t: t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")  # noqa: E731
    ddb.put_item(TableName=TABLE, Item={
        "pk": {"S": f"{tenant}#{signal}#{service}"}, "sk": {"S": f"{fmt(lo)}#{batch}-000"},
        "file_path": {"S": f"s3://{dst_bucket}/{key}"}, "kind": {"S": "parquet"},
        "min_ts": {"S": fmt(lo)}, "max_ts": {"S": fmt(hi)}, "size_bytes": {"N": str(len(body))},
        "row_count": {"N": str(big.num_rows)}, "batch_id": {"S": batch}, "storage_class": {"S": "STANDARD"},
    })
    return len(body), big.num_rows


def create(a):
    start = datetime.fromisoformat(a.start).replace(tzinfo=timezone.utc)
    end = start + timedelta(days=a.days)
    dst = bucket()
    for signal in SIGNALS:
        groups = source_files(a.source, signal, start, end)
        with ThreadPoolExecutor(8) as pool:
            done = list(pool.map(lambda kv: make_one(dst, a.tenant, signal, kv[0][0], kv[0][1], kv[1], a.copies),
                                 groups.items()))
        services = sorted({s for s, _ in groups})
        if services:
            ddb.put_item(TableName=TABLE, Item={"pk": {"S": f"{a.tenant}#_services#{signal}"}, "sk": {"S": "all"},
                                                "services": {"SS": services}})
        print(f"{signal}: {len(done)} files, {sum(r for _, r in done):,} rows, {sum(b for b, _ in done) / 1e9:.2f} GB")


def delete(a):
    dst = bucket()
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=dst, Prefix=f"data/tenant={a.tenant}/")
    keys = [o["Key"] for p in pages for o in p.get("Contents", [])]
    for i in range(0, len(keys), 1000):
        s3.delete_objects(Bucket=dst, Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]], "Quiet": True})
    items = 0
    for signal in SIGNALS:
        sp = ddb.query(TableName=TABLE, KeyConditionExpression="pk = :p",
                       ExpressionAttributeValues={":p": {"S": f"{a.tenant}#_services#{signal}"}})["Items"]
        services = sp[0]["services"]["SS"] if sp else []
        for pk in [f"{a.tenant}#{signal}#{s}" for s in services] + [f"{a.tenant}#_services#{signal}"]:
            kw = dict(TableName=TABLE, KeyConditionExpression="pk = :p", ProjectionExpression="pk, sk",
                      ExpressionAttributeValues={":p": {"S": pk}})
            while True:
                page = ddb.query(**kw)
                for it in page["Items"]:
                    ddb.delete_item(TableName=TABLE, Key={"pk": it["pk"], "sk": it["sk"]})
                    items += 1
                if "LastEvaluatedKey" not in page:
                    break
                kw["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    left = s3.list_objects_v2(Bucket=dst, Prefix=f"data/tenant={a.tenant}/", MaxKeys=1).get("KeyCount", 0)
    left_idx = sum(ddb.query(TableName=TABLE, KeyConditionExpression="pk = :p", Select="COUNT",
                             ExpressionAttributeValues={":p": {"S": f"{a.tenant}#_services#{s}"}})["Count"] for s in SIGNALS)
    print(f"deleted {len(keys)} files and {items} index entries; left: {left} files, {left_idx} service entries")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("create")
    c.add_argument("--source", required=True)
    c.add_argument("--tenant", required=True)
    c.add_argument("--start", required=True)
    c.add_argument("--days", type=int, default=3)
    c.add_argument("--copies", type=int, default=30)
    d = sub.add_parser("delete")
    d.add_argument("--tenant", required=True)
    args = ap.parse_args()
    if not args.tenant.startswith("bench-"):
        raise SystemExit("the tenant must start with bench- (this script deletes it later)")
    create(args) if args.cmd == "create" else delete(args)
