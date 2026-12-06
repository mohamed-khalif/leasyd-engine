"""Python and Rust compaction side by side on real raw files of the data bucket, hour by hour: the
same files, rows, filters, digests and summaries. Reads the bucket only.

    LEASYD=/path/to/Leasyd python tests/golden/compact/side_by_side.py [_incoming/tenant=<T>/]

(after `cargo build --release -p leasyd-compact --example time_compact`)."""
import base64, collections, glob, json, os, subprocess, sys, tempfile, shutil, time, resource
import boto3, duckdb
sys.path.insert(0, os.path.join(os.environ["LEASYD"], "services", "compaction"))
import compact

S = os.environ.get("WORK", tempfile.gettempdir())
EXAMPLE = os.environ.get("EXAMPLE", "target/release/examples/time_compact")
s3 = boto3.client("s3", region_name="us-east-1")
acct = boto3.client("sts").get_caller_identity()["Account"]
BUCKET = f"obs-data-{acct}-us-east-1"
prefix = sys.argv[1] if len(sys.argv) > 1 else "_incoming/"

groups = collections.defaultdict(list)
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
    for o in page.get("Contents", []):
        parts = o["Key"].split("/")
        if len(parts) < 6 or not parts[1].startswith("tenant="):
            continue
        groups[(parts[1][7:], parts[2], parts[3][3:], parts[4][5:])].append(o["Key"])

def digests(meta):
    return {k: sorted(base64.b64decode(v)[i:i + 12] for i in range(0, len(base64.b64decode(v)), 12)) for k, v in meta["digests"].items()}

con = duckdb.connect()
totals = collections.Counter()
problems = []
for (tenant, signal, dt, hour), keys in sorted(groups.items()):
    work = tempfile.mkdtemp(dir=S)
    try:
        local = []
        for i, k in enumerate(sorted(keys)):
            p = f"{work}/in/{i:05d}.json.gz"
            os.makedirs(os.path.dirname(p), exist_ok=True)
            s3.download_file(BUCKET, k, p)
            local.append(p)
        # Python
        dg = {}
        t = time.time()
        py = compact.compact(signal, local, f"{work}/py", "bench", dt, hour, memory_limit="1800MB", id_digests=dg)
        py_ms = (time.time() - t) * 1000
        py_sum = compact.summarize(signal, py, f"{work}/pysum", "bench")
        # Rust
        env = dict(os.environ, KEEP_DIR=f"{work}/rs")
        out = subprocess.run([EXAMPLE, signal, dt, hour, *local], env=env, capture_output=True, text=True, check=True).stdout
        rs = json.load(open(f"{work}/rs/written.json"))
        name = f"{tenant}/{signal}/{dt}T{hour}"
        want = [(w["relpath"], w["rows"], w["min_ts"], w["max_ts"]) for w in py]
        got = [(w["relpath"], w["rows"], w["min_ts"], w["max_ts"]) for w in rs["written"]]
        if want != got:
            problems.append(f"{name}: files differ\n  python {want}\n  rust   {got}")
            continue
        for w, r in zip(py, rs["written"]):
            b = w["bloom"]
            if (b.m, b.k, b.n, base64.b64encode(b.to_bytes()).decode()) != (r["bloom"]["m"], r["bloom"]["k"], r["bloom"]["n"], r["bloom"]["bits"]):
                problems.append(f"{name} {w['relpath']}: filter differs")
            q = lambda f: f"SELECT * FROM read_parquet('{f}', hive_partitioning=false)"
            pf, rf = w["path"], f"{work}/rs/parquet/{w['relpath']}"
            diff = con.execute(f"SELECT (SELECT count(*) FROM (({q(pf)}) EXCEPT ALL ({q(rf)}))), (SELECT count(*) FROM (({q(rf)}) EXCEPT ALL ({q(pf)})))").fetchone()
            if diff != (0, 0):
                problems.append(f"{name} {w['relpath']}: rows differ {diff}")
            totals["py_bytes"] += w["size_bytes"]
            totals["rs_bytes"] += os.path.getsize(rf)
        pyd = {f"{d}/{h}/{g}": sorted(bytes(v)[i:i + 12] for i in range(0, len(v), 12)) for (d, h), gs in dg.items() for g, v in gs.items()}
        if pyd != digests(rs):
            problems.append(f"{name}: digests differ")
        ps = [(x["table"], x["relpath"], x["rows"]) for x in py_sum]
        rsum = [(x["table"], x["relpath"], x["rows"]) for x in rs["summaries"]]
        if ps != rsum:
            problems.append(f"{name}: summaries differ {ps} vs {rsum}")
        else:
            for x in py_sum:
                q = lambda f: f"SELECT * FROM read_parquet('{f}', hive_partitioning=false)"
                rf = f"{work}/rs/summaries/{x['table']}/{x['relpath']}"
                diff = con.execute(f"SELECT (SELECT count(*) FROM (({q(x['path'])}) EXCEPT ALL ({q(rf)}))), (SELECT count(*) FROM (({q(rf)}) EXCEPT ALL ({q(x['path'])})))").fetchone()
                if diff != (0, 0):
                    problems.append(f"{name} summary {x['table']}: rows differ {diff}")
        totals["hours"] += 1
        totals["raw_files"] += len(keys)
        totals["rows"] += sum(w["rows"] for w in py)
        totals["files"] += len(py)
        totals["py_ms"] += py_ms
        totals["rs_ms"] += float(out.split(" in ")[1].split(" ms")[0])
    finally:
        shutil.rmtree(work, ignore_errors=True)

print(json.dumps(totals))
print(f"{len(problems)} problems")
for p in problems[:30]:
    print(p)
