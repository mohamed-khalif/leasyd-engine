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


def main():
    cases = json.loads(gzip.decompress(open(os.path.join(HERE, "..", "ingest", "cases.json.gz"), "rb").read()))
    for signal, stream in SIGNALS.items():
        records = [r for c in cases if c["name"] not in SKIP
                   for r in (c["expected"].get("records") or {}).get(stream, [])]
        out = os.path.join(HERE, signal)
        shutil.rmtree(out, ignore_errors=True)
        os.makedirs(out)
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
