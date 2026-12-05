"""Records the current (Python + DuckDB) engine's answers to the queries in queries.json, over the
fixture files, into expected.json. The Rust engine's tests must give the same answers.

It runs the current engine's own code (services/compaction/query.py in the Leasyd repository): its
query compiler for the worker SQL, DuckDB over the files as a worker does (one partial answer per
file), and its merge. So the expected answers are that engine's, not a re-implementation of it.

    python3 tests/golden/make_golden.py /path/to/Leasyd       (needs duckdb, boto3 and fsspec)
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURES = os.path.join(HERE, "..", "fixtures")


def main(leasyd):
    sys.path.insert(0, os.path.join(leasyd, "services", "compaction"))
    sys.path.insert(0, os.path.join(leasyd, "services", "shared"))
    for k, v in {"AWS_DEFAULT_REGION": "us-east-1", "INDEX_TABLE": "unused", "BUCKET": "unused", "TENANT_READER_ROLE_ARN": "unused",
                 "AWS_ACCESS_KEY_ID": "unused", "AWS_SECRET_ACCESS_KEY": "unused"}.items():
        os.environ.setdefault(k, v)   # the engine reads these at import; nothing here calls AWS
    import duckdb
    import compact
    import query

    cases = json.load(open(os.path.join(HERE, "queries.json")))
    out = []
    for case in cases:
        q = {"tenant": "t", **case["query"]}
        signal = q.get("signal", "logs")
        sql, params, kind = query.compile_query(q)
        partials = []
        for name in case["files"]:
            con = duckdb.connect()
            con.execute("SET TimeZone='UTC'")
            path = os.path.join(FIXTURES, name).replace("'", "''")
            parts = [f"SELECT * FROM read_parquet(['{path}'], union_by_name = true, hive_partitioning = false)"]
            if signal in compact.COLUMNS_SINCE:
                parts.append(compact.COLUMNS_SINCE[signal])
            con.execute("CREATE TEMP VIEW t AS " + " UNION ALL BY NAME ".join(parts))
            partials.append(query.answer_view(con, q, sql, params, kind))
            con.close()
        expected = query.merge(q, partials)
        out.append({"name": case["name"], "expected": query._jsonable(expected)})
        print(f"{case['name']}: {len(expected['rows'])} rows")
    with open(os.path.join(HERE, "expected.json"), "w") as f:
        json.dump(out, f, indent=1, sort_keys=True)
        f.write("\n")


if __name__ == "__main__":
    main(sys.argv[1])
