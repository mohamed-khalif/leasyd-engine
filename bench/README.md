# Benchmark (M2)

Compares this engine with the current one on real data: same tenant, same files, same queries.

```
bench/deploy.sh 24                 # build, deploy; the stack deletes itself after 24 hours
python3 bench/run.py TENANT --index --hours 24 --runs 3 --concurrency 1,8,32
bench/teardown.sh                  # remove everything now, then check nothing is left
```

- The three functions (`obs-engine-query`, `obs-engine-worker`, `obs-engine-indexer`) run as the
  current engine's query role, so they read tenant data exactly as it does (the tenant reader role,
  tagged with the tenant). The stack adds one inline policy to that role for the data bucket's
  `_engine/` prefix and for invoking these functions; it goes with the stack.
- Results handed over, the per-file cache and file indexes live under `_engine/`; teardown deletes it.
- A rule calls the coordinator every 5 minutes with `{"warm": 8}`; it calls 8 workers at once, so
  their containers stay warm (as the current engine's warm schedule does). `WarmWorkers=0` turns it off.
- Everything is tagged `purpose=engine-bench` and `expires=<time>`.
- Cost of a run: Lambda time only (a few dollars at most), reported by `run.py`.
