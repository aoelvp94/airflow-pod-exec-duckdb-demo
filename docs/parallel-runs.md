# Parallel runs need a workspace each

**`just parallel`** ([`bench/parallel.py`](../bench/parallel.py)) runs 4 `dbt build`s at once in the pod, for several
rounds, in two layouts. In the first, all four share `/app/dbt`'s `target/` and `logs/`. In the second, each gets its
own `DBT_TARGET_PATH` and `DBT_LOG_PATH`. Each process writes its own DuckDB file, because DuckDB allows only one
writer per file. On CI, 5 rounds:

| layout | failed | full parses after round 1 | median time |
|---|---:|---:|---:|
| shared `target/` and `logs/` | 0 of 20 | 12 of 16 | 5.8 s |
| a workspace each | 0 of 20 | 0 of 16 | 4.3 s |

No run failed and nothing was visibly corrupted in these rounds. The shared layout keeps throwing away the
partial-parse cache, though. Each process has a different `DUCKDB_PATH`, so a different profile hash, and the last
writer of `target/partial_parse.msgpack` wins, the same effect as different `ProjectConfig.env_vars`. With a
workspace each, every process keeps its own cache. A handful of rounds can't rule out the corruption the PR's docs
warn about, so the docs' advice stands: independent target and log paths for anything that runs concurrently.

Don't benchmark on a laptop with the lid closed: macOS sleeps on battery even under `caffeinate`, and tasks
come out at 30 s or 1,000 s. CI is the reliable place to run it.
