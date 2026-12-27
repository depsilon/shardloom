# Rank text payloads on bounded workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `d781033cc`.** SQL through Arrow across 111 Parquet statements
fell by 297.495 ms (4.13%). All 444 answers passed. Both the engine and
SQL through Arrow totals fell on every input.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.791489 | 6.504841 | 7.199101 | 6.901606 |
| Direct Vortex | 11.249887 | 11.177895 | 11.759664 | 11.687967 |
| ORC | 9.961702 | 9.412148 | 10.352240 | 9.796037 |
| Arrow IPC | 6.320317 | 6.131203 | 6.708225 | 6.512813 |

Revision `d781033cccac10d212b8b4794137858da834d3f2` compared with
[shared group prefixes](../shared-group-prefixes/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

For an integer ordering key with a text or binary payload, a worker
can hand over a bounded set of winners as soon as their retained bytes
exceed the estimate. The coordinator merges in input order and releases
displaced payloads promptly. The caller ranks the first range alongside
the pool. Selection order, offsets, ties and the original memory cap
still apply.

On 48 independent controls, all 16 four-worker settings reported four
readers and four operator workers. The parent reported four readers
and one operator worker. All 16 two-worker settings moved from two
readers and one operator worker to two of each. All 16 one-worker
controls kept one of each. The rows and validation counts matched.

Across nine sorts and lookups, Parquet engine time fell from 307.14 to
204.72 ms, direct Vortex from 716.89 to 534.78 ms, ORC from 1,073.44
to 565.46 ms and Arrow IPC from 318.17 to 221.53 ms. These are whole
statements. The [CPU measurement](../worker-scaling/README.md)
predates this trial.
