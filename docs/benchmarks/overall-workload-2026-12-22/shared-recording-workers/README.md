# Record a complete input during its first reduction

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `00fb14a19` by maintainer decision.** The 111 Parquet workflows
took 6.351976 s, up 0.562 ms from `edefa0eaf`. The generated workflow
verdict remains a drop. Keep the worker change as part of the CPU work.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.953661 | 5.953511 | 6.351414 | 6.351976 |
| Direct Vortex | 10.694098 | 10.775948 | 11.206195 | 11.287025 |
| ORC | 8.882573 | 8.794061 | 9.262826 | 9.176292 |
| Arrow IPC | 5.770875 | 5.728272 | 6.153185 | 6.115436 |

Revision `00fb14a192c57c4e47981aa07df8b2a21d433b27` compared with
[shared probe partitions](../shared-probe-partitions/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A complete first read can now retain an owned batch for later consumers
while shared workers reduce it. The hold still publishes only after
successful completion. The session accounts for outstanding work,
releases it after a failure and merges the results in source order.

The Parquet controls for Q17 went from four partial reductions to eight
and from 601 batches to 1,202 across the two consumers. Both builds read
57,648,188 bytes. Q02 recorded three partials and 82 batches on the new
build, with the same 7,530,267 bytes. The number of states and batches
records work by downstream operators. It does not indicate a second read.

The [CPU study](../worker-scaling-recording/README.md) verified 1,332
answers. CPU use rose from 82.9% to 83.5% at four and from 65.5% to
66.5% at automatic ten. A separate 111-call Parquet control found matching
worker counts at explicit and automatic ten.
