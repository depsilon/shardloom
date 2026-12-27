# Bound ready work separately from the worker grant

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `bba1a81e7`.** The 111 Parquet workflows took 6.421414 s, up
69.999 ms from `edefa0eaf`. Keep the earlier worker policy.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.953661 | 6.017929 | 6.351414 | 6.421414 |
| Direct Vortex | 10.694098 | 10.996203 | 11.206195 | 11.505955 |
| ORC | 8.882573 | 9.119193 | 9.262826 | 9.503505 |
| Arrow IPC | 5.770875 | 5.975059 | 6.153185 | 6.364511 |

Revision `bba1a81e7821c34b84223dc9a9c84c75c32cd180` compared with
[shared probe partitions](../shared-probe-partitions/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

This trial let scalar exact reductions and bounded ranking queue
additional ranges. Each split respected physical boundaries and the
capillary unit row target. The caller still accepted results in source
order. Reservations covered ready work and running work.

A separate fixture held the first task open while later work ran.
With 327,757 rows in 11 IPC blocks and two lanes, row targets of
262,144, 65,536 and 16,384 issued 2, 6 and 11 tasks with the same data
bytes. On independent Parquet controls, Q06, Q14 and Q19 used 19 range
tasks and partials instead of four. Each still consumed 601 batches.
Q17 increased its resident partials from four to 19 with unchanged
physical tasks. These counts verify that the policy changed the work.

The [CPU study](../worker-scaling-ready/README.md) verified 1,332
answers. Extra ready tasks reached a subset that already used most of
the grant. Overall utilization fell from 82.9% to 82.8% at four workers
and from 65.5% to 65.1% on automatic.
