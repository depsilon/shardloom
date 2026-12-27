# Build membership and grouped counts on shared workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `7e005e540`.** The 111 Parquet workflows saved 66.546 ms
(0.96%) from SQL through Arrow. ORC and Arrow IPC also improved.
Direct Vortex rose by 75.080 ms (0.64%). All 444 answers matched.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.504841 | 6.436335 | 6.901606 | 6.835060 |
| Direct Vortex | 11.177895 | 11.252457 | 11.687967 | 11.763047 |
| ORC | 9.412148 | 9.294545 | 9.796037 | 9.677026 |
| Arrow IPC | 6.131203 | 6.019422 | 6.512813 | 6.397596 |

Revision `7e005e540ff0c49beb6b2476e0801b4622d16506` compared with
[text prefix workers](../text-prefix-workers/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Range workers prepare exact signed keys for membership and preserve
the count contribution of each left join key. The coordinator merges
in source order, including duplicates across ranges. A private reader
can lend a validated projected key. The same checks apply to ordinary
joins and consumers that count a group. A conditional count still
requires validation at the original boundary.

Six probe rows and 32,769 build rows isolate the build stage on five
public entry points across four formats. Each of the twelve controls
moved from one to two operator workers with a two-worker grant. On
separate four-worker controls Q13 and Q22 used four operator workers
on every format. Q04 stopped detaching 3,085,049 build rows on Parquet,
ORC and Arrow IPC. Direct Vortex already avoided this copy.

Across Q04, Q13 and Q22, engine time fell from 359.06 to 248.16 ms on
Parquet, 377.97 to 367.42 ms on direct Vortex, 347.60 to 220.19 ms
on ORC and 321.29 to 177.20 ms on Arrow IPC. These are whole-query
times. The [CPU measurement](../worker-scaling/README.md) predates the
change. Worker counts show that a stage used the pool. They do not
measure concurrent CPU use.
