# Share a completed source across nested consumers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `275e1a1aa`.** Across 111 Parquet statements, SQL through Arrow
fell by 71.838 ms (1.05%). All 444 answers passed. ORC and IPC also
finished sooner overall. Direct Vortex took 48.520 ms longer.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.436335 | 6.361249 | 6.835060 | 6.763222 |
| Direct Vortex | 11.252457 | 11.298203 | 11.763047 | 11.811567 |
| ORC | 9.294545 | 9.289753 | 9.677026 | 9.671513 |
| Arrow IPC | 6.019422 | 5.971542 | 6.397596 | 6.360772 |

Revision `275e1a1aa25feccadafd9cb7607f1ad40c75ef8f` compared with
[shared witness partials](../shared-witness-partials/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Nested reads must finish the unfiltered producer before either branch
can use its values. After the producer completes, each consumer can
borrow immutable batches under the same worker and memory grants. A
branch still applies its own selection. A late error can never expose a
partial aggregate.

The cold Parquet fixture shared 32,768 input rows across two differently
filtered counts. Batches of 8,192 rows could transfer their backing
without extra copies. The warm reader retained the compact copy when
keeping shared backing would exceed the existing credit. The same
request admitted four workers, then two under a tighter active limit.
The one-worker control stayed serial. The installed test of all five
entry points reported two workers on Parquet and IPC where the parent
reported one. Late corruption, cancellation, retries and refunds passed.

The independent Q11 controls returned all 2,070 rows on every input
and reported four source and operator workers. Parquet, ORC and IPC
replayed 1,344,650 rows across the same three completed sources. Only
133, 1,157 and 25 rows respectively required detaching for replay.
Direct Vortex already supplied independent ranges. On the scored pass,
Q11 engine time went from 71.342 to 20.391 ms on Parquet, 78.528 to
29.088 ms on ORC, 66.336 to 16.645 ms on IPC and 19.240 to 19.645 ms
on direct Vortex. These are single observations. The worker counts
cannot update the [measured CPU percentages](../worker-scaling-joins/README.md).
