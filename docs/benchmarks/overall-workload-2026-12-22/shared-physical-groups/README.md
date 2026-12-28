# Use physical read groups in shared exact reductions under the existing grant

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `a06fb6818` by maintainer exception after the CPU check.**
All 444 answers passed. The original Parquet decision is **drop**.
Its 111 workflows took 35.308 ms longer. Direct Vortex, the only input
using the new assignment here, took 444.904 ms less. The total across
four inputs fell from 29.341 to 28.900 s.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.398317 | 5.429024 | 5.802033 | 5.837340 |
| Direct Vortex | 9.591262 | 9.140384 | 10.112623 | 9.667719 |
| ORC | 7.622595 | 7.612712 | 8.016354 | 8.006584 |
| Arrow IPC | 5.016236 | 4.994501 | 5.409851 | 5.388029 |

Revision `a06fb6818fbf9d647ab348b90334ff721b9c1298` compared with
[shared filtered pages](../shared-filtered-pages/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared reduction can borrow a verified sequence of physical groups
from the input. A Vortex reader supplies the lengths. Workers claim
complete groups under the same lane and memory limits as row ranges.
Unproven layouts and smaller explicit page limits keep the row bounds.
The operator still owns null handling, filtering, merging and output.

The 98,304-row fixture covers 13 uneven groups, a short tail, nullable
values, aliases, filters and exact counts. Eleven of the 13 physical groups
cross an ordinary page boundary. Separate page requests would touch
those groups twice, for 24 group visits in total. Aligned execution delivered 13 pages. Cancellation and
pressure controls check credit release and bounded reads.

On the scored direct input, grouping saved 249 ms and filters saved
77 ms. In the [separate worker check](../worker-scaling-physical-groups/README.md)
all 1,332 answers passed. Direct Vortex used 4.7% less process CPU
at four workers and 4.8% less at automatic ten. Elapsed time also fell
at both settings. A separate reader control found fewer segment requests
but slightly more bytes read. There is no claim of lower storage traffic.
Keep the reported Parquet loss and use this exact build as the next parent.
